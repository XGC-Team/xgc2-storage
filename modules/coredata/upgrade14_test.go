package coredata_test

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/XGC-Team/xgc2-storage/api"
	"github.com/XGC-Team/xgc2-storage/engine"
	"github.com/XGC-Team/xgc2-storage/modules/coredata"
	"github.com/XGC-Team/xgc2-storage/modules/coredata/model"
)

func TestSnapshotBlobsDedupAcrossDomainsAndIsolateScopes(t *testing.T) {
	f := openStore(t)
	scopeID := engine.ScopeID(f.scope)
	domainB := model.ConfigurationDomainGuard{
		Key:            "other-domain",
		SchemaIdentity: "other-v1",
		SchemaVersion:  1,
		RegistryDigest: strings.Repeat("b", 64),
	}
	if err := coredata.DeclareConfigurationDomains(f.ctx, f.db, []model.ConfigurationDomainDeclaration{
		{Key: domainB.Key, SchemaIdentity: domainB.SchemaIdentity, SchemaVersion: domainB.SchemaVersion, RegistryDigest: domainB.RegistryDigest, MainVisibility: true},
	}); err != nil {
		t.Fatal(err)
	}

	// Create resource in domain A.
	q1 := f.create(t, "res-a")
	q1.Snapshot.Payload = []byte(`{"identity":{"active":true},"body":{"blob":"` + strings.Repeat("x", 64<<10) + `"}}`)
	if _, err := f.core.CreateResource(f.ctx, q1); err != nil {
		t.Fatal(err)
	}
	var rows1, bytes1 int64
	if err := f.db.Read(f.ctx, func(ctx context.Context, tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, `SELECT rows,bytes FROM core_data_usage WHERE scope=?`, scopeID).Scan(&rows1, &bytes1)
	}); err != nil {
		t.Fatal(err)
	}

	// Create resource in domain B with identical immutable snapshot content -> must share 1 blob row and charge 0 extra blob bytes!
	q2 := f.create(t, "res-b")
	q2.Domain = domainB
	q2.Snapshot.Payload = append([]byte(nil), q1.Snapshot.Payload...)
	if _, err := f.core.CreateResource(f.ctx, q2); err != nil {
		t.Fatal(err)
	}

	var blobCount, refCount, rows2, bytes2 int64
	if err := f.db.Read(f.ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*),coalesce(SUM(ref_count),0) FROM core_snapshot_blobs WHERE scope=?`, scopeID).Scan(&blobCount, &refCount); err != nil {
			return err
		}
		return tx.QueryRowContext(ctx, `SELECT rows,bytes FROM core_data_usage WHERE scope=?`, scopeID).Scan(&rows2, &bytes2)
	}); err != nil {
		t.Fatal(err)
	}
	if blobCount != 1 || refCount != 2 {
		t.Fatalf("expected cross-domain dedup within scope: blobs=%d ref_count=%d", blobCount, refCount)
	}
	if bytes2-bytes1 >= int64(len(q1.Snapshot.Payload)) {
		t.Fatalf("duplicate blob was charged again: delta=%d payload=%d", bytes2-bytes1, len(q1.Snapshot.Payload))
	}

	// Different scope MUST have its own isolated blob row.
	otherScope := api.Scope{Namespace: f.scope.Namespace, User: "other-u", Workspace: "other-w"}
	otherCore, err := coredata.New(f.db, otherScope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := otherCore.CreateResource(f.ctx, q1); err != nil {
		t.Fatal(err)
	}
	var totalBlobs int64
	if err := f.db.Read(f.ctx, func(ctx context.Context, tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM core_snapshot_blobs`).Scan(&totalBlobs)
	}); err != nil {
		t.Fatal(err)
	}
	if totalBlobs != 2 {
		t.Fatalf("scopes did not isolate core_snapshot_blobs: total=%d, want 2", totalBlobs)
	}

	// Tampering stored blob bytes on a dedup hit must fail closed with data_loss before inserting new snapshot!
	f.exec(t, `UPDATE core_snapshot_blobs SET payload=? WHERE scope=?`, []byte(`{"identity":{"active":true},"body":{"blob":"tampered"}}`), scopeID)
	q3 := f.create(t, "res-c")
	q3.Snapshot.Payload = append([]byte(nil), q1.Snapshot.Payload...)
	if _, err := f.core.CreateResource(f.ctx, q3); errCode(err) != "data_loss" {
		t.Fatalf("expected data_loss on stored blob byte mismatch during dedup hit, got %v", err)
	}
}

func TestAllFourBlobReadersReturnDataLossWhenBlobMissing(t *testing.T) {
	f := openStore(t)
	scopeID := engine.ScopeID(f.scope)
	// Create a namespace and two resources (one referencing the other).
	if _, err := f.core.CreateNamespace(f.ctx, model.ConfigurationNamespaceWrite{
		Domain:           f.domain,
		Mutation:         model.ConfigurationMutation{Key: "ns-1", IntentDigest: strings.Repeat("a", 64), Actor: "tester"},
		ID:               "ns-root",
		ExpectedRevision: "0",
		Parent:           &model.ConfigurationNamespaceGuard{ExpectedRevision: "0"},
		Name:             "Root",
	}); err != nil {
		t.Fatal(err)
	}
	target := f.create(t, "target")
	target.Namespace = model.ConfigurationNamespaceGuard{ID: "ns-root", ExpectedRevision: "1"}
	targetRes, err := f.core.CreateResource(f.ctx, target)
	if err != nil {
		t.Fatal(err)
	}

	// Temporarily delete the blob row (bypassing FK via raw SQLite connection with foreign_keys=OFF
	// to simulate on-disk corruption where a snapshot header survives without its blob).
	commitID := targetRes.Result.Head.Commit.ID
	digest := targetRes.Result.Head.Commit.ContentDigest
	if err := f.db.Close(); err != nil {
		t.Fatal(err)
	}
	rawDB, err := sql.Open("sqlite", "file:"+f.config.Path+"?_pragma=foreign_keys(0)")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.ExecContext(f.ctx, `DELETE FROM core_snapshot_blobs WHERE scope=? AND content_digest=?`, scopeID, digest); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()
	f.reopen(t)

	// Reader 1: ReadResource (configurationCommitRow) -> data_loss (NOT not_found!)
	if _, err := f.core.ReadResource(f.ctx, model.ConfigurationResourceRead{Domain: f.domain, ResourceID: "target", CommitID: commitID}); errCode(err) != "data_loss" {
		t.Fatalf("ReadResource missing blob: got %v, want data_loss", err)
	}
	// Reader 2: Commit referencing target (configurationReferences) -> data_loss!
	src := f.create(t, "src")
	src.Snapshot.References = []model.ConfigurationReference{{
		Slot: "ref:target", Mode: "tracking", TargetDomain: f.domain.Key, TargetResourceID: "target", TargetBranch: "main",
	}}
	if _, err := f.core.CreateResource(f.ctx, src); errCode(err) != "data_loss" {
		t.Fatalf("reference validation missing blob: got %v, want data_loss", err)
	}
	// Reader 3: ReadResourceCatalog (configurationResourceCatalog) -> data_loss!
	if _, err := f.core.ReadResourceCatalog(f.ctx, model.ConfigurationCatalogRead{Domain: f.domain}); errCode(err) != "data_loss" {
		t.Fatalf("ReadResourceCatalog missing blob: got %v, want data_loss", err)
	}
	// Reader 4: NamespaceTree (bodies=true) -> data_loss!
	if _, err := f.core.NamespaceTree(f.ctx, model.NamespaceRead{Domain: f.domain.Key, ID: "ns-root"}); errCode(err) != "data_loss" {
		t.Fatalf("NamespaceTree missing blob: got %v, want data_loss", err)
	}
	// Meanwhile, blob-free metadata header catalog MUST STILL SUCCEED without touching core_snapshot_blobs!
	headers, err := f.core.ReadResourceHeaders(f.ctx, model.ConfigurationCatalogRead{Domain: f.domain})
	if err != nil || len(headers) != 1 || headers[0].Head.Resource.ID != "target" {
		t.Fatalf("blob-free ReadResourceHeaders failed on missing blob: %+v %v", headers, err)
	}
	// Finding #17: writing a new resource with the exact same content_digest as
	// an orphaned missing-blob header MUST fail with data_loss instead of
	// silently inserting ref_count=1 and concealing corruption!
	var snapsBefore, blobsBefore, rowsBefore, bytesBefore int64
	if err := f.db.Read(f.ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM core_snapshots WHERE scope=?`, scopeID).Scan(&snapsBefore); err != nil {
			return err
		}
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM core_snapshot_blobs WHERE scope=?`, scopeID).Scan(&blobsBefore); err != nil {
			return err
		}
		return tx.QueryRowContext(ctx, `SELECT rows,bytes FROM core_data_usage WHERE scope=?`, scopeID).Scan(&rowsBefore, &bytesBefore)
	}); err != nil {
		t.Fatal(err)
	}
	sameContent := f.create(t, "same-content-as-orphan")
	sameContent.Snapshot.Payload = append([]byte(nil), target.Snapshot.Payload...)
	sameContent.Snapshot.Manifest = append([]byte(nil), target.Snapshot.Manifest...)
	sameContent.Snapshot.Identity = append([]byte(nil), target.Snapshot.Identity...)
	sameContent.Snapshot.CatalogSummary = append([]byte(nil), target.Snapshot.CatalogSummary...)
	if _, err := f.core.CreateResource(f.ctx, sameContent); errCode(err) != "data_loss" {
		t.Fatalf("writing same digest as missing-blob orphan header did not return data_loss: %v", err)
	}
	var snapsAfter, blobsAfter, rowsAfter, bytesAfter int64
	if err := f.db.Read(f.ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM core_snapshots WHERE scope=?`, scopeID).Scan(&snapsAfter); err != nil {
			return err
		}
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM core_snapshot_blobs WHERE scope=?`, scopeID).Scan(&blobsAfter); err != nil {
			return err
		}
		return tx.QueryRowContext(ctx, `SELECT rows,bytes FROM core_data_usage WHERE scope=?`, scopeID).Scan(&rowsAfter, &bytesAfter)
	}); err != nil {
		t.Fatal(err)
	}
	if snapsAfter != snapsBefore || blobsAfter != blobsBefore || rowsAfter != rowsBefore || bytesAfter != bytesBefore {
		t.Fatalf("rejected missing-blob write mutated DB: snaps %d->%d blobs %d->%d rows %d->%d bytes %d->%d",
			snapsBefore, snapsAfter, blobsBefore, blobsAfter, rowsBefore, rowsAfter, bytesBefore, bytesAfter)
	}
}

func TestUpgrade14To15DedupPreservesAllFactsAndCompactReclaimsFreelist(t *testing.T) {
	ctx := t.Context()
	cfg, backups := realThirteenFixture(t)
	// Step 1: 13 -> 14 using real production fixture.
	if _, err := coredata.Upgrade13To14(ctx, cfg, filepath.Join(backups, "pre14.db")); err != nil {
		t.Fatalf("Upgrade13To14: %v", err)
	}
	// Inject a duplicate snapshot in the v14 DB (same scope & content_digest, distinct commit id)
	// plus a current_main_live reference and an environment-slot agent association so Upgrade14To15
	// exercises deduplication, both child staging tables, and exact quota deltas!
	rawDB, err := sql.Open("sqlite", "file:"+cfg.Path+"?_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatal(err)
	}
	var scope, domain, origCommit, origResource, origBranch, digest string
	var origPayload, origManifest, origIdentity, origSummary, origBody []byte
	if err := rawDB.QueryRowContext(ctx, `SELECT scope,domain,id,resource_id,branch_id,content_digest,payload,manifest,identity_json,catalog_summary_json,body FROM core_snapshots LIMIT 1`).
		Scan(&scope, &domain, &origCommit, &origResource, &origBranch, &digest, &origPayload, &origManifest, &origIdentity, &origSummary, &origBody); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	dupCommit := origCommit + "-dup"
	dupBody := bytes.ReplaceAll(origBody, []byte(origCommit), []byte(dupCommit))
	dupBody = bytes.ReplaceAll(dupBody, []byte(`"version":"1"`), []byte(`"version":"2"`))
	if _, err := rawDB.ExecContext(ctx,
		`INSERT INTO core_snapshots VALUES(?,?,?,?,?,2,'',?,?,?,?,?,?)`,
		scope, domain, dupCommit, origResource, origBranch, digest, origPayload, origManifest, origIdentity, origSummary, dupBody); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	if _, err := rawDB.ExecContext(ctx,
		`INSERT INTO core_configuration_agent_index VALUES(?,?,?,'environment-slot','agent-env','slot-env','')`,
		scope, domain, dupCommit); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	dupCharge := int64(len(origPayload) + len(origManifest) + len(origIdentity) + len(origSummary) + len(dupBody) + len("environment-slot") + len("agent-env") + len("slot-env"))
	if _, err := rawDB.ExecContext(ctx, `UPDATE core_data_usage SET rows=rows+2,bytes=bytes+? WHERE scope=?`, dupCharge, scope); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	var rowsBefore, bytesBefore int64
	if err := rawDB.QueryRowContext(ctx, `SELECT rows,bytes FROM core_data_usage WHERE scope=?`, scope).Scan(&rowsBefore, &bytesBefore); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()

	// Step 2: Run Upgrade14To15!
	receipt, err := coredata.Upgrade14To15(ctx, cfg, filepath.Join(backups, "pre15.db"))
	if err != nil {
		t.Fatalf("Upgrade14To15 failed: %v", err)
	}
	if receipt.From != 14 || receipt.To != 15 || receipt.Backup.Bytes == 0 {
		t.Fatalf("unexpected 14->15 receipt: %+v", receipt)
	}
	// Repeat Upgrade14To15 MUST fail cleanly without writing a backup!
	repeatBackup := filepath.Join(backups, "repeat15.db")
	if _, err := coredata.Upgrade14To15(ctx, cfg, repeatBackup); err == nil {
		t.Fatal("repeat Upgrade14To15 accepted a v15 DB")
	}
	if _, err := os.Stat(repeatBackup); !os.IsNotExist(err) {
		t.Fatalf("repeat Upgrade14To15 wrote backup: %v", err)
	}

	// Verify exact blob dedup, ref_count=2, preserved environment-slot, and exact usage delta!
	db, err := engine.Open(ctx, cfg)
	if err != nil {
		t.Fatalf("ordinary Open after Upgrade14To15 failed: %v", err)
	}
	var blobs, refCount, envSlots, rowsAfter, bytesAfter int64
	if err := db.Read(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*),coalesce(SUM(ref_count),0) FROM core_snapshot_blobs WHERE scope=?`, scope).Scan(&blobs, &refCount); err != nil {
			return err
		}
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM core_configuration_agent_index WHERE scope=? AND kind='environment-slot' AND commit_id=?`, scope, dupCommit).Scan(&envSlots); err != nil {
			return err
		}
		return tx.QueryRowContext(ctx, `SELECT rows,bytes FROM core_data_usage WHERE scope=?`, scope).Scan(&rowsAfter, &bytesAfter)
	}); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if blobs != 1 || refCount != 2 || envSlots != 1 {
		db.Close()
		t.Fatalf("unexpected post-15 state: blobs=%d refCount=%d envSlots=%d", blobs, refCount, envSlots)
	}
	wantRows := rowsBefore + 1
	wantBytes := bytesBefore - int64(len(origPayload)+len(origManifest))
	if rowsAfter != wantRows || bytesAfter != wantBytes {
		db.Close()
		t.Fatalf("usage delta mismatch: got (%d,%d), want (%d,%d)", rowsAfter, bytesAfter, wantRows, wantBytes)
	}
	// Verify EXPLAIN QUERY PLAN for FK lookup on core_snapshots uses core_snapshots_content_digest!
	var fkPlan string
	if err := db.Read(ctx, func(ctx context.Context, tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `EXPLAIN QUERY PLAN SELECT id FROM core_snapshots WHERE scope=? AND content_digest=?`, scope, digest)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var a, b, c int
			var d string
			if err := rows.Scan(&a, &b, &c, &d); err != nil {
				return err
			}
			fkPlan += d + "; "
		}
		return rows.Err()
	}); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if !strings.Contains(fkPlan, "core_snapshots_content_digest") {
		db.Close()
		t.Fatalf("expected core_snapshots_content_digest index, got: %s", fkPlan)
	}
	// Verify live reference partial inverse index plan survives 14->15 swap!
	if err := db.Read(ctx, func(ctx context.Context, tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `EXPLAIN QUERY PLAN SELECT commit_id,slot FROM core_references INDEXED BY core_reference_robot_workflow_inverse WHERE scope=? AND domain='robot' AND current_main_live=1 AND target_domain='automation' AND target_resource_id='wf-1' AND target_commit_id='' AND slot>='workflow-binding:' AND slot<'workflow-binding;' AND json_extract(CAST(body AS TEXT),'$.mode')='tracking' AND json_extract(CAST(body AS TEXT),'$.target_branch')='main' AND json_extract(CAST(body AS TEXT),'$.target_component_id')=''`, scope)
		if err != nil {
			return err
		}
		defer rows.Close()
		var plan string
		for rows.Next() {
			var a, b, c int
			var d string
			if err := rows.Scan(&a, &b, &c, &d); err != nil {
				return err
			}
			plan += d + "; "
		}
		if !strings.Contains(plan, "core_reference_robot_workflow_inverse") {
			t.Fatalf("expected core_reference_robot_workflow_inverse after 14->15 swap, got: %s", plan)
		}
		return rows.Err()
	}); err != nil {
		db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Step 3: Verify separate offline CompactDatabase (VACUUM) preserves database_id & integrity!
	compactReceipt, err := engine.CompactDatabase(ctx, cfg, filepath.Join(backups, "precompact.db"))
	if err != nil {
		t.Fatalf("CompactDatabase failed: %v", err)
	}
	if compactReceipt.DatabaseID != receipt.DatabaseID || compactReceipt.FreelistAfter != 0 || compactReceipt.BytesAfter <= 0 {
		t.Fatalf("unexpected CompactReceipt: %+v", compactReceipt)
	}
}

func TestUpgrade14To15RejectsCorruptSingletonAndNearCapRows(t *testing.T) {
	t.Run("corrupt-singleton", func(t *testing.T) {
		ctx := t.Context()
		cfg, backups := realThirteenFixture(t)
		if _, err := coredata.Upgrade13To14(ctx, cfg, filepath.Join(backups, "pre14.db")); err != nil {
			t.Fatal(err)
		}
		rawDB, err := sql.Open("sqlite", cfg.Path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rawDB.ExecContext(ctx, `UPDATE core_snapshots SET payload=CAST('{"corrupt":true}' AS BLOB)`); err != nil {
			rawDB.Close()
			t.Fatal(err)
		}
		rawDB.Close()
		if _, err := coredata.Upgrade14To15(ctx, cfg, filepath.Join(backups, "pre15.db")); errCode(err) != "data_loss" {
			t.Fatalf("expected data_loss on corrupt singleton during Upgrade14To15, got %v", err)
		}
	})

	t.Run("corrupt-commit-body-metadata", func(t *testing.T) {
		ctx := t.Context()
		cfg, backups := realThirteenFixture(t)
		if _, err := coredata.Upgrade13To14(ctx, cfg, filepath.Join(backups, "pre14.db")); err != nil {
			t.Fatal(err)
		}
		rawDB, err := sql.Open("sqlite", cfg.Path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rawDB.ExecContext(ctx, `UPDATE core_snapshots SET body=CAST(json_set(CAST(body AS TEXT),'$.catalog_digest','0000000000000000000000000000000000000000000000000000000000000000') AS BLOB)`); err != nil {
			rawDB.Close()
			t.Fatal(err)
		}
		rawDB.Close()
		if _, err := coredata.Upgrade14To15(ctx, cfg, filepath.Join(backups, "pre15-body.db")); errCode(err) != "data_loss" {
			t.Fatalf("expected data_loss on mismatched commit body metadata during Upgrade14To15, got %v", err)
		}
	})

	t.Run("near-cap-rows", func(t *testing.T) {
		ctx := t.Context()
		cfg, backups := realThirteenFixture(t)
		if _, err := coredata.Upgrade13To14(ctx, cfg, filepath.Join(backups, "pre14.db")); err != nil {
			t.Fatal(err)
		}
		rawDB, err := sql.Open("sqlite", cfg.Path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rawDB.ExecContext(ctx, `UPDATE core_data_usage SET rows=?`, coredata.MaxScopeRows); err != nil {
			rawDB.Close()
			t.Fatal(err)
		}
		rawDB.Close()
		if _, err := coredata.Upgrade14To15(ctx, cfg, filepath.Join(backups, "pre15.db")); errCode(err) != "resource_exhausted" {
			t.Fatalf("expected resource_exhausted when blob rows exceed MaxScopeRows, got %v", err)
		}
	})
}
