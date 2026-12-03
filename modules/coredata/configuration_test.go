package coredata

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/XGC-Team/xgc2-storage/api"
	"github.com/XGC-Team/xgc2-storage/modules/coredata/model"
)

func configurationFixture(t *testing.T) (*sql.DB, context.Context, model.ConfigurationDomainGuard) {
	t.Helper()
	db, ctx := fixture(t)
	g := model.ConfigurationDomainGuard{Key: "test", SchemaIdentity: "catalog-v1", SchemaVersion: 1, RegistryDigest: strings.Repeat("a", 64)}
	tx, e := db.BeginTx(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer tx.Rollback()
	if e = declareDomains(ctx, tx, []model.ConfigurationDomainDeclaration{{Key: g.Key, SchemaIdentity: g.SchemaIdentity, SchemaVersion: g.SchemaVersion, RegistryDigest: g.RegistryDigest, MainVisibility: true}}); e != nil {
		t.Fatal(e)
	}
	if e = tx.Commit(); e != nil {
		t.Fatal(e)
	}
	return db, ctx, g
}
func configurationSnapshotForTest(t *testing.T, id, tag string, before model.ValidatedConfigurationManifest, component bool, refs []model.ConfigurationReference) model.PreparedConfigurationSnapshot {
	t.Helper()
	nodes := []model.ConfigurationManifestNode{{ID: "root", Kind: "root"}}
	if component {
		nodes = append(nodes, model.ConfigurationManifestNode{ID: "x", ParentID: "root", Name: "X", Kind: "document", DocumentKind: "test.data.v1", PayloadDigest: strings.Repeat(tag, 64)})
	}
	v, e := model.ValidateConfigurationManifest(model.ConfigurationManifest{Nodes: nodes})
	if e != nil {
		t.Fatal(e)
	}
	manifest, _ := json.Marshal(model.ConfigurationManifest{Nodes: v.Nodes})
	changes, summary, e := model.DiffConfigurationManifests(before, v)
	if e != nil {
		t.Fatal(e)
	}
	return model.PreparedConfigurationSnapshot{RootDigest: v.RootDigest, Payload: []byte(fmt.Sprintf("{ \"identity\": {\"active\":true}, \"body\":{\"value\":\"%s\"} }", tag)), Manifest: manifest, Identity: []byte(`{"active":true}`), CatalogSummary: []byte(`{"label":"fixture"}`), Associations: []model.ConfigurationAgentAssociation{}, References: refs, Change: model.ConfigurationChange{ID: id, Summary: summary, Nodes: changes}}
}
func configurationCreateForTest(t *testing.T, g model.ConfigurationDomainGuard, id string, refs []model.ConfigurationReference) model.ConfigurationResourceCreate {
	return model.ConfigurationResourceCreate{Domain: g, Mutation: model.ConfigurationMutation{Key: "create-" + id, IntentDigest: strings.Repeat("a", 64), Actor: "tester"}, ResourceID: id, BranchID: id + "-main", CommitID: id + "-v1", Namespace: model.ConfigurationNamespaceGuard{ExpectedRevision: "0"}, Name: id, NameKey: id, Snapshot: configurationSnapshotForTest(t, id+"-change1", "a", model.ValidatedConfigurationManifest{}, true, refs)}
}
func configurationWrite(t *testing.T, db *sql.DB, ctx context.Context, op string, q any) model.ConfigurationMutationResult {
	t.Helper()
	raw, e := run(t, db, ctx, op, q)
	if e != nil {
		t.Fatal(e)
	}
	var out model.ConfigurationMutationResult
	if e = json.Unmarshal(raw, &out); e != nil {
		t.Fatal(e)
	}
	if !out.Found {
		t.Fatal("missing product receipt result")
	}
	return out
}
func configurationCommitForTest(t *testing.T, g model.ConfigurationDomainGuard, out model.ConfigurationMutationResult, key, tag string, component bool, refs []model.ConfigurationReference, before []byte) model.ConfigurationResourceCommit {
	t.Helper()
	v, e := model.DecodeConfigurationManifest(before)
	if e != nil {
		t.Fatal(e)
	}
	h := out.Result.Head
	guard := model.ConfigurationBranchGuard{ID: h.Branch.ID, ExpectedRevision: h.Branch.Revision, CommitID: h.Commit.ID, ContentDigest: h.Commit.ContentDigest}
	return model.ConfigurationResourceCommit{Domain: g, Mutation: model.ConfigurationMutation{Key: key, IntentDigest: strings.Repeat("b", 64), Actor: "tester"}, ResourceID: h.Resource.ID, Branch: guard, Main: guard, CommitID: key + "-commit", Name: h.Resource.Name, NameKey: h.Resource.NameKey, Snapshot: configurationSnapshotForTest(t, key+"-change", tag, v, component, refs)}
}
func configurationCode(t *testing.T, e error, code string) {
	t.Helper()
	var a *api.Error
	if !errors.As(e, &a) || a.Code != code {
		t.Fatalf("want %s got %v", code, e)
	}
}
func configurationCounts(t *testing.T, db *sql.DB, ctx context.Context) string {
	t.Helper()
	var rows, bytes int64
	if e := db.QueryRowContext(ctx, "SELECT rows,bytes FROM core_data_usage WHERE scope=?", testScope).Scan(&rows, &bytes); e != nil && !errors.Is(e, sql.ErrNoRows) {
		t.Fatal(e)
	}
	return fmt.Sprint(count(t, db, ctx, "core_resources"), count(t, db, ctx, "core_branches"), count(t, db, ctx, "core_snapshot_blobs"), count(t, db, ctx, "core_snapshots"), count(t, db, ctx, "core_references"), count(t, db, ctx, "core_configuration_agent_index"), count(t, db, ctx, "core_configuration_catalog_cuts"), count(t, db, ctx, "core_changes"), count(t, db, ctx, "core_configuration_receipts"), rows, bytes)
}
func configurationQuotaBytes(t *testing.T, db *sql.DB, ctx context.Context) (charged, live int64) {
	t.Helper()
	if err := db.QueryRowContext(ctx, "SELECT bytes FROM core_data_usage WHERE scope=?", testScope).Scan(&charged); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"core_namespaces", "core_resources", "core_branches", "core_snapshot_blobs", "core_snapshots", "core_references", "core_configuration_agent_index", "core_configuration_catalog_cuts", "core_changes", "core_configuration_receipts", "core_catalog_receipts"} {
		expression := "length(body)"
		if table == "core_snapshot_blobs" {
			expression = "length(payload)+length(manifest)"
		}
		if table == "core_snapshots" {
			expression += "+length(identity_json)+length(catalog_summary_json)"
		}
		if table == "core_configuration_agent_index" {
			expression = "length(CAST(kind AS BLOB))+length(CAST(agent_id AS BLOB))+length(CAST(slot_id AS BLOB))+length(CAST(related_robot_resource_id AS BLOB))"
		}
		if table == "core_configuration_catalog_cuts" {
			expression = "length(CAST(scope AS BLOB))+length(CAST(domain AS BLOB))+length(CAST(selector AS BLOB))+length(CAST(namespace_id AS BLOB))+64"
		}
		var bytes int64
		if err := db.QueryRowContext(ctx, "SELECT coalesce(sum("+expression+"),0) FROM "+table+" WHERE scope=?", testScope).Scan(&bytes); err != nil {
			t.Fatal(err)
		}
		live += bytes
	}
	return
}
func TestConfigurationAtomicReplayCASAndBytes(t *testing.T) {
	db, ctx, g := configurationFixture(t)
	q := configurationCreateForTest(t, g, "resource", nil)
	first := configurationWrite(t, db, ctx, model.ResourceCreateOperation, q)
	wantPlan, _ := model.ConfigurationCreatePlanDigest(q)
	if first.PlanDigest != wantPlan || first.Result.Head.Resource.NextVersion != "2" {
		t.Fatal(first)
	}
	raw, e := run(t, db, ctx, resourceSnapshotOperation, model.ConfigurationResourceRead{Domain: g, ResourceID: q.ResourceID, Branch: "main"})
	if e != nil {
		t.Fatal(e)
	}
	var snap model.ConfigurationResourceSnapshot
	json.Unmarshal(raw, &snap)
	if string(snap.Payload) != string(q.Snapshot.Payload) || string(snap.Manifest) != string(q.Snapshot.Manifest) || snap.CurrentMain.Branch.CommitID != q.CommitID {
		t.Fatal("frozen bytes/main pin drift")
	}
	before := configurationCounts(t, db, ctx)
	loser := q
	loser.ResourceID = "loser"
	loser.BranchID = "loser-main"
	loser.CommitID = "loser-v1"
	loser.Namespace = model.ConfigurationNamespaceGuard{ID: "absent", ExpectedRevision: "99"}
	loser.Snapshot.Payload = []byte(`invalid loser bytes`)
	replay := configurationWrite(t, db, ctx, model.ResourceCreateOperation, loser)
	if !replay.Replayed || replay.PlanDigest != first.PlanDigest || replay.Result.Head.Commit.ID != q.CommitID || before != configurationCounts(t, db, ctx) {
		t.Fatal("product receipt did not precede loser guards/bytes")
	}
	loser.Mutation.IntentDigest = strings.Repeat("c", 64)
	_, e = run(t, db, ctx, model.ResourceCreateOperation, loser)
	configurationCode(t, e, "conflict")
	commit := configurationCommitForTest(t, g, first, "write-two", "b", true, nil, q.Snapshot.Manifest)
	chargedBefore, liveBefore := configurationQuotaBytes(t, db, ctx)
	second := configurationWrite(t, db, ctx, model.ResourceCommitOperation, commit)
	chargedAfter, liveAfter := configurationQuotaBytes(t, db, ctx)
	if chargedAfter-chargedBefore != liveAfter-liveBefore {
		t.Fatalf("commit charged %d bytes but live rows grew by %d", chargedAfter-chargedBefore, liveAfter-liveBefore)
	}
	if second.Result.Head.Commit.Version != "2" || second.Result.Head.Resource.NextVersion != "3" {
		t.Fatal(second)
	}
	stale := commit
	stale.Mutation.Key = "stale"
	stale.CommitID = "stale-commit"
	stale.Snapshot.Change.ID = "stale-change"
	before = configurationCounts(t, db, ctx)
	_, e = run(t, db, ctx, model.ResourceCommitOperation, stale)
	configurationCode(t, e, "conflict")
	if before != configurationCounts(t, db, ctx) {
		t.Fatal("stale CAS drift")
	}
}

func TestConfigurationProjectionRefusalHasNoEffect(t *testing.T) {
	db, ctx, domain := configurationFixture(t)
	q := configurationCreateForTest(t, domain, "valid", nil)
	created := configurationWrite(t, db, ctx, model.ResourceCreateOperation, q)
	before := configurationCounts(t, db, ctx)
	for _, scenario := range []struct {
		name              string
		identity, summary []byte
		code              string
	}{
		{"missing identity", nil, []byte(`{}`), "invalid_argument"},
		{"mismatched identity", []byte(`{"active":false}`), []byte(`{}`), "invalid_argument"},
		{"missing summary", q.Snapshot.Identity, nil, "invalid_argument"},
		{"nonobject summary", q.Snapshot.Identity, []byte(`[]`), "invalid_argument"},
		{"oversized summary", q.Snapshot.Identity, []byte(`{"value":"` + strings.Repeat("x", model.MaxConfigurationCatalogSummaryBytes) + `"}`), "resource_exhausted"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			create := configurationCreateForTest(t, domain, "bad-"+strings.ReplaceAll(scenario.name, " ", "-"), nil)
			create.Snapshot.Identity, create.Snapshot.CatalogSummary = scenario.identity, scenario.summary
			_, err := run(t, db, ctx, model.ResourceCreateOperation, create)
			configurationCode(t, err, scenario.code)
			noop := configurationCommitForTest(t, domain, created, "bad-noop-"+strings.ReplaceAll(scenario.name, " ", "-"), "a", true, nil, q.Snapshot.Manifest)
			noop.Snapshot.Identity, noop.Snapshot.CatalogSummary = scenario.identity, scenario.summary
			_, err = run(t, db, ctx, model.ResourceCommitOperation, noop)
			configurationCode(t, err, scenario.code)
			if before != configurationCounts(t, db, ctx) {
				t.Fatal("rejected projection changed rows or quota")
			}
		})
	}
}

func TestCloneAdmissionCountsCompleteControlAndProjectionBytes(t *testing.T) {
	q := model.ConfigurationNamespaceClone{
		Name: "Copy", Namespaces: []model.ConfigurationNamespaceMapping{{SourceID: "source", TargetID: "target", ExpectedRevision: "1"}},
		Resources: []model.ConfigurationResourceCreate{{ResourceID: "r", Snapshot: model.PreparedConfigurationSnapshot{
			Payload: []byte(`{"identity":{},"body":{}}`), Manifest: []byte(`{"nodes":[]}`), Identity: []byte(`{}`), CatalogSummary: []byte(`{"x":"value"}`),
			References: []model.ConfigurationReference{{Slot: "s", TargetResourceID: "large-control"}},
			Change:     model.ConfigurationChange{Summary: "control\nmetadata", Nodes: []model.ConfigurationNodeChange{{NodeID: "node", BeforePath: strings.Repeat("路径", 200)}}},
		}}},
	}
	control := q
	control.Resources = append([]model.ConfigurationResourceCreate(nil), q.Resources...)
	p := &control.Resources[0].Snapshot
	bytes := len(p.Payload) + len(p.Manifest) + len(p.Identity) + len(p.CatalogSummary)
	p.Payload, p.Manifest, p.Identity, p.CatalogSummary = nil, nil, nil, nil
	encoded, err := encode(control)
	if err != nil {
		t.Fatal(err)
	}
	got, err := cloneBytes(q)
	if err != nil || got != len(encoded)+bytes || len(q.Resources[0].Snapshot.Identity) == 0 {
		t.Fatalf("clone accounting=%d want=%d err=%v", got, len(encoded)+bytes, err)
	}
}
func TestConfigurationC1NoopLocationAndLateReceiptRollback(t *testing.T) {
	db, ctx, g := configurationFixture(t)
	q := configurationCreateForTest(t, g, "resource", nil)
	first := configurationWrite(t, db, ctx, model.ResourceCreateOperation, q)
	no := configurationCommitForTest(t, g, first, "noop", "a", true, nil, q.Snapshot.Manifest)
	before := configurationCounts(t, db, ctx)
	bad := no
	bad.Name = "renamed"
	bad.NameKey = "renamed"
	bad.ExpectedResourceRevision = "1"
	_, e := run(t, db, ctx, model.ResourceCommitOperation, bad)
	configurationCode(t, e, "invalid_argument")
	if before != configurationCounts(t, db, ctx) {
		t.Fatal("C1 wrote state")
	}
	noop := configurationWrite(t, db, ctx, model.ResourceCommitOperation, no)
	if noop.Result.Disposition != "noop" || noop.Result.Head != first.Result.Head {
		t.Fatal("noop changed persisted metadata")
	}
	execSQL(t, db, ctx, "INSERT INTO core_namespaces VALUES(?,?,?,NULL,?,?,1,0,?)", testScope, g.Key, "destination", "Destination", "destination", []byte(`{}`))
	move := no
	move.Mutation.Key = "move"
	move.MoveTo = &model.ConfigurationNamespaceGuard{ID: "destination", ExpectedRevision: "1"}
	move.ExpectedResourceRevision = "1"
	move.Snapshot.Change.ID = "move-change"
	chargedBefore, liveBefore := configurationQuotaBytes(t, db, ctx)
	moved := configurationWrite(t, db, ctx, model.ResourceCommitOperation, move)
	chargedAfter, liveAfter := configurationQuotaBytes(t, db, ctx)
	if chargedAfter-chargedBefore != liveAfter-liveBefore {
		t.Fatalf("identity-only move charged %d bytes but live rows grew by %d", chargedAfter-chargedBefore, liveAfter-liveBefore)
	}
	if moved.Result.Disposition != "identity-only" || moved.Result.Head.Resource.NamespaceID != "destination" || moved.Result.Head.Resource.Revision != "2" || moved.Result.Head.Commit != first.Result.Head.Commit || moved.Result.Head.Branch != first.Result.Head.Branch {
		t.Fatal("move changed immutable bytes/version/branch")
	}
	execSQL(t, db, ctx, `CREATE TRIGGER reject_product_receipt BEFORE INSERT ON core_configuration_receipts WHEN NEW.mutation_key='late' BEGIN SELECT RAISE(ABORT,'late receipt fault'); END`)
	late := configurationCommitForTest(t, g, moved, "late", "b", true, nil, q.Snapshot.Manifest)
	before = configurationCounts(t, db, ctx)
	_, e = run(t, db, ctx, model.ResourceCommitOperation, late)
	if e == nil {
		t.Fatal("late fault succeeded")
	}
	if before != configurationCounts(t, db, ctx) {
		t.Fatal("late receipt failure leaked quota/rows")
	}
	var main string
	db.QueryRowContext(ctx, "SELECT main_commit_id FROM core_resources WHERE id=?", q.ResourceID).Scan(&main)
	if main != q.CommitID {
		t.Fatal("late failure leaked pointer")
	}
}
func TestConfigurationC2PostStateAndOtherLiveSource(t *testing.T) {
	db, ctx, g := configurationFixture(t)
	self := model.ConfigurationReference{Slot: "self", Mode: "tracking", TargetDomain: g.Key, TargetResourceID: "resource", TargetBranch: "main", TargetComponentID: "x"}
	q := configurationCreateForTest(t, g, "resource", []model.ConfigurationReference{self})
	first := configurationWrite(t, db, ctx, model.ResourceCreateOperation, q)
	retained := configurationCommitForTest(t, g, first, "retain-self", "b", false, []model.ConfigurationReference{self}, q.Snapshot.Manifest)
	before := configurationCounts(t, db, ctx)
	_, e := run(t, db, ctx, model.ResourceCommitOperation, retained)
	configurationCode(t, e, "not_found")
	if before != configurationCounts(t, db, ctx) {
		t.Fatal("invalid new self reference committed")
	}
	deleted := retained
	deleted.Mutation.Key = "delete-self"
	deleted.CommitID = "delete-self-commit"
	deleted.Snapshot.Change.ID = "delete-self-change"
	deleted.Snapshot.References = nil
	second := configurationWrite(t, db, ctx, model.ResourceCommitOperation, deleted)
	restore := configurationCommitForTest(t, g, second, "restore-x", "c", true, nil, deleted.Snapshot.Manifest)
	third := configurationWrite(t, db, ctx, model.ResourceCommitOperation, restore)
	other := configurationCreateForTest(t, g, "other", []model.ConfigurationReference{self})
	other.Snapshot.References[0].Slot = "target"
	configurationWrite(t, db, ctx, model.ResourceCreateOperation, other)
	remove := configurationCommitForTest(t, g, third, "blocked", "d", false, nil, restore.Snapshot.Manifest)
	before = configurationCounts(t, db, ctx)
	_, e = run(t, db, ctx, model.ResourceCommitOperation, remove)
	configurationCode(t, e, "failed_precondition")
	if before != configurationCounts(t, db, ctx) {
		t.Fatal("other live source blocker bypassed")
	}
	pinned := configurationCreateForTest(t, g, "bad-pin", []model.ConfigurationReference{{Slot: "pin", Mode: "pinned", TargetDomain: g.Key, TargetResourceID: q.ResourceID, TargetBranch: "main", TargetCommitID: q.CommitID, TargetVersion: "99", TargetRootDigest: q.Snapshot.RootDigest}})
	_, e = run(t, db, ctx, model.ResourceCreateOperation, pinned)
	configurationCode(t, e, "conflict")
}

func TestConfigurationSameCommitOtherBranchStillBlocksAndBounds(t *testing.T) {
	db, ctx, g := configurationFixture(t)
	self := model.ConfigurationReference{Slot: "self", Mode: "tracking", TargetDomain: g.Key, TargetResourceID: "resource", TargetBranch: "main", TargetComponentID: "x"}
	q := configurationCreateForTest(t, g, "resource", []model.ConfigurationReference{self})
	first := configurationWrite(t, db, ctx, model.ResourceCreateOperation, q)
	b := first.Result.Head.Branch
	b.ID = "resource-dev"
	b.Name = "dev"
	b.NameKey = "dev"
	body, _ := json.Marshal(b)
	execSQL(t, db, ctx, "INSERT INTO core_branches VALUES(?,?,?,?,?,?,?,?)", testScope, g.Key, b.ID, b.ResourceID, b.NameKey, b.HeadCommitID, b.Revision, body)
	remove := configurationCommitForTest(t, g, first, "other-branch-block", "b", false, nil, q.Snapshot.Manifest)
	before := configurationCounts(t, db, ctx)
	_, e := run(t, db, ctx, model.ResourceCommitOperation, remove)
	configurationCode(t, e, "failed_precondition")
	if before != configurationCounts(t, db, ctx) {
		t.Fatal("shared-head different branch was excluded")
	}
	tooMany := configurationCommitForTest(t, g, first, "too-many-noop", "a", true, nil, q.Snapshot.Manifest)
	tooMany.Snapshot.References = make([]model.ConfigurationReference, model.MaxConfigurationReferences+1)
	_, e = run(t, db, ctx, model.ResourceCommitOperation, tooMany)
	configurationCode(t, e, "resource_exhausted")
	if before != configurationCounts(t, db, ctx) {
		t.Fatal("noop bound failure wrote rows/quota")
	}
	bad := configurationCreateForTest(t, g, "bad-manifest", nil)
	bad.Snapshot.Change.Nodes = nil
	_, e = run(t, db, ctx, model.ResourceCreateOperation, bad)
	configurationCode(t, e, "invalid_argument")
	if before != configurationCounts(t, db, ctx) {
		t.Fatal("incomplete audit accepted")
	}
	bad = configurationCreateForTest(t, g, "duplicate-identity", nil)
	bad.Snapshot.Payload = []byte(`{"identity":{"active":true},"identity":{"active":false},"body":{}}`)
	_, e = run(t, db, ctx, model.ResourceCreateOperation, bad)
	configurationCode(t, e, "invalid_argument")
	if before != configurationCounts(t, db, ctx) {
		t.Fatal("ambiguous envelope accepted")
	}
}
func TestConfigurationReferenceSharedHeadOwnership(t *testing.T) {
	db, ctx, g := configurationFixture(t)
	q := configurationCreateForTest(t, g, "target", nil)
	first := configurationWrite(t, db, ctx, model.ResourceCreateOperation, q)
	b := first.Result.Head.Branch
	b.ID, b.Name, b.NameKey = "target-dev", "dev", "dev"
	body, _ := json.Marshal(b)
	execSQL(t, db, ctx, "INSERT INTO core_branches VALUES(?,?,?,?,?,?,?,?)", testScope, g.Key, b.ID, b.ResourceID, b.NameKey, b.HeadCommitID, b.Revision, body)
	refs := []model.ConfigurationReference{
		{Slot: "tracking", Mode: "tracking", TargetDomain: g.Key, TargetResourceID: q.ResourceID, TargetBranch: "dev", TargetComponentID: "x"},
		{Slot: "pinned", Mode: "pinned", TargetDomain: g.Key, TargetResourceID: q.ResourceID, TargetBranch: "dev", TargetComponentID: "x", TargetCommitID: q.CommitID, TargetVersion: "1", TargetRootDigest: q.Snapshot.RootDigest},
	}
	source := configurationWrite(t, db, ctx, model.ResourceCreateOperation, configurationCreateForTest(t, g, "source", refs))
	if source.Result.Head.Commit.Version != "1" {
		t.Fatal("shared owned immutable head was not accepted")
	}
	// Both individual FKs and the snapshot body agree, but its original branch
	// belongs to another aggregate. Neither live selector nor exact pins bypass it.
	c := first.Result.Head.Commit
	c.BranchID = source.Result.Head.Branch.ID
	body, _ = json.Marshal(c)
	execSQL(t, db, ctx, "UPDATE core_snapshots SET branch_id=?,body=? WHERE scope=? AND domain=? AND id=?", c.BranchID, body, testScope, g.Key, c.ID)
	for _, ref := range refs {
		before := configurationCounts(t, db, ctx)
		bad := configurationCreateForTest(t, g, "bad-"+ref.Mode, []model.ConfigurationReference{ref})
		_, e := run(t, db, ctx, model.ResourceCreateOperation, bad)
		configurationCode(t, e, "data_loss")
		if before != configurationCounts(t, db, ctx) {
			t.Fatal("invalid reference owner left rows or quota")
		}
	}
}

func TestConfigurationTrackingAndPinnedModeSeparation(t *testing.T) {
	db, ctx, g := configurationFixture(t)
	logical := model.ConfigurationReference{Slot: "self", Mode: "tracking", TargetDomain: g.Key, TargetResourceID: "resource", TargetBranch: "main", TargetComponentID: "x"}
	q := configurationCreateForTest(t, g, "resource", []model.ConfigurationReference{logical})
	first := configurationWrite(t, db, ctx, model.ResourceCreateOperation, q)
	content, e := model.ConfigurationContentDigest(q.Snapshot.Payload, q.Snapshot.Manifest, q.Snapshot.Identity, q.Snapshot.CatalogSummary, q.Snapshot.References, q.Snapshot.Associations)
	if e != nil || content != first.Result.Head.Commit.ContentDigest {
		t.Fatal("logical references changed during resolution/hash", e)
	}
	raw, e := run(t, db, ctx, resourceSnapshotOperation, model.ConfigurationResourceRead{Domain: g, ResourceID: q.ResourceID, Branch: "main"})
	if e != nil {
		t.Fatal(e)
	}
	var snapshot model.ConfigurationResourceSnapshot
	if e = json.Unmarshal(raw, &snapshot); e != nil || len(snapshot.References) != 1 || snapshot.References[0] != logical {
		t.Fatal("tracking reference was converted or filled with a resolved pin", e)
	}
	for _, fields := range []string{"all", "commit", "version", "root"} {
		ref := logical
		if fields == "all" || fields == "commit" {
			ref.TargetCommitID = q.CommitID
		}
		if fields == "all" || fields == "version" {
			ref.TargetVersion = "1"
		}
		if fields == "all" || fields == "root" {
			ref.TargetRootDigest = q.Snapshot.RootDigest
		}
		for _, kind := range []string{"create", "commit", "noop"} {
			key := "tracking-pin-" + fields + "-" + kind
			var plan any
			op := model.ResourceCommitOperation
			if kind == "create" {
				plan = configurationCreateForTest(t, g, key, []model.ConfigurationReference{ref})
				op = model.ResourceCreateOperation
			} else {
				tag := "b"
				if kind == "noop" {
					tag = "a"
				}
				plan = configurationCommitForTest(t, g, first, key, tag, true, []model.ConfigurationReference{ref}, q.Snapshot.Manifest)
			}
			before := configurationCounts(t, db, ctx)
			_, e = run(t, db, ctx, op, plan)
			configurationCode(t, e, "invalid_argument")
			if before != configurationCounts(t, db, ctx) {
				t.Fatal("invalid tracking pin left rows or quota", key)
			}
		}
		if _, e = model.ConfigurationContentDigest(q.Snapshot.Payload, q.Snapshot.Manifest, q.Snapshot.Identity, q.Snapshot.CatalogSummary, []model.ConfigurationReference{ref}, q.Snapshot.Associations); e == nil {
			t.Fatal("shared content digest accepted tracking pin", fields)
		}
	}
	pinned := logical
	pinned.Mode, pinned.TargetCommitID, pinned.TargetVersion, pinned.TargetRootDigest = "pinned", q.CommitID, "1", q.Snapshot.RootDigest
	bad := pinned
	bad.TargetVersion = "9223372036854775808"
	before := configurationCounts(t, db, ctx)
	_, e = run(t, db, ctx, model.ResourceCreateOperation, configurationCreateForTest(t, g, "overflow-pin", []model.ConfigurationReference{bad}))
	configurationCode(t, e, "invalid_argument")
	if before != configurationCounts(t, db, ctx) {
		t.Fatal("overflowing pinned version left rows or quota")
	}
	// Historical pinned X remains an immutable target when this new main lacks X.
	commit := configurationCommitForTest(t, g, first, "pinned-history", "b", false, []model.ConfigurationReference{pinned}, q.Snapshot.Manifest)
	second := configurationWrite(t, db, ctx, model.ResourceCommitOperation, commit)
	if second.Result.Head.Commit.ID != commit.CommitID {
		t.Fatal("historical pin was compared to the prospective live head")
	}
}

func TestConfigurationAcceptedCatalogAndCanonicalLargeVersion(t *testing.T) {
	db, ctx, g := configurationFixture(t)
	q := configurationCreateForTest(t, g, "resource", nil)
	q.Name = strings.Repeat("界", 160)
	q.NameKey = q.Name
	first := configurationWrite(t, db, ctx, model.ResourceCreateOperation, q)
	r := first.Result.Head.Resource
	r.NextVersion = "9007199254740993"
	body, _ := json.Marshal(r)
	execSQL(t, db, ctx, "UPDATE core_resources SET body=? WHERE id=?", body, r.ID)
	next := configurationCommitForTest(t, g, first, "large-version", "b", true, nil, q.Snapshot.Manifest)
	second := configurationWrite(t, db, ctx, model.ResourceCommitOperation, next)
	if second.Result.Head.Commit.Version != "9007199254740993" || second.Result.Head.Resource.NextVersion != "9007199254740994" {
		t.Fatal("large decimal drift")
	}
	newg := g
	newg.SchemaIdentity = "catalog-changed"
	newg.RegistryDigest = strings.Repeat("b", 64)
	tx, e := db.BeginTx(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	e = declareDomains(ctx, tx, []model.ConfigurationDomainDeclaration{{Key: g.Key, SchemaIdentity: newg.SchemaIdentity, SchemaVersion: 1, RegistryDigest: newg.RegistryDigest, MainVisibility: true}})
	if e != nil {
		t.Fatal(e)
	}
	if e = tx.Commit(); e != nil {
		t.Fatal(e)
	}
	_, e = run(t, db, ctx, resourceSnapshotOperation, model.ConfigurationResourceRead{Domain: g, ResourceID: r.ID, CommitID: q.CommitID})
	configurationCode(t, e, "conflict")
	raw, e := run(t, db, ctx, resourceSnapshotOperation, model.ConfigurationResourceRead{Domain: newg, ResourceID: r.ID, CommitID: q.CommitID})
	if e != nil {
		t.Fatal(e)
	}
	var history model.ConfigurationResourceSnapshot
	json.Unmarshal(raw, &history)
	if history.Head.Commit.ID != q.CommitID || history.CurrentMain.Branch.CommitID != next.CommitID || history.Head.Commit.SchemaVersion != 1 {
		t.Fatal("catalog change hid history or lost current-main pin")
	}
	_, e = run(t, db, ctx, model.ResourceCreateOperation, q)
	configurationCode(t, e, "conflict")
	_, e = run(t, db, ctx, receiptOperation, model.ConfigurationReceipt{Domain: g, Key: q.Mutation.Key, IntentDigest: q.Mutation.IntentDigest, Operations: []string{model.ResourceCreateOperation}})
	configurationCode(t, e, "conflict")
	q.Domain = newg
	replay := configurationWrite(t, db, ctx, model.ResourceCreateOperation, q)
	if !replay.Replayed || replay.PlanDigest != first.PlanDigest || replay.Result.Head != first.Result.Head {
		t.Fatal("current admitted catalog did not preserve original historical result/plan")
	}
	raw, e = run(t, db, ctx, receiptOperation, model.ConfigurationReceipt{Domain: newg, Key: q.Mutation.Key, IntentDigest: q.Mutation.IntentDigest, Operations: []string{model.ResourceCreateOperation}})
	if e != nil {
		t.Fatal(e)
	}
	var receipt model.ConfigurationMutationResult
	if json.Unmarshal(raw, &receipt) != nil || !receipt.Replayed || receipt.PlanDigest != first.PlanDigest || receipt.Result.Head != first.Result.Head {
		t.Fatal("current admitted readonly receipt changed original facts")
	}
	r = second.Result.Head.Resource
	r.NextVersion = "9223372036854775807"
	body, _ = json.Marshal(r)
	execSQL(t, db, ctx, "UPDATE core_resources SET body=? WHERE id=?", body, r.ID)
	overflow := configurationCommitForTest(t, newg, second, "overflow", "c", true, nil, next.Snapshot.Manifest)
	before := configurationCounts(t, db, ctx)
	_, e = run(t, db, ctx, model.ResourceCommitOperation, overflow)
	configurationCode(t, e, "resource_exhausted")
	if before != configurationCounts(t, db, ctx) {
		t.Fatal("overflow leaked state")
	}
}

func TestConfigurationSystemProvisioningIdentityAndCatalogPolicy(t *testing.T) {
	db, ctx, g := configurationFixture(t)
	g.Key = "system"
	tx, e := db.BeginTx(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	e = declareDomains(ctx, tx, []model.ConfigurationDomainDeclaration{{Key: g.Key, SchemaIdentity: g.SchemaIdentity, SchemaVersion: 1, RegistryDigest: g.RegistryDigest, MainVisibility: true, AllowSystemProvisioning: true}})
	if e != nil {
		t.Fatal(e)
	}
	if e = tx.Commit(); e != nil {
		t.Fatal(e)
	}
	q := configurationCreateForTest(t, g, "system-one", nil)
	q.System = true
	q.SystemKey = strings.Repeat("界", 160)
	first := configurationWrite(t, db, ctx, model.ResourceCreateOperation, q)
	duplicate := configurationCreateForTest(t, g, "system-two", nil)
	duplicate.System = true
	duplicate.SystemKey = q.SystemKey
	before := configurationCounts(t, db, ctx)
	_, e = run(t, db, ctx, model.ResourceCreateOperation, duplicate)
	configurationCode(t, e, "conflict")
	if before != configurationCounts(t, db, ctx) {
		t.Fatal("duplicate stable system identity committed")
	}
	rename := configurationCommitForTest(t, g, first, "protected-rename", "b", true, nil, q.Snapshot.Manifest)
	rename.Name = "renamed"
	rename.NameKey = "renamed"
	rename.ExpectedResourceRevision = "1"
	_, e = run(t, db, ctx, model.ResourceCommitOperation, rename)
	configurationCode(t, e, "failed_precondition")
	rename.AllowSystemRename = true
	renamed := configurationWrite(t, db, ctx, model.ResourceCommitOperation, rename)
	if renamed.Result.Head.Resource.ID != q.ResourceID || renamed.Result.Head.Resource.SystemKey != q.SystemKey {
		t.Fatal("authorized rename changed stable protected identity")
	}
	execSQL(t, db, ctx, "INSERT INTO core_namespaces VALUES(?,?,?,NULL,?,?,1,0,?)", testScope, g.Key, "templates-core", "Core", "core", []byte(`{}`))
	move := configurationCommitForTest(t, g, renamed, "protected-move", "c", true, nil, rename.Snapshot.Manifest)
	move.Name, move.NameKey = "renamed", "renamed"
	move.ExpectedResourceRevision = renamed.Result.Head.Resource.Revision
	move.MoveTo = &model.ConfigurationNamespaceGuard{ID: "templates-core", ExpectedRevision: "1"}
	move.AllowSystemRename = true
	_, e = run(t, db, ctx, model.ResourceCommitOperation, move)
	configurationCode(t, e, "failed_precondition")
	move.AllowSystemMove = true
	moved := configurationWrite(t, db, ctx, model.ResourceCommitOperation, move)
	if moved.Result.Head.Resource.ID != q.ResourceID || moved.Result.Head.Resource.SystemKey != q.SystemKey || moved.Result.Head.Resource.NamespaceID != "templates-core" {
		t.Fatal("authorized namespace move changed stable system identity")
	}
	provisioned := configurationCreateForTest(t, g, "system-in-namespace", nil)
	provisioned.System = true
	provisioned.SystemKey = "namespaced-system"
	provisioned.Namespace = *move.MoveTo
	created := configurationWrite(t, db, ctx, model.ResourceCreateOperation, provisioned)
	if created.Result.Head.Resource.NamespaceID != "templates-core" {
		t.Fatal("system resource lost its namespace")
	}
	tx, e = db.BeginTx(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	e = declareDomains(ctx, tx, []model.ConfigurationDomainDeclaration{{Key: g.Key, SchemaIdentity: "catalog-changed", SchemaVersion: 1, RegistryDigest: g.RegistryDigest, MainVisibility: true, AllowSystemProvisioning: false}})
	configurationCode(t, e, "conflict")
	tx.Rollback()
}

func TestConfigurationSnapshotBranchAggregateAndExactContentGuard(t *testing.T) {
	db, ctx, g := configurationFixture(t)
	q := configurationCreateForTest(t, g, "resource", nil)
	first := configurationWrite(t, db, ctx, model.ResourceCreateOperation, q)
	bad := configurationCommitForTest(t, g, first, "wrong-content", "b", true, nil, q.Snapshot.Manifest)
	bad.Branch.ContentDigest = strings.Repeat("0", 64)
	before := configurationCounts(t, db, ctx)
	_, e := run(t, db, ctx, model.ResourceCommitOperation, bad)
	configurationCode(t, e, "conflict")
	if before != configurationCounts(t, db, ctx) {
		t.Fatal("correct head with wrong content pin wrote facts")
	}
	other := configurationCreateForTest(t, g, "other", nil)
	second := configurationWrite(t, db, ctx, model.ResourceCreateOperation, other)
	// Both declared FKs still hold, but the immutable snapshot points to the
	// other aggregate's branch. Its scalar row and body deliberately agree.
	c := first.Result.Head.Commit
	c.BranchID = second.Result.Head.Branch.ID
	body, _ := json.Marshal(c)
	execSQL(t, db, ctx, "UPDATE core_snapshots SET branch_id=?,body=? WHERE scope=? AND domain=? AND id=?", c.BranchID, body, testScope, g.Key, c.ID)
	before = configurationCounts(t, db, ctx)
	validGuard := configurationCommitForTest(t, g, first, "foreign-owner", "b", true, nil, q.Snapshot.Manifest)
	_, e = run(t, db, ctx, model.ResourceCommitOperation, validGuard)
	configurationCode(t, e, "data_loss")
	if before != configurationCounts(t, db, ctx) {
		t.Fatal("foreign snapshot branch owner wrote facts")
	}
	_, e = run(t, db, ctx, resourceSnapshotOperation, model.ConfigurationResourceRead{Domain: g, ResourceID: q.ResourceID, Branch: "main"})
	configurationCode(t, e, "data_loss")
	// Selecting a different immutable commit still validates current-main's
	// owner while returning only its identity projection.
	otherCommit := second.Result.Head.Commit
	otherCommit.ID = "owned-history"
	otherCommit.ResourceID = first.Result.Head.Resource.ID
	otherCommit.BranchID = first.Result.Head.Branch.ID
	otherCommit.Version = "2"
	body, _ = json.Marshal(otherCommit)
	execSQL(t, db, ctx, "UPDATE core_snapshot_blobs SET ref_count=ref_count+1 WHERE scope=? AND content_digest=?", testScope, otherCommit.ContentDigest)
	execSQL(t, db, ctx, "INSERT INTO core_snapshots(scope,domain,id,resource_id,branch_id,version,source_commit_id,content_digest,identity_json,catalog_summary_json,body) VALUES(?,?,?,?,?,?,?,?,?,?,?)", testScope, g.Key, otherCommit.ID, otherCommit.ResourceID, otherCommit.BranchID, otherCommit.Version, "", otherCommit.ContentDigest, other.Snapshot.Identity, other.Snapshot.CatalogSummary, body)
	_, e = run(t, db, ctx, resourceSnapshotOperation, model.ConfigurationResourceRead{Domain: g, ResourceID: q.ResourceID, CommitID: otherCommit.ID})
	configurationCode(t, e, "data_loss")
}

func TestConfigurationCatalogUsesCurrentDomainAndBoundedOwnerViews(t *testing.T) {
	db, ctx, guard := configurationFixture(t)
	first := configurationWrite(t, db, ctx, model.ResourceCreateOperation, configurationCreateForTest(t, guard, "first", nil))
	configurationWrite(t, db, ctx, model.ResourceCreateOperation, configurationCreateForTest(t, guard, "second", nil))
	raw, err := run(t, db, ctx, model.ConfigurationResourcesOperation, model.ConfigurationCatalogRead{Domain: guard})
	if err != nil {
		t.Fatal(err)
	}
	var resources []model.ConfigurationResource
	if err = json.Unmarshal(raw, &resources); err != nil {
		t.Fatal(err)
	}
	if len(resources) != 2 || resources[0].ID != first.Result.Head.Resource.ID {
		t.Fatalf("catalog: %s", raw)
	}
	// A requested page is bounded without falsely failing when more rows exist.
	raw, err = run(t, db, ctx, model.ConfigurationResourcesOperation, model.ConfigurationCatalogRead{Domain: guard, Limit: 1, Offset: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(raw, &resources); err != nil || len(resources) != 1 || resources[0].ID != "second" {
		t.Fatalf("page: %s %v", raw, err)
	}
	stale := guard
	stale.RegistryDigest = strings.Repeat("b", 64)
	_, err = run(t, db, ctx, model.ConfigurationResourcesOperation, model.ConfigurationCatalogRead{Domain: stale})
	configurationCode(t, err, "conflict")
	raw, err = run(t, db, ctx, model.ConfigurationCommitsOperation, model.ConfigurationCatalogRead{Domain: guard, ID: "first"})
	if err != nil {
		t.Fatal(err)
	}
	var commits []model.ConfigurationCommit
	if err = json.Unmarshal(raw, &commits); err != nil || len(commits) != 1 || commits[0].ID != first.Result.Head.Commit.ID {
		t.Fatalf("commits: %s %v", raw, err)
	}
}

func TestConfigurationNamespaceOwnerCreateCASCycleReplayAndEmptyArchive(t *testing.T) {
	db, ctx, g := configurationFixture(t)
	root := model.ConfigurationNamespaceGuard{ExpectedRevision: "0"}
	create := model.ConfigurationNamespaceWrite{Domain: g, Mutation: model.ConfigurationMutation{Key: "ns-first", IntentDigest: strings.Repeat("a", 64), Actor: "tester"}, ID: "first", ExpectedRevision: "0", Parent: &root, Name: "First"}
	raw, err := run(t, db, ctx, model.ConfigurationNamespaceCreateOperation, create)
	if err != nil {
		t.Fatal(err)
	}
	var first model.ConfigurationNamespaceResult
	if err = json.Unmarshal(raw, &first); err != nil {
		t.Fatal(err)
	}
	create.ID = "different-attempt-id"
	raw, err = run(t, db, ctx, model.ConfigurationNamespaceCreateOperation, create)
	if err != nil {
		t.Fatal(err)
	}
	var replay model.ConfigurationNamespaceResult
	json.Unmarshal(raw, &replay)
	if !replay.Replayed || replay.Namespace.ID != first.Namespace.ID {
		t.Fatalf("replay lost winner: %s", raw)
	}
	parent := model.ConfigurationNamespaceGuard{ID: first.Namespace.ID, ExpectedRevision: first.Namespace.Revision}
	child := create
	child.ID = "child"
	child.Name = "Child"
	child.Mutation.Key = "ns-child"
	child.Parent = &parent
	raw, err = run(t, db, ctx, model.ConfigurationNamespaceCreateOperation, child)
	if err != nil {
		t.Fatal(err)
	}
	var second model.ConfigurationNamespaceResult
	json.Unmarshal(raw, &second)
	state := model.ConfigurationNamespaceWrite{Domain: g, Mutation: model.ConfigurationMutation{Key: "ns-archive-first", IntentDigest: strings.Repeat("b", 64), Actor: "tester"}, ID: "first", ExpectedRevision: "1", Archived: true}
	_, err = run(t, db, ctx, model.ConfigurationNamespaceStateOperation, state)
	configurationCode(t, err, "failed_precondition")
	descendant := model.ConfigurationNamespaceGuard{ID: "child", ExpectedRevision: "1"}
	move := model.ConfigurationNamespaceWrite{Domain: g, Mutation: model.ConfigurationMutation{Key: "ns-cycle", IntentDigest: strings.Repeat("c", 64), Actor: "tester"}, ID: "first", ExpectedRevision: "1", Parent: &descendant}
	_, err = run(t, db, ctx, model.ConfigurationNamespaceUpdateOperation, move)
	configurationCode(t, err, "failed_precondition")
	state.ID = "child"
	state.Mutation.Key = "ns-archive-child"
	raw, err = run(t, db, ctx, model.ConfigurationNamespaceStateOperation, state)
	if err != nil {
		t.Fatal(err)
	}
	var archived model.ConfigurationNamespaceResult
	json.Unmarshal(raw, &archived)
	if archived.Namespace.ArchivedAt == "" || archived.Namespace.Revision != "2" {
		t.Fatalf("archive: %s", raw)
	}
	state.ExpectedRevision = "2"
	state.Mutation.Key = "ns-already-archived"
	raw, err = run(t, db, ctx, model.ConfigurationNamespaceStateOperation, state)
	if err != nil {
		t.Fatal(err)
	}
	json.Unmarshal(raw, &archived)
	if archived.Namespace.Revision != "2" {
		t.Fatalf("noop changed revision: %s", raw)
	}
	// Catalog reads include archived entries only when explicitly requested.
	raw, err = run(t, db, ctx, model.ConfigurationNamespacesOperation, model.ConfigurationCatalogRead{Domain: g})
	if err != nil {
		t.Fatal(err)
	}
	var namespaces []model.ConfigurationNamespace
	json.Unmarshal(raw, &namespaces)
	if len(namespaces) != 1 || namespaces[0].ID != "first" {
		t.Fatalf("namespaces: %s", raw)
	}
}
