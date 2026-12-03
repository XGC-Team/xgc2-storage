package coredata

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/XGC-Team/xgc2-storage/engine"
	"github.com/XGC-Team/xgc2-storage/modules/coredata/model"
)

// Upgrade14To15 deduplicates immutable core_snapshots.(payload, manifest) into
// content-addressed core_snapshot_blobs(scope, content_digest) and adds the
// runs_target_open partial index. It preserves every accepted commit, receipt,
// change, reference (including current_main_live), and agent association
// (including mutable environment-slot rows) while keeping PRAGMA foreign_keys
// enabled throughout the cut. This is an explicit offline operator cut and is
// never run by ordinary startup.
func Upgrade14To15(ctx context.Context, config engine.Config, backupDestination string) (engine.CoreDataUpgradeReceipt, error) {
	return engine.UpgradeCoreData14To15(ctx, config, backupDestination, migrateCoreData14To15)
}

func migrateCoreData14To15(ctx context.Context, tx *sql.Tx) error {
	var origSnapshots, origRefs, origAgentIdx int64
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM core_snapshots").Scan(&origSnapshots); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM core_references").Scan(&origRefs); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM core_configuration_agent_index").Scan(&origAgentIdx); err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx, `CREATE TABLE core_snapshot_blobs(scope TEXT NOT NULL,content_digest TEXT NOT NULL,payload BLOB NOT NULL,manifest BLOB NOT NULL,ref_count INTEGER NOT NULL CHECK(ref_count>0),PRIMARY KEY(scope,content_digest))`); err != nil {
		return err
	}

	// Stream all snapshots in bounded keyset pages, cryptographically verify
	// every commit's full ConfigurationContentDigest (including singletons!),
	// verify exact byte equality across duplicate (scope, content_digest)
	// groups, and populate core_snapshot_blobs with exact ref_counts.
	type snapKey struct {
		scope, domain, id string
	}
	const pageSize = 256
	var last snapKey
	hasLast := false
	var verified int64
	for {
		var rows *sql.Rows
		var err error
		if !hasLast {
			rows, err = tx.QueryContext(ctx, `SELECT scope,domain,id FROM core_snapshots ORDER BY scope,domain,id LIMIT ?`, pageSize)
		} else {
			rows, err = tx.QueryContext(ctx, `SELECT scope,domain,id FROM core_snapshots WHERE (scope,domain,id)>(?,?,?) ORDER BY scope,domain,id LIMIT ?`, last.scope, last.domain, last.id, pageSize)
		}
		if err != nil {
			return err
		}
		keys := make([]snapKey, 0, pageSize)
		for rows.Next() {
			var k snapKey
			if err := rows.Scan(&k.scope, &k.domain, &k.id); err != nil {
				rows.Close()
				return err
			}
			keys = append(keys, k)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if len(keys) == 0 {
			break
		}
		for _, k := range keys {
			if err := validateAndPopulateSnapshotBlob14To15(ctx, tx, k.scope, k.domain, k.id); err != nil {
				return err
			}
			verified++
		}
		last = keys[len(keys)-1]
		hasLast = true
	}
	if verified != origSnapshots {
		return failure("data_loss", "snapshot count changed during 14-to-15 digest verification")
	}

	// Create Schema 15 core_snapshots replacement and copy metadata rows.
	if _, err := tx.ExecContext(ctx, `CREATE TABLE core_snapshots_v15(scope TEXT NOT NULL,domain TEXT NOT NULL,id TEXT NOT NULL,resource_id TEXT NOT NULL,branch_id TEXT NOT NULL,version INTEGER NOT NULL CHECK(version>0),source_commit_id TEXT NOT NULL,content_digest TEXT NOT NULL,identity_json BLOB NOT NULL,catalog_summary_json BLOB NOT NULL,body BLOB NOT NULL,PRIMARY KEY(scope,domain,id),UNIQUE(scope,domain,resource_id,version),FOREIGN KEY(scope,domain,resource_id) REFERENCES core_resources(scope,domain,id),FOREIGN KEY(scope,domain,branch_id) REFERENCES core_branches(scope,domain,id),FOREIGN KEY(scope,content_digest) REFERENCES core_snapshot_blobs(scope,content_digest))`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO core_snapshots_v15(scope,domain,id,resource_id,branch_id,version,source_commit_id,content_digest,identity_json,catalog_summary_json,body) SELECT scope,domain,id,resource_id,branch_id,version,source_commit_id,content_digest,identity_json,catalog_summary_json,body FROM core_snapshots`); err != nil {
		return err
	}

	// Stage BOTH child tables into transaction-owned on-disk tables with no FKs
	// so DROP TABLE succeeds cleanly while PRAGMA foreign_keys = ON remains active.
	if _, err := tx.ExecContext(ctx, `CREATE TABLE core_references_v15_stage(scope TEXT NOT NULL,domain TEXT NOT NULL,commit_id TEXT NOT NULL,slot TEXT NOT NULL,target_domain TEXT NOT NULL,target_resource_id TEXT NOT NULL,target_commit_id TEXT NOT NULL,body BLOB NOT NULL,current_main_live INTEGER NOT NULL)`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO core_references_v15_stage(scope,domain,commit_id,slot,target_domain,target_resource_id,target_commit_id,body,current_main_live) SELECT scope,domain,commit_id,slot,target_domain,target_resource_id,target_commit_id,body,current_main_live FROM core_references`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `CREATE TABLE core_configuration_agent_index_v15_stage(scope TEXT NOT NULL,domain TEXT NOT NULL,commit_id TEXT NOT NULL,kind TEXT NOT NULL,agent_id TEXT NOT NULL,slot_id TEXT NOT NULL,related_robot_resource_id TEXT NOT NULL)`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO core_configuration_agent_index_v15_stage(scope,domain,commit_id,kind,agent_id,slot_id,related_robot_resource_id) SELECT scope,domain,commit_id,kind,agent_id,slot_id,related_robot_resource_id FROM core_configuration_agent_index`); err != nil {
		return err
	}

	var stagedSnaps, stagedRefs, stagedAgentIdx int64
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM core_snapshots_v15").Scan(&stagedSnaps); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM core_references_v15_stage").Scan(&stagedRefs); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM core_configuration_agent_index_v15_stage").Scan(&stagedAgentIdx); err != nil {
		return err
	}
	if stagedSnaps != origSnapshots || stagedRefs != origRefs || stagedAgentIdx != origAgentIdx {
		return failure("data_loss", "14-to-15 staging row counts disagreed with source tables")
	}

	// Drop children before parent, swap parent, and recreate children + all indexes.
	ddl := []string{
		`DROP TABLE core_references`,
		`DROP TABLE core_configuration_agent_index`,
		`DROP TABLE core_snapshots`,
		`ALTER TABLE core_snapshots_v15 RENAME TO core_snapshots`,
		`CREATE INDEX core_snapshots_content_digest ON core_snapshots(scope,content_digest)`,
		`CREATE TABLE core_references(scope TEXT NOT NULL,domain TEXT NOT NULL,commit_id TEXT NOT NULL,slot TEXT NOT NULL,target_domain TEXT NOT NULL,target_resource_id TEXT NOT NULL,target_commit_id TEXT NOT NULL,body BLOB NOT NULL,current_main_live INTEGER NOT NULL DEFAULT 0 CHECK(current_main_live IN (0,1)),PRIMARY KEY(scope,domain,commit_id,slot),FOREIGN KEY(scope,domain,commit_id) REFERENCES core_snapshots(scope,domain,id))`,
		`INSERT INTO core_references(scope,domain,commit_id,slot,target_domain,target_resource_id,target_commit_id,body,current_main_live) SELECT scope,domain,commit_id,slot,target_domain,target_resource_id,target_commit_id,body,current_main_live FROM core_references_v15_stage`,
		`CREATE INDEX core_reference_targets ON core_references(scope,target_domain,target_resource_id,target_commit_id)`,
		`CREATE INDEX core_reference_robot_workflow_inverse ON core_references(scope,target_domain,target_resource_id,commit_id,slot) WHERE domain='robot' AND current_main_live=1 AND target_commit_id='' AND slot>='workflow-binding:' AND slot<'workflow-binding;' AND json_extract(CAST(body AS TEXT),'$.mode')='tracking' AND json_extract(CAST(body AS TEXT),'$.target_branch')='main' AND json_extract(CAST(body AS TEXT),'$.target_component_id')=''`,
		`CREATE TABLE core_configuration_agent_index(scope TEXT NOT NULL,domain TEXT NOT NULL,commit_id TEXT NOT NULL,kind TEXT NOT NULL,agent_id TEXT NOT NULL,slot_id TEXT NOT NULL,related_robot_resource_id TEXT NOT NULL,PRIMARY KEY(scope,domain,commit_id,kind,agent_id,slot_id,related_robot_resource_id),FOREIGN KEY(scope,domain,commit_id) REFERENCES core_snapshots(scope,domain,id))`,
		`INSERT INTO core_configuration_agent_index(scope,domain,commit_id,kind,agent_id,slot_id,related_robot_resource_id) SELECT scope,domain,commit_id,kind,agent_id,slot_id,related_robot_resource_id FROM core_configuration_agent_index_v15_stage`,
		`CREATE INDEX core_configuration_agent_target ON core_configuration_agent_index(scope,agent_id,domain,commit_id,kind,slot_id,related_robot_resource_id)`,
		`DROP TABLE core_references_v15_stage`,
		`DROP TABLE core_configuration_agent_index_v15_stage`,
		`CREATE INDEX runs_target_open ON runs(scope,target_id,created_at,id) WHERE status IN ('queued','running','stopping')`,
	}
	for _, stmt := range ddl {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}

	// Verify final counts and ref_count integrity across every blob group.
	var finalSnaps, finalRefs, finalAgentIdx, totalRefCount, badRefGroups int64
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM core_snapshots").Scan(&finalSnaps); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM core_references").Scan(&finalRefs); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM core_configuration_agent_index").Scan(&finalAgentIdx); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, "SELECT coalesce(SUM(ref_count),0) FROM core_snapshot_blobs").Scan(&totalRefCount); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM core_snapshot_blobs b WHERE b.ref_count<>(SELECT COUNT(*) FROM core_snapshots s WHERE s.scope=b.scope AND s.content_digest=b.content_digest)").Scan(&badRefGroups); err != nil {
		return err
	}
	if finalSnaps != origSnapshots || finalRefs != origRefs || finalAgentIdx != origAgentIdx || totalRefCount != origSnapshots || badRefGroups != 0 {
		return failure("data_loss", "14-to-15 post-swap verification failed")
	}

	// Recompute exact per-scope usage deltas and preflight every quota invariant.
	type scopeDelta struct {
		scope      string
		blobRows   int64
		savedBytes int64
	}
	rows, err := tx.QueryContext(ctx, `SELECT scope,COUNT(*),coalesce(SUM((ref_count-1)*(length(payload)+length(manifest))),0) FROM core_snapshot_blobs GROUP BY scope ORDER BY scope`)
	if err != nil {
		return err
	}
	var deltas []scopeDelta
	for rows.Next() {
		var d scopeDelta
		if err := rows.Scan(&d.scope, &d.blobRows, &d.savedBytes); err != nil {
			rows.Close()
			return err
		}
		deltas = append(deltas, d)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, d := range deltas {
		var curRows, curBytes, retEligible int64
		err := tx.QueryRowContext(ctx, `SELECT rows,bytes,retention_eligible_count FROM core_data_usage WHERE scope=?`, d.scope).Scan(&curRows, &curBytes, &retEligible)
		if errors.Is(err, sql.ErrNoRows) {
			return failure("data_loss", "core_data_usage row is missing for populated scope")
		}
		if err != nil {
			return err
		}
		nextRows := curRows + d.blobRows
		nextBytes := curBytes - d.savedBytes
		if d.blobRows < 0 || d.savedBytes < 0 || nextBytes < 0 {
			return failure("data_loss", "snapshot deduplication byte accounting underflow")
		}
		if nextRows > MaxScopeRows {
			return failure("resource_exhausted", "snapshot blob deduplication exceeds scope row limit")
		}
		if retEligible < 0 || retEligible > nextRows {
			return failure("data_loss", "retention eligible count disagrees with scope rows")
		}
		res, err := tx.ExecContext(ctx, `UPDATE core_data_usage SET rows=?,bytes=? WHERE scope=? AND rows=? AND bytes=?`, nextRows, nextBytes, d.scope, curRows, curBytes)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return failure("data_loss", "core_data_usage changed concurrently during 14-to-15 cut")
		}
	}
	return nil
}

func validateAndPopulateSnapshotBlob14To15(ctx context.Context, tx *sql.Tx, scope, domain, id string) error {
	var payloadLen, manifestLen, identityLen, summaryLen, bodyLen int64
	if err := tx.QueryRowContext(ctx, `SELECT length(payload),length(manifest),length(identity_json),length(catalog_summary_json),length(body) FROM core_snapshots WHERE scope=? AND domain=? AND id=?`, scope, domain, id).
		Scan(&payloadLen, &manifestLen, &identityLen, &summaryLen, &bodyLen); err != nil {
		return err
	}
	baseBytes := payloadLen + manifestLen + identityLen + summaryLen + bodyLen
	if payloadLen < 0 || manifestLen < 0 || identityLen < 0 || summaryLen < 0 || bodyLen < 0 ||
		payloadLen > model.MaxConfigurationPayloadBytes || manifestLen > model.MaxConfigurationManifestBytes ||
		baseBytes > model.MaxConfigurationDecodedBytes {
		return failure("data_loss", "stored snapshot component exceeds configured materialization bound")
	}

	var row model.ConfigurationCommit
	var payload, manifest, identity, summary, body []byte
	var branchResource sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT s.id,s.resource_id,s.branch_id,s.version,s.source_commit_id,s.content_digest,s.payload,s.manifest,s.identity_json,s.catalog_summary_json,s.body,b.resource_id
 FROM core_snapshots s
 LEFT JOIN core_branches b ON b.scope=s.scope AND b.domain=s.domain AND b.id=s.branch_id
 WHERE s.scope=? AND s.domain=? AND s.id=?`, scope, domain, id).
		Scan(&row.ID, &row.ResourceID, &row.BranchID, &row.Version, &row.SourceCommitID, &row.ContentDigest, &payload, &manifest, &identity, &summary, &body, &branchResource); err != nil {
		return err
	}
	if !branchResource.Valid || branchResource.String != row.ResourceID {
		return failure("data_loss", "immutable snapshot branch belongs to another resource during 14-to-15 upgrade")
	}
	commit, err := configurationDecodeCommitRow(row, body)
	if err != nil {
		return err
	}
	if err := configurationProjection(commit, identity, summary); err != nil {
		return err
	}
	derivedIdentity, idErr := configurationIdentity(payload)
	if idErr != nil || !bytes.Equal(derivedIdentity, identity) {
		return failure("data_loss", "snapshot identity disagrees with frozen payload during 14-to-15 upgrade")
	}
	decodedManifest, err := model.DecodeConfigurationManifest(manifest)
	if err != nil || decodedManifest.RootDigest != commit.RootDigest {
		return failure("data_loss", "stored snapshot manifest disagrees with commit root digest during 14-to-15 upgrade")
	}
	refs, refBytes, err := readSnapshotReferences14To15(ctx, tx, scope, domain, id, baseBytes)
	if err != nil {
		return err
	}
	assocs, assocBytes, err := configurationAssociations(ctx, tx, scope, domain, id)
	if err != nil {
		return err
	}
	if baseBytes+refBytes+int64(assocBytes) > model.MaxConfigurationDecodedBytes {
		return failure("data_loss", "stored snapshot total decoded size exceeds bound during 14-to-15 upgrade")
	}
	if err := configurationAssociationIntegrity(commit, assocs); err != nil {
		return err
	}
	pin, err := model.ConfigurationContentDigest(payload, manifest, identity, summary, refs, assocs)
	if err != nil || pin != row.ContentDigest {
		return failure("data_loss", "immutable snapshot content digest mismatch during 14-to-15 upgrade")
	}

	var storedPayloadLen, storedManifestLen int64
	err = tx.QueryRowContext(ctx, `SELECT length(payload),length(manifest) FROM core_snapshot_blobs WHERE scope=? AND content_digest=?`, scope, row.ContentDigest).Scan(&storedPayloadLen, &storedManifestLen)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.ExecContext(ctx, `INSERT INTO core_snapshot_blobs(scope,content_digest,payload,manifest,ref_count) VALUES(?,?,?,?,1)`, scope, row.ContentDigest, payload, manifest)
		return err
	}
	if err != nil {
		return err
	}
	if storedPayloadLen != int64(len(payload)) || storedManifestLen != int64(len(manifest)) {
		return failure("data_loss", "duplicate snapshot content digest has differing payload or manifest lengths")
	}
	var storedPayload, storedManifest []byte
	if err := tx.QueryRowContext(ctx, `SELECT payload,manifest FROM core_snapshot_blobs WHERE scope=? AND content_digest=?`, scope, row.ContentDigest).Scan(&storedPayload, &storedManifest); err != nil {
		return err
	}
	if !bytes.Equal(storedPayload, payload) || !bytes.Equal(storedManifest, manifest) {
		return failure("data_loss", "duplicate snapshot content digest has differing payload or manifest bytes")
	}
	res, err := tx.ExecContext(ctx, `UPDATE core_snapshot_blobs SET ref_count=ref_count+1 WHERE scope=? AND content_digest=?`, scope, row.ContentDigest)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return failure("data_loss", "snapshot content blob disappeared during 14-to-15 population")
	}
	return nil
}

func readSnapshotReferences14To15(ctx context.Context, tx *sql.Tx, scope, domain, commitID string, baseBytes int64) ([]model.ConfigurationReference, int64, error) {
	rows, err := tx.QueryContext(ctx, `SELECT slot,target_domain,target_resource_id,target_commit_id,length(body),body FROM core_references WHERE scope=? AND domain=? AND commit_id=? ORDER BY slot LIMIT 4097`, scope, domain, commitID)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	refs := []model.ConfigurationReference{}
	var refBytes int64
	for rows.Next() {
		var slot, td, tr, tc string
		var bodyLen int64
		var body []byte
		if err := rows.Scan(&slot, &td, &tr, &tc, &bodyLen, &body); err != nil {
			return nil, 0, err
		}
		if len(refs) >= model.MaxConfigurationReferences {
			return nil, 0, failure("data_loss", "snapshot references exceed bound during 14-to-15 upgrade")
		}
		refBytes += bodyLen
		if bodyLen < 0 || baseBytes+refBytes > model.MaxConfigurationDecodedBytes {
			return nil, 0, failure("data_loss", "snapshot reference bytes exceed bound during 14-to-15 upgrade")
		}
		var ref model.ConfigurationReference
		if json.Unmarshal(body, &ref) != nil || ref.Slot != slot || ref.TargetDomain != td || ref.TargetResourceID != tr || ref.TargetCommitID != tc {
			return nil, 0, failure("data_loss", "reference metadata disagrees during 14-to-15 upgrade")
		}
		refs = append(refs, ref)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return refs, refBytes, nil
}
