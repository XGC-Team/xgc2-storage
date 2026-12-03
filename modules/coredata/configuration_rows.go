package coredata

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"strconv"

	"github.com/XGC-Team/xgc2-storage/modules/coredata/model"
)

func configurationResource(ctx context.Context, tx *sql.Tx, scope, domain, id string, includeArchived bool) (out model.ConfigurationResource, err error) {
	var body []byte
	var row model.ConfigurationResource
	var archived bool
	err = tx.QueryRowContext(ctx, "SELECT id,coalesce(namespace_id,''),name,name_key,revision,main_commit_id,archived,origin_resource_id,origin_commit_id,body FROM core_resources WHERE scope=? AND domain=? AND id=?", scope, domain, id).Scan(&row.ID, &row.NamespaceID, &row.Name, &row.NameKey, &row.Revision, &row.MainCommitID, &archived, &row.OriginResourceID, &row.OriginCommitID, &body)
	if errors.Is(err, sql.ErrNoRows) {
		return out, failure("not_found", "resource not found")
	}
	if err != nil {
		return out, err
	}
	out, err = configurationDecodeResourceRow(row, archived, body)
	if err != nil {
		return out, err
	}
	if archived && !includeArchived {
		return out, failure("not_found", "live resource not found")
	}
	return out, nil
}
func configurationBranch(ctx context.Context, tx *sql.Tx, scope, domain, id string) (out model.ConfigurationBranch, err error) {
	var row model.ConfigurationBranch
	var body []byte
	err = tx.QueryRowContext(ctx, "SELECT id,resource_id,name_key,head_commit_id,revision,body FROM core_branches WHERE scope=? AND domain=? AND id=?", scope, domain, id).Scan(&row.ID, &row.ResourceID, &row.NameKey, &row.HeadCommitID, &row.Revision, &body)
	if errors.Is(err, sql.ErrNoRows) {
		return out, failure("not_found", "branch not found")
	}
	if err != nil {
		return out, err
	}
	return configurationDecodeBranchRow(row, body)
}
func configurationBranchNamed(ctx context.Context, tx *sql.Tx, scope, domain, resource, name string, includeArchived ...bool) (model.ConfigurationBranch, error) {
	var id string
	query := "SELECT id FROM core_branches WHERE scope=? AND domain=? AND resource_id=? AND name_key=?"
	if len(includeArchived) == 0 || !includeArchived[0] {
		query += " AND coalesce(json_extract(CAST(body AS TEXT),'$.archived_at'),'')=''"
	}
	query += " ORDER BY coalesce(json_extract(CAST(body AS TEXT),'$.archived_at'),'') ASC,json_extract(CAST(body AS TEXT),'$.updated_at') DESC,id LIMIT 1"
	err := tx.QueryRowContext(ctx, query, scope, domain, resource, name).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return model.ConfigurationBranch{}, failure("not_found", "branch not found")
	}
	if err != nil {
		return model.ConfigurationBranch{}, err
	}
	return configurationBranch(ctx, tx, scope, domain, id)
}
func configurationCommitRow(ctx context.Context, tx *sql.Tx, scope, domain, resource, id string) (out model.ConfigurationResourceSnapshot, err error) {
	var row model.ConfigurationCommit
	var body []byte
	var branchResource sql.NullString
	var blobPresent bool
	// A snapshot's resource FK and branch FK are independent. Bind the owning
	// branch to that same aggregate in this indexed point read. Forked branches
	// may share a head; its original branch need not be the selected live branch.
	err = tx.QueryRowContext(ctx, `SELECT s.id,s.resource_id,s.branch_id,s.version,s.source_commit_id,s.content_digest,sb.payload,sb.manifest,sb.content_digest IS NOT NULL,s.identity_json,s.catalog_summary_json,s.body,b.resource_id
 FROM core_snapshots s
 LEFT JOIN core_branches b ON b.scope=s.scope AND b.domain=s.domain AND b.id=s.branch_id
 LEFT JOIN core_snapshot_blobs sb ON sb.scope=s.scope AND sb.content_digest=s.content_digest
 WHERE s.scope=? AND s.domain=? AND s.id=? AND s.resource_id=?`, scope, domain, id, resource).Scan(&row.ID, &row.ResourceID, &row.BranchID, &row.Version, &row.SourceCommitID, &row.ContentDigest, &out.Payload, &out.Manifest, &blobPresent, &out.Identity, &out.CatalogSummary, &body, &branchResource)
	if errors.Is(err, sql.ErrNoRows) {
		return out, failure("not_found", "owned immutable commit not found")
	}
	if err != nil {
		return out, err
	}
	if !blobPresent {
		return out, failure("data_loss", "snapshot content blob is missing")
	}
	if !branchResource.Valid || branchResource.String != row.ResourceID {
		return out, failure("data_loss", "immutable snapshot branch belongs to another resource")
	}
	if len(out.Payload)+len(out.Manifest)+len(out.Identity)+len(out.CatalogSummary)+len(body) > model.MaxConfigurationDecodedBytes {
		return out, failure("resource_exhausted", "immutable snapshot materialization bound exceeded")
	}
	out.Head.Commit, err = configurationDecodeCommitRow(row, body)
	if err != nil {
		return out, err
	}
	if err = configurationProjection(out.Head.Commit, out.Identity, out.CatalogSummary); err != nil {
		return out, err
	}
	identity, identityErr := configurationIdentity(out.Payload)
	if identityErr != nil || !bytes.Equal(identity, out.Identity) {
		return out, failure("data_loss", "snapshot identity disagrees with its frozen envelope")
	}
	rows, err := tx.QueryContext(ctx, "SELECT slot,target_domain,target_resource_id,target_commit_id,body FROM core_references WHERE scope=? AND domain=? AND commit_id=? ORDER BY slot LIMIT 4097", scope, domain, id)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	out.References = []model.ConfigurationReference{}
	size := len(out.Payload) + len(out.Manifest) + len(out.Identity) + len(out.CatalogSummary) + len(body)
	for rows.Next() {
		var ref model.ConfigurationReference
		var slot, td, tr, tc string
		var b []byte
		if err = rows.Scan(&slot, &td, &tr, &tc, &b); err != nil {
			return out, err
		}
		size += len(b)
		if size > model.MaxConfigurationDecodedBytes || len(out.References) >= model.MaxConfigurationReferences {
			return out, failure("resource_exhausted", "immutable snapshot materialization bound exceeded")
		}
		if json.Unmarshal(b, &ref) != nil || ref.Slot != slot || ref.TargetDomain != td || ref.TargetResourceID != tr || ref.TargetCommitID != tc {
			return out, failure("data_loss", "reference metadata disagrees")
		}
		out.References = append(out.References, ref)
	}
	if err = rows.Err(); err != nil {
		return out, err
	}
	if err = rows.Close(); err != nil {
		return out, err
	}
	associations, associationBytes, e := configurationAssociations(ctx, tx, scope, domain, id)
	if e != nil {
		return out, e
	}
	out.Associations = associations
	if size+associationBytes > model.MaxConfigurationDecodedBytes {
		return out, failure("resource_exhausted", "immutable snapshot materialization bound exceeded")
	}
	if e = configurationAssociationIntegrity(out.Head.Commit, out.Associations); e != nil {
		return out, e
	}
	pin, e := model.ConfigurationContentDigest(out.Payload, out.Manifest, out.Identity, out.CatalogSummary, out.References, out.Associations)
	if e != nil || pin != row.ContentDigest {
		return out, failure("data_loss", "immutable content digest mismatch")
	}
	return out, nil
}
func configurationProjection(commit model.ConfigurationCommit, identity, summary []byte) error {
	pin, err := model.ConfigurationCatalogDigest(commit.ContentDigest, identity, summary)
	if err != nil || pin != commit.CatalogDigest {
		return failure("data_loss", "immutable catalog projection digest mismatch")
	}
	return nil
}
func configurationIdentity(payload []byte) ([]byte, error) {
	if len(payload) > model.MaxConfigurationPayloadBytes {
		return nil, failure("resource_exhausted", "frozen payload exceeds bound")
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	start, e := decoder.Token()
	if e != nil || start != json.Delim('{') {
		return nil, failure("invalid_argument", "generic identity/body envelope required")
	}
	envelope := map[string]json.RawMessage{}
	for decoder.More() {
		token, e := decoder.Token()
		key, ok := token.(string)
		if e != nil || !ok || (key != "identity" && key != "body") || envelope[key] != nil {
			return nil, failure("invalid_argument", "exactly one identity and body required")
		}
		var raw json.RawMessage
		if decoder.Decode(&raw) != nil || !object(raw) {
			return nil, failure("invalid_argument", "generic envelope members must be objects")
		}
		envelope[key] = raw
	}
	end, e := decoder.Token()
	var tail any
	if e != nil || end != json.Delim('}') || len(envelope) != 2 || decoder.Decode(&tail) != io.EOF {
		return nil, failure("invalid_argument", "one complete generic identity/body envelope required")
	}
	if len(envelope["identity"]) > model.MaxConfigurationIdentityBytes {
		return nil, failure("resource_exhausted", "generic identity projection exceeds16KiB")
	}
	return envelope["identity"], nil
}
func configurationCurrentMain(ctx context.Context, tx *sql.Tx, scope, domain string, r model.ConfigurationResource, selected *model.ConfigurationResourceSnapshot) (out model.ConfigurationVisibilityPin, err error) {
	b, err := configurationBranchNamed(ctx, tx, scope, domain, r.ID, "main")
	if err != nil {
		return out, err
	}
	if b.ArchivedAt != "" || b.HeadCommitID != r.MainCommitID {
		return out, failure("data_loss", "current main relation disagrees")
	}
	var commit model.ConfigurationCommit
	var identity []byte
	if selected != nil && selected.Head.Commit.ID == r.MainCommitID {
		commit = selected.Head.Commit
		identity = selected.Identity
		if err = configurationProjection(commit, identity, selected.CatalogSummary); err != nil {
			return out, err
		}
	} else {
		var body, summary []byte
		var row model.ConfigurationCommit
		var branchResource sql.NullString
		// Identity and summary are bound to the same immutable snapshot, so a
		// historical or named-branch read does not open current main's body.
		err = tx.QueryRowContext(ctx, `SELECT s.id,s.resource_id,s.branch_id,s.version,s.source_commit_id,s.content_digest,CASE WHEN length(s.body)<=262144 THEN s.body ELSE X'' END,CASE WHEN length(s.identity_json)<=16384 THEN s.identity_json ELSE X'' END,CASE WHEN length(s.catalog_summary_json)<=16384 THEN s.catalog_summary_json ELSE X'' END,b.resource_id
 FROM core_snapshots s LEFT JOIN core_branches b ON b.scope=s.scope AND b.domain=s.domain AND b.id=s.branch_id
 WHERE s.scope=? AND s.domain=? AND s.resource_id=? AND s.id=?`, scope, domain, r.ID, r.MainCommitID).Scan(&row.ID, &row.ResourceID, &row.BranchID, &row.Version, &row.SourceCommitID, &row.ContentDigest, &body, &identity, &summary, &branchResource)
		if errors.Is(err, sql.ErrNoRows) {
			return out, failure("data_loss", "current main commit is missing")
		}
		if err != nil {
			return out, err
		}
		if len(body)+len(identity)+len(summary) > model.MaxConfigurationDecodedBytes {
			return out, failure("resource_exhausted", "current-main visibility projection exceeds bound")
		}
		commit, err = configurationDecodeCommitRow(row, body)
		if err != nil || !branchResource.Valid || branchResource.String != r.ID {
			return out, failure("data_loss", "current main metadata disagrees")
		}
		if err = configurationProjection(commit, identity, summary); err != nil {
			return out, err
		}
	}
	if commit.ID != r.MainCommitID || commit.ResourceID != r.ID || commit.BranchID != b.ID || commit.SchemaVersion < 1 || !sha256Hex(commit.ContentDigest) {
		return out, failure("data_loss", "current main metadata disagrees")
	}
	out = model.ConfigurationVisibilityPin{Branch: model.ConfigurationBranchGuard{ID: b.ID, ExpectedRevision: b.Revision, CommitID: commit.ID, ContentDigest: commit.ContentDigest}, SchemaVersion: commit.SchemaVersion, Identity: identity}
	return out, nil
}
func configurationRead(ctx context.Context, tx *sql.Tx, scope string, q model.ConfigurationResourceRead) (out model.ConfigurationResourceSnapshot, err error) {
	if _, err = configurationDomain(ctx, tx, q.Domain); err != nil {
		return out, err
	}
	var r model.ConfigurationResource
	var b model.ConfigurationBranch
	var commitID string
	// A commit identity is an indexed immutable point. Its owner is derived by
	// the storage transaction, never supplied as a guessed Core sidecar.
	if q.ResourceID == "" && q.CommitID != "" && q.Branch == "" && q.NamespaceID == "" && q.NameKey == "" {
		if !textKey(q.CommitID) {
			return out, failure("invalid_argument", "exact commit identity required")
		}
		err = tx.QueryRowContext(ctx, "SELECT resource_id FROM core_snapshots WHERE scope=? AND domain=? AND id=?", scope, q.Domain.Key, q.CommitID).Scan(&q.ResourceID)
		if errors.Is(err, sql.ErrNoRows) {
			return out, failure("not_found", "immutable commit not found")
		}
		if err != nil {
			return out, err
		}
	}
	if q.ResourceID != "" {
		if !textKey(q.ResourceID) || q.NamespaceID != "" || q.NameKey != "" || (q.Branch == "") == (q.CommitID == "") {
			return out, failure("invalid_argument", "exact resource+branch or resource+commit selector required")
		}
		r, err = configurationResource(ctx, tx, scope, q.Domain.Key, q.ResourceID, q.IncludeArchived)
		if err != nil {
			return out, err
		}
		if q.CommitID != "" {
			if !textKey(q.CommitID) {
				return out, failure("invalid_argument", "invalid commit selector")
			}
			commitID = q.CommitID
		} else {
			_, key, e := model.NormalizeConfigurationName(model.ConfigurationBranchName, q.Branch)
			if e != nil || key != q.Branch {
				return out, failure("invalid_argument", "canonical bounded branch selector required")
			}
			b, err = configurationBranchNamed(ctx, tx, scope, q.Domain.Key, r.ID, q.Branch, q.IncludeArchived)
			if err != nil {
				return out, err
			}
			if b.ArchivedAt != "" && !q.IncludeArchived {
				return out, failure("not_found", "live branch not found")
			}
			commitID = b.HeadCommitID
		}
	} else {
		if q.Branch != "" || q.CommitID != "" || model.ValidateConfigurationName(model.ConfigurationResourceName, q.NameKey) != nil || q.NamespaceID != "" && !textKey(q.NamespaceID) {
			return out, failure("invalid_argument", "exact namespace+name selector required")
		}
		var id string
		err = tx.QueryRowContext(ctx, "SELECT id FROM core_resources WHERE scope=? AND domain=? AND coalesce(namespace_id,'')=? AND name_key=? AND archived=0", scope, q.Domain.Key, q.NamespaceID, q.NameKey).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return out, failure("not_found", "named resource not found")
		}
		if err != nil {
			return out, err
		}
		r, err = configurationResource(ctx, tx, scope, q.Domain.Key, id, false)
		if err != nil {
			return out, err
		}
		b, err = configurationBranchNamed(ctx, tx, scope, q.Domain.Key, id, "main")
		if err != nil {
			return out, err
		}
		commitID = b.HeadCommitID
	}
	out, err = configurationCommitRow(ctx, tx, scope, q.Domain.Key, r.ID, commitID)
	if err != nil {
		return out, err
	}
	if b.ID == "" {
		b, err = configurationBranch(ctx, tx, scope, q.Domain.Key, out.Head.Commit.BranchID)
		if err != nil {
			return out, err
		}
	}
	if b.ResourceID != r.ID {
		return out, failure("data_loss", "selected branch ownership disagrees")
	}
	out.Head.Resource = r
	out.Head.Branch = b
	out.CurrentMain, err = configurationCurrentMain(ctx, tx, scope, q.Domain.Key, r, &out)
	if err != nil {
		return out, err
	}
	return out, configurationSnapshotBounds(out)
}
func configurationNamespaceGuard(ctx context.Context, tx *sql.Tx, scope, domain string, g model.ConfigurationNamespaceGuard) error {
	if g.ID == "" {
		if g.ExpectedRevision != "0" {
			return failure("invalid_argument", "structural root guard must be empty/0")
		}
		return nil
	}
	if !textKey(g.ID) || !positiveRevision(g.ExpectedRevision) {
		return failure("invalid_argument", "invalid namespace point guard")
	}
	var revision string
	err := tx.QueryRowContext(ctx, "SELECT revision FROM core_namespaces WHERE scope=? AND domain=? AND id=? AND archived=0", scope, domain, g.ID).Scan(&revision)
	if errors.Is(err, sql.ErrNoRows) || err == nil && revision != g.ExpectedRevision {
		return failure("conflict", "namespace point changed")
	}
	return err
}
func configurationReceipt(ctx context.Context, tx *sql.Tx, scope string, q model.ConfigurationReceipt) (out model.ConfigurationMutationResult, err error) {
	if !textKey(q.Domain.Key) || !textKey(q.Domain.SchemaIdentity) || q.Domain.SchemaVersion < 1 || !sha256Hex(q.Domain.RegistryDigest) || !textKey(q.Key) || !sha256Hex(q.IntentDigest) || len(q.Operations) < 1 || len(q.Operations) > 2 {
		return out, failure("invalid_argument", "product receipt identity/allowed operation required")
	}
	for i, op := range q.Operations {
		if op != model.ResourceCreateOperation && op != model.ResourceCommitOperation && op != model.ConfigurationBranchCreateOperation && op != model.ConfigurationBranchArchiveOperation && op != model.ConfigurationResourceStateOperation && op != model.ConfigurationResourceMetadataOperation || i > 0 && op == q.Operations[0] {
			return out, failure("invalid_argument", "invalid product receipt operation")
		}
	}
	// Current accepted deployment catalog is an admission fence, including
	// historical receipt lookup. A matching new catalog may recover old facts;
	// a stale catalog never bypasses admission through a durable receipt.
	if _, err = configurationDomain(ctx, tx, q.Domain); err != nil {
		return out, err
	}
	var intent, op string
	var body []byte
	err = tx.QueryRowContext(ctx, `SELECT intent_digest,operation,body FROM core_configuration_receipts WHERE scope=? AND domain=? AND mutation_key=? UNION ALL SELECT intent_digest,operation,body FROM core_catalog_receipts WHERE scope=? AND domain=? AND mutation_key=?`, scope, q.Domain.Key, q.Key, scope, q.Domain.Key, q.Key).Scan(&intent, &op, &body)
	if errors.Is(err, sql.ErrNoRows) {
		return model.ConfigurationMutationResult{Key: q.Key, Domain: q.Domain.Key, IntentDigest: q.IntentDigest}, nil
	}
	if err != nil {
		return out, err
	}
	allowed := false
	for _, candidate := range q.Operations {
		allowed = allowed || candidate == op
	}
	if intent != q.IntentDigest || !allowed {
		return out, failure("conflict", "product mutation identity reused")
	}
	if len(body) > model.MaxConfigurationReceiptResultBytes || json.Unmarshal(body, &out) != nil || out.Key != q.Key || out.Domain != q.Domain.Key || out.Operation != op || out.IntentDigest != intent || !out.Found || !validAffectedAgentIDs(out.AffectedAgentIDs) || !validAffectedWorkflows(out.AffectedWorkflowIDs) {
		return out, failure("data_loss", "invalid durable product receipt")
	}
	out.Replayed = true
	return out, nil
}
func configurationSaveReceipt(ctx context.Context, tx *sql.Tx, scope string, out model.ConfigurationMutationResult) error {
	body, err := encode(out)
	if err != nil {
		return err
	}
	if len(body) > model.MaxConfigurationReceiptResultBytes {
		return failure("resource_exhausted", "compact product receipt bound exceeded")
	}
	if err = reserve(ctx, tx, scope, 1, int64(len(body))); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO core_configuration_receipts VALUES(?,?,?,?,?,?,?)", scope, out.Domain, out.Key, out.IntentDigest, out.Operation, out.PlanDigest, body)
	return err
}
func configurationBump(s string) (string, error) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 1 || n == int64(^uint64(0)>>1) {
		return "", failure("resource_exhausted", "canonical revision/version overflow")
	}
	return strconv.FormatInt(n+1, 10), nil
}
func configurationNullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}
