package coredata

import (
	"bytes"
	"context"

	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/XGC-Team/xgc2-storage/modules/coredata/model"
)

func configurationMutationValid(m model.ConfigurationMutation) error {
	if !textKey(m.Key) || !sha256Hex(m.IntentDigest) || m.Actor == "" || len(m.Actor) > 255 || !utf8.ValidString(m.Actor) || len(m.Reason) > 4096 || !utf8.ValidString(m.Reason) {
		return failure("invalid_argument", "invalid bounded product mutation metadata")
	}
	return nil
}
func configurationName(name, key string) error {
	display, canonical, e := model.NormalizeConfigurationName(model.ConfigurationResourceName, name)
	if e != nil || display != name || canonical != key {
		return failure("invalid_argument", "resource name and folded key must be canonical")
	}
	return nil
}
func configurationPrepared(s model.PreparedConfigurationSnapshot, control any) (model.ValidatedConfigurationManifest, string, error) {
	var zero model.ValidatedConfigurationManifest
	if e := configurationPlanBound(s, control, 0); e != nil {
		return zero, "", e
	}
	if !textKey(s.Change.ID) || len(s.Change.Summary) > 4096 || !utf8.ValidString(s.Change.Summary) {
		return zero, "", failure("invalid_argument", "bounded complete change required")
	}
	if _, e := configurationIdentity(s.Payload); e != nil {
		return zero, "", e
	}
	v, e := model.DecodeConfigurationManifest(s.Manifest)
	if e != nil {
		return zero, "", failure("invalid_argument", e.Error())
	}
	if v.RootDigest != s.RootDigest {
		return zero, "", failure("invalid_argument", "business root disagrees with generic manifest")
	}
	pin, e := model.ConfigurationContentDigest(s.Payload, s.Manifest, s.Identity, s.CatalogSummary, s.References, s.Associations)
	if e != nil {
		return zero, "", failure("invalid_argument", e.Error())
	}
	return v, pin, nil
}

func configurationSnapshotWithinRawBounds(s model.PreparedConfigurationSnapshot) bool {
	return len(s.Payload) <= model.MaxConfigurationPayloadBytes && len(s.Manifest) <= model.MaxConfigurationManifestBytes && len(s.Identity) <= model.MaxConfigurationIdentityBytes && len(s.CatalogSummary) <= model.MaxConfigurationCatalogSummaryBytes && len(s.References) <= model.MaxConfigurationReferences && len(s.Associations) <= model.MaxConfigurationAssociations && len(s.Change.Nodes) <= model.MaxConfigurationNodeChanges
}

func configurationPlanBound(s model.PreparedConfigurationSnapshot, control any, extra int) error {
	if !configurationSnapshotWithinRawBounds(s) {
		return failure("resource_exhausted", "configuration plan bound exceeded")
	}
	identity, err := configurationIdentity(s.Payload)
	if err != nil {
		return err
	}
	if !bytes.Equal(identity, s.Identity) || model.ValidateConfigurationCatalogProjection(s.Identity, s.CatalogSummary) != nil {
		return failure("invalid_argument", "identity must match the frozen envelope and catalog summary must be an object")
	}
	if _, err := configurationSummarySelector(s.CatalogSummary); err != nil {
		return failure("invalid_argument", "invalid catalog selector projection")
	}
	canonical, err := model.CanonicalConfigurationAssociations(s.Associations)
	if s.Associations == nil || err != nil || !reflect.DeepEqual(canonical, s.Associations) {
		return failure("invalid_argument", "explicit sorted unique agent association projection required")
	}
	for _, ref := range s.References {
		if e := model.ValidateConfigurationReferenceMode(ref); e != nil {
			return failure("invalid_argument", e.Error())
		}
	}
	b, e := encode(control)
	if e != nil {
		return e
	}
	if len(b)+len(s.Payload)+len(s.Manifest)+len(s.Identity)+len(s.CatalogSummary)+extra > model.MaxConfigurationDecodedBytes {
		return failure("resource_exhausted", "complete decoded plan/audit/receipt exceeds12MiB")
	}
	return nil
}
func configurationFinishReceipt(ctx context.Context, tx *sql.Tx, scope string, out model.ConfigurationMutationResult, s model.PreparedConfigurationSnapshot, control any, mainBytes int) error {
	b, e := encode(out)
	if e != nil {
		return e
	}
	if e = configurationPlanBound(s, control, len(b)+mainBytes); e != nil {
		return e
	}
	return configurationSaveReceipt(ctx, tx, scope, out)
}
func configurationDiff(before, after model.ValidatedConfigurationManifest, c model.ConfigurationChange) error {
	nodes, summary, e := model.DiffConfigurationManifests(before, after)
	if e != nil {
		return failure("resource_exhausted", e.Error())
	}
	// Empty slice and nil both mean the complete empty diff.
	if len(nodes) != len(c.Nodes) || len(nodes) > 0 && !reflect.DeepEqual(nodes, c.Nodes) || summary != c.Summary {
		return failure("invalid_argument", "change must equal complete ordered before/after manifest diff")
	}
	return nil
}
func configurationFree(ctx context.Context, tx *sql.Tx, scope, domain string, r, b, c, change string) error {
	if !textKey(r) || !textKey(b) || !textKey(c) || !textKey(change) {
		return failure("invalid_argument", "bounded allocated identities required")
	}
	var exists bool
	e := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM core_resources WHERE scope=? AND domain=? AND id=?) OR EXISTS(SELECT 1 FROM core_branches WHERE scope=? AND domain=? AND id=?) OR EXISTS(SELECT 1 FROM core_snapshots WHERE scope=? AND domain=? AND id=?) OR EXISTS(SELECT 1 FROM core_changes WHERE scope=? AND id=?)`, scope, domain, r, scope, domain, b, scope, domain, c, scope, change).Scan(&exists)
	if e == nil && exists {
		return failure("conflict", "allocated identity already exists")
	}
	return e
}
func configurationNameFree(ctx context.Context, tx *sql.Tx, scope, domain, namespace, key, exclude string) error {
	var id string
	e := tx.QueryRowContext(ctx, "SELECT id FROM core_resources WHERE scope=? AND domain=? AND coalesce(namespace_id,'')=? AND name_key=? AND archived=0 AND id<>?", scope, domain, namespace, key, exclude).Scan(&id)
	if errors.Is(e, sql.ErrNoRows) {
		return nil
	}
	if e == nil {
		return failure("conflict", "live resource name already exists")
	}
	return e
}
func configurationGuard(b model.ConfigurationBranch, c model.ConfigurationCommit, g model.ConfigurationBranchGuard) error {
	if !textKey(g.ID) || !positiveRevision(g.ExpectedRevision) || !textKey(g.CommitID) || !sha256Hex(g.ContentDigest) {
		return failure("invalid_argument", "exact branch point/content guard required")
	}
	if b.ArchivedAt != "" || g.ID != b.ID || g.ExpectedRevision != b.Revision || g.CommitID != b.HeadCommitID || g.CommitID != c.ID || g.ContentDigest != c.ContentDigest {
		return failure("conflict", "branch point or immutable pin changed")
	}
	return nil
}
func configurationCreate(ctx context.Context, tx *sql.Tx, scope string, q model.ConfigurationResourceCreate, own ...func(*model.ConfigurationResourceCreate) error) (out model.ConfigurationMutationResult, err error) {
	if err = configurationMutationValid(q.Mutation); err != nil {
		return out, err
	}
	out, err = configurationReceipt(ctx, tx, scope, model.ConfigurationReceipt{Domain: q.Domain, Key: q.Mutation.Key, IntentDigest: q.Mutation.IntentDigest, Operations: []string{model.ResourceCreateOperation}})
	if err != nil || out.Found {
		return out, err
	}
	if len(own) != 0 {
		if err = own[0](&q); err != nil {
			return out, err
		}
	}
	d, err := configurationDomain(ctx, tx, q.Domain)
	if err != nil {
		return out, err
	}
	if q.Source != nil {
		if _, err = configurationSource(ctx, tx, scope, q.Domain.Key, *q.Source); err != nil {
			return out, err
		}
	}
	if err = configurationName(q.Name, q.NameKey); err != nil {
		return out, err
	}
	if q.System && !d.AllowSystemProvisioning || !q.System && q.SystemKey != "" {
		return out, failure("failed_precondition", "system provisioning is not declared or has invalid identity")
	}
	if q.SystemKey != "" {
		if _, _, e := model.NormalizeConfigurationName(model.ConfigurationResourceName, q.SystemKey); e != nil || strings.TrimSpace(q.SystemKey) != q.SystemKey {
			return out, failure("invalid_argument", "system key requires a bounded name")
		}
		var id string
		e := tx.QueryRowContext(ctx, "SELECT id FROM core_resources WHERE scope=? AND domain=? AND json_extract(CAST(body AS TEXT),'$.system')=1 AND json_extract(CAST(body AS TEXT),'$.system_key')<>'' AND json_extract(CAST(body AS TEXT),'$.system_key')=?", scope, q.Domain.Key, q.SystemKey).Scan(&id)
		if e == nil {
			return out, failure("conflict", "stable system key already owned")
		}
		if !errors.Is(e, sql.ErrNoRows) {
			return out, e
		}
	}
	if err = configurationNamespaceGuard(ctx, tx, scope, q.Domain.Key, q.Namespace); err != nil {
		return out, err
	}
	if err = configurationNameFree(ctx, tx, scope, q.Domain.Key, q.Namespace.ID, q.NameKey, ""); err != nil {
		return out, err
	}
	if err = configurationFree(ctx, tx, scope, q.Domain.Key, q.ResourceID, q.BranchID, q.CommitID, q.Snapshot.Change.ID); err != nil {
		return out, err
	}
	control := q
	control.Snapshot.Payload = nil
	control.Snapshot.Manifest = nil
	control.Snapshot.Identity = nil
	control.Snapshot.CatalogSummary = nil
	manifest, pin, err := configurationPrepared(q.Snapshot, control)
	if err != nil {
		return out, err
	}
	if err = configurationDiff(model.ValidatedConfigurationManifest{}, manifest, q.Snapshot.Change); err != nil {
		return out, err
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	selector, _ := configurationSummarySelector(q.Snapshot.CatalogSummary)
	r := model.ConfigurationResource{ID: q.ResourceID, NamespaceID: q.Namespace.ID, Name: q.Name, NameKey: q.NameKey, Revision: "1", MainCommitID: q.CommitID, NextVersion: "2", System: q.System, SystemKey: q.SystemKey, CatalogSelector: selector, CreatedAt: now, UpdatedAt: now}
	if q.Source != nil {
		r.OriginResourceID = q.Source.ResourceID
		r.OriginCommitID = q.Source.CommitID
	}
	b := model.ConfigurationBranch{ID: q.BranchID, ResourceID: r.ID, Name: "main", NameKey: "main", Revision: "1", HeadCommitID: q.CommitID, CreatedAt: now, UpdatedAt: now}
	catalogDigest, err := model.ConfigurationCatalogDigest(pin, q.Snapshot.Identity, q.Snapshot.CatalogSummary)
	if err != nil {
		return out, failure("invalid_argument", err.Error())
	}
	associationDigest, err := model.ConfigurationAssociationDigest(q.Snapshot.Associations)
	if err != nil {
		return out, failure("invalid_argument", err.Error())
	}
	c := model.ConfigurationCommit{ID: q.CommitID, ResourceID: r.ID, BranchID: b.ID, Version: "1", BranchRevision: "1", RootDigest: q.Snapshot.RootDigest, ContentDigest: pin, CatalogDigest: catalogDigest, AssociationDigest: associationDigest, AssociationCount: len(q.Snapshot.Associations), SchemaVersion: d.SchemaVersion, Actor: q.Mutation.Actor, Reason: q.Mutation.Reason, ChangeSummary: q.Snapshot.Change.Summary, CreatedAt: now}
	if q.Source != nil {
		c.SourceCommitID = q.Source.CommitID
		b.CreatedFromCommitID = c.ID
	}
	if err = configurationValidateReferences(ctx, tx, scope, q.Domain.Key, r, b, c, manifest, q.Snapshot.References); err != nil {
		return out, err
	}
	rb, _ := encode(r)
	bb, _ := encode(b)
	if err = reserve(ctx, tx, scope, 2, int64(len(rb)+len(bb))); err != nil {
		return out, err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO core_resources(scope,domain,id,namespace_id,name,name_key,revision,main_commit_id,archived,origin_resource_id,origin_commit_id,body) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", scope, q.Domain.Key, r.ID, configurationNullable(r.NamespaceID), r.Name, r.NameKey, r.Revision, r.MainCommitID, 0, r.OriginResourceID, r.OriginCommitID, []byte(rb)); err != nil {
		return out, err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO core_branches VALUES(?,?,?,?,?,?,?,?)", scope, q.Domain.Key, b.ID, r.ID, b.NameKey, b.HeadCommitID, b.Revision, []byte(bb)); err != nil {
		return out, err
	}
	if err = configurationInsertSnapshot(ctx, tx, scope, q.Domain.Key, c, q.Snapshot, q.Domain.Key == "robot"); err != nil {
		return out, err
	}
	if err = bumpCatalogCuts(ctx, tx, scope, q.Domain.Key, nil, &r); err != nil {
		return out, err
	}
	if err = configurationChange(ctx, tx, scope, q.Domain.Key, r.ID, c.ID, model.ResourceCreateOperation, q.Mutation, q.Snapshot.Change, "", ""); err != nil {
		return out, err
	}
	affected, err := configurationAffectedAgents(ctx, tx, scope, q.Domain.Key, r.ID)
	if err != nil {
		return out, err
	}
	plan, err := model.ConfigurationCreatePlanDigest(q)
	if err != nil {
		return out, err
	}
	out = model.ConfigurationMutationResult{AffectedAgentIDs: affected, AffectedWorkflowIDs: robotWorkflowEffects(q.Domain.Key, false, true, "", r.Name, nil, q.Snapshot.References), Found: true, Key: q.Mutation.Key, Domain: q.Domain.Key, Operation: model.ResourceCreateOperation, IntentDigest: q.Mutation.IntentDigest, PlanDigest: plan, Result: model.ConfigurationPublished{Disposition: "created", Head: model.ConfigurationHead{Resource: r, Branch: b, Commit: c}}}
	err = configurationFinishReceipt(ctx, tx, scope, out, q.Snapshot, control, 0)
	return out, err
}
func configurationCommit(ctx context.Context, tx *sql.Tx, scope string, q model.ConfigurationResourceCommit, own ...func(*model.ConfigurationResourceCommit) error) (out model.ConfigurationMutationResult, err error) {
	if err = configurationMutationValid(q.Mutation); err != nil {
		return out, err
	}
	out, err = configurationReceipt(ctx, tx, scope, model.ConfigurationReceipt{Domain: q.Domain, Key: q.Mutation.Key, IntentDigest: q.Mutation.IntentDigest, Operations: []string{model.ResourceCommitOperation}})
	if err != nil || out.Found {
		return out, err
	}
	if len(own) != 0 {
		if err = own[0](&q); err != nil {
			return out, err
		}
	}
	d, err := configurationDomain(ctx, tx, q.Domain)
	if err != nil {
		return out, err
	}
	if !textKey(q.ResourceID) {
		return out, failure("invalid_argument", "resource identity required")
	}
	if err = configurationName(q.Name, q.NameKey); err != nil {
		return out, err
	}
	r, err := configurationResource(ctx, tx, scope, q.Domain.Key, q.ResourceID, false)
	if err != nil {
		return out, err
	}
	oldResource := r
	b, err := configurationBranch(ctx, tx, scope, q.Domain.Key, q.Branch.ID)
	if err != nil {
		return out, err
	}
	if b.ResourceID != r.ID {
		return out, failure("invalid_argument", "branch is not owned by resource")
	}
	base, err := configurationCommitRow(ctx, tx, scope, q.Domain.Key, r.ID, b.HeadCommitID)
	if err != nil {
		return out, err
	}
	if err = configurationGuard(b, base.Head.Commit, q.Branch); err != nil {
		return out, err
	}
	if q.Source != nil {
		source, e := configurationSource(ctx, tx, scope, q.Domain.Key, *q.Source)
		if e != nil {
			return out, e
		}
		if source.Head.Resource.ID != r.ID || q.Source.Branch == nil || b.NameKey != "main" {
			return out, failure("invalid_argument", "promotion needs an owned named source branch")
		}
	}
	oldResourceBody, _ := encode(r)
	oldBranchBody, _ := encode(b)
	mainBytes := 0
	if d.MainVisibility || q.Main.ID != "" {
		main, err := configurationCurrentMain(ctx, tx, scope, q.Domain.Key, r, &base)
		if err != nil {
			return out, err
		}
		if !textKey(q.Main.ID) || !positiveRevision(q.Main.ExpectedRevision) || !textKey(q.Main.CommitID) || !sha256Hex(q.Main.ContentDigest) {
			return out, failure("invalid_argument", "current main visibility pin required")
		}
		if main.Branch != q.Main {
			return out, failure("conflict", "current main visibility pin changed")
		}
		mainBytes = len(main.Identity)
	}
	ns := r.NamespaceID
	if q.MoveTo != nil {
		if err = configurationNamespaceGuard(ctx, tx, scope, q.Domain.Key, *q.MoveTo); err != nil {
			return out, err
		}
		ns = q.MoveTo.ID
	}
	identity := ns != r.NamespaceID || q.NameKey != r.NameKey
	if r.System && identity && !(d.AllowSystemProvisioning && (ns == r.NamespaceID || q.AllowSystemMove) && (q.NameKey == r.NameKey || q.AllowSystemRename)) {
		return out, failure("failed_precondition", "protected resource identity cannot change")
	}
	if b.NameKey != "main" && identity {
		return out, failure("invalid_argument", "named branch cannot change resource identity")
	}
	if identity && (q.ExpectedResourceRevision == "" || q.ExpectedResourceRevision != r.Revision) {
		return out, failure("conflict", "resource identity revision changed")
	}
	if q.ExpectedResourceRevision != "" && !positiveRevision(q.ExpectedResourceRevision) {
		return out, failure("invalid_argument", "canonical resource revision required")
	}
	if q.ExpectedResourceRevision != "" && q.ExpectedResourceRevision != r.Revision {
		return out, failure("conflict", "resource revision changed")
	}
	// Check the same existing raw bounds before encoding caller bytes. This
	// also lets a canceled attempt leave an oversized invalid buffer unowned.
	if !configurationSnapshotWithinRawBounds(q.Snapshot) {
		return out, failure("resource_exhausted", "configuration plan bound exceeded")
	}
	plan, err := model.ConfigurationCommitPlanDigest(q)
	if err != nil {
		return out, err
	}
	control := q
	control.Snapshot.Payload = nil
	control.Snapshot.Manifest = nil
	control.Snapshot.Identity = nil
	control.Snapshot.CatalogSummary = nil
	if err = configurationPlanBound(q.Snapshot, control, mainBytes); err != nil {
		return out, err
	}
	manifest, pin, err := configurationPrepared(q.Snapshot, control)
	if err != nil {
		return out, err
	}
	// C1 is evaluated before noop/identity-only. A discarded rename is invalid.
	// Require BOTH RootDigest AND full ConfigurationContentDigest equality so
	// codec/projection/association/reference updates are never silently dropped.
	if base.Head.Commit.RootDigest == q.Snapshot.RootDigest && pin == base.Head.Commit.ContentDigest && !q.AppendUnchangedSnapshot {
		if q.NameKey != r.NameKey {
			return out, failure("invalid_argument", "canonical rename requires a changed typed snapshot")
		}
		disposition := "noop"
		if ns != r.NamespaceID {
			if !textKey(q.Snapshot.Change.ID) {
				return out, failure("invalid_argument", "move audit identity required")
			}
			if err = configurationNameFree(ctx, tx, scope, q.Domain.Key, ns, r.NameKey, r.ID); err != nil {
				return out, err
			}
			beforePath, e := configurationResourcePath(ctx, tx, scope, q.Domain.Key, r.NamespaceID, r.Name)
			if e != nil {
				return out, e
			}
			afterPath, e := configurationResourcePath(ctx, tx, scope, q.Domain.Key, ns, r.Name)
			if e != nil {
				return out, e
			}
			mainBytes += len(beforePath) + len(afterPath)
			r.NamespaceID = ns
			r.Revision, err = configurationBump(r.Revision)
			if err != nil {
				return out, err
			}
			r.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
			rb, _ := encode(r)
			if err = reserve(ctx, tx, scope, 0, int64(len(rb)-len(oldResourceBody))); err != nil {
				return out, err
			}
			if _, err = tx.ExecContext(ctx, "UPDATE core_resources SET namespace_id=?,revision=?,body=? WHERE scope=? AND domain=? AND id=?", configurationNullable(ns), r.Revision, []byte(rb), scope, q.Domain.Key, r.ID); err != nil {
				return out, err
			}
			if err = bumpCatalogCuts(ctx, tx, scope, q.Domain.Key, &oldResource, &r); err != nil {
				return out, err
			}
			if err = configurationChange(ctx, tx, scope, q.Domain.Key, r.ID, base.Head.Commit.ID, "move", q.Mutation, model.ConfigurationChange{ID: q.Snapshot.Change.ID, Summary: "resource location changed", Nodes: []model.ConfigurationNodeChange{}}, beforePath, afterPath); err != nil {
				return out, err
			}
			disposition = "identity-only"
		}
		out = model.ConfigurationMutationResult{Found: true, Key: q.Mutation.Key, Domain: q.Domain.Key, Operation: model.ResourceCommitOperation, IntentDigest: q.Mutation.IntentDigest, PlanDigest: plan, Result: model.ConfigurationPublished{Disposition: disposition, Head: model.ConfigurationHead{Resource: r, Branch: b, Commit: base.Head.Commit}}}
		err = configurationFinishReceipt(ctx, tx, scope, out, q.Snapshot, control, mainBytes)
		return out, err
	}
	before, err := model.DecodeConfigurationManifest(base.Manifest)
	if err != nil || before.RootDigest != base.Head.Commit.RootDigest {
		return out, failure("data_loss", "guarded base manifest disagrees")
	}
	if err = configurationDiff(before, manifest, q.Snapshot.Change); err != nil {
		return out, err
	}
	if !textKey(q.CommitID) || !textKey(q.Snapshot.Change.ID) {
		return out, failure("invalid_argument", "allocated commit and change identities required")
	}
	// Branch/resource IDs are existing; only the newly allocated immutable/audit
	// identities and live name must be free.
	var exists bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM core_snapshots WHERE scope=? AND domain=? AND id=?) OR EXISTS(SELECT 1 FROM core_changes WHERE scope=? AND id=?)`, scope, q.Domain.Key, q.CommitID, scope, q.Snapshot.Change.ID).Scan(&exists)
	if err != nil {
		return out, err
	}
	if exists {
		return out, failure("conflict", "allocated immutable or audit identity already exists")
	}
	if b.NameKey == "main" {
		if r.MainCommitID != b.HeadCommitID {
			return out, failure("data_loss", "main pointer disagrees")
		}
		if err = configurationNameFree(ctx, tx, scope, q.Domain.Key, ns, q.NameKey, r.ID); err != nil {
			return out, err
		}
	}
	if err = configurationIncoming(ctx, tx, scope, q.Domain.Key, r.ID, b, manifest); err != nil {
		return out, err
	}
	// Domains may carry a private, immutable digest of only the values that
	// influence Agent workflow selection. Equal digests suppress needless
	// post-commit synchronization for unrelated authoring changes. Generic
	// domains without this projection remain conservatively observable.
	affectsAgents := b.NameKey == "main" && configurationAgentSynchronizationChanged(base.CatalogSummary, q.Snapshot.CatalogSummary)
	var affectedBefore []string
	if affectsAgents {
		affectedBefore, err = configurationAffectedAgents(ctx, tx, scope, q.Domain.Key, r.ID)
		if err != nil {
			return out, err
		}
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	version := r.NextVersion
	r.NextVersion, err = configurationBump(r.NextVersion)
	if err != nil {
		return out, err
	}
	r.Revision, err = configurationBump(r.Revision)
	if err != nil {
		return out, err
	}
	b.Revision, err = configurationBump(b.Revision)
	if err != nil {
		return out, err
	}
	if b.NameKey == "main" {
		r.MainCommitID = q.CommitID
		r.CatalogSelector, _ = configurationSummarySelector(q.Snapshot.CatalogSummary)
		r.Name = q.Name
		r.NameKey = q.NameKey
		r.NamespaceID = ns
	}
	r.UpdatedAt = now
	b.HeadCommitID = q.CommitID
	b.UpdatedAt = now
	catalogDigest, err := model.ConfigurationCatalogDigest(pin, q.Snapshot.Identity, q.Snapshot.CatalogSummary)
	if err != nil {
		return out, failure("invalid_argument", err.Error())
	}
	associationDigest, err := model.ConfigurationAssociationDigest(q.Snapshot.Associations)
	if err != nil {
		return out, failure("invalid_argument", err.Error())
	}
	c := model.ConfigurationCommit{ID: q.CommitID, ResourceID: r.ID, BranchID: b.ID, Version: version, BranchRevision: b.Revision, ParentCommitID: base.Head.Commit.ID, RootDigest: q.Snapshot.RootDigest, ContentDigest: pin, CatalogDigest: catalogDigest, AssociationDigest: associationDigest, AssociationCount: len(q.Snapshot.Associations), SchemaVersion: d.SchemaVersion, Actor: q.Mutation.Actor, Reason: q.Mutation.Reason, ChangeSummary: q.Snapshot.Change.Summary, CreatedAt: now}
	if q.Source != nil {
		c.SourceCommitID = q.Source.CommitID
	}
	if err = configurationValidateReferences(ctx, tx, scope, q.Domain.Key, r, b, c, manifest, q.Snapshot.References); err != nil {
		return out, err
	}
	rb, _ := encode(r)
	bb, _ := encode(b)
	if err = reserve(ctx, tx, scope, 0, int64(len(rb)+len(bb)-len(oldResourceBody)-len(oldBranchBody))); err != nil {
		return out, err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE core_resources SET namespace_id=?,name=?,name_key=?,revision=?,main_commit_id=?,body=? WHERE scope=? AND domain=? AND id=?", configurationNullable(r.NamespaceID), r.Name, r.NameKey, r.Revision, r.MainCommitID, []byte(rb), scope, q.Domain.Key, r.ID); err != nil {
		return out, err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE core_branches SET head_commit_id=?,revision=?,body=? WHERE scope=? AND domain=? AND id=?", b.HeadCommitID, b.Revision, []byte(bb), scope, q.Domain.Key, b.ID); err != nil {
		return out, err
	}
	if b.NameKey == "main" {
		if err = configurationRobotReferenceLiveness(ctx, tx, scope, q.Domain.Key, base.Head.Commit.ID, base.References, false); err != nil {
			return out, err
		}
	}
	if err = configurationInsertSnapshot(ctx, tx, scope, q.Domain.Key, c, q.Snapshot, q.Domain.Key == "robot" && b.NameKey == "main"); err != nil {
		return out, err
	}
	if b.NameKey == "main" {
		if err = advanceEnvironmentAssociations(ctx, tx, scope, q.Domain.Key, base.Head.Commit.ID, c.ID); err != nil {
			return out, err
		}
	}
	if err = bumpCatalogCuts(ctx, tx, scope, q.Domain.Key, &oldResource, &r); err != nil {
		return out, err
	}
	if err = configurationChange(ctx, tx, scope, q.Domain.Key, r.ID, c.ID, model.ResourceCommitOperation, q.Mutation, q.Snapshot.Change, "", ""); err != nil {
		return out, err
	}
	var affected []string
	if affectsAgents {
		affectedAfter, e := configurationAffectedAgents(ctx, tx, scope, q.Domain.Key, r.ID)
		if e != nil {
			return out, e
		}
		affected, err = mergeAffectedAgents(affectedBefore, affectedAfter)
		if err != nil {
			return out, err
		}
	}
	var workflowEffects []string
	if b.NameKey == "main" {
		workflowEffects = robotWorkflowEffects(q.Domain.Key, true, true, oldResource.Name, r.Name, base.References, q.Snapshot.References)
	}
	out = model.ConfigurationMutationResult{AffectedAgentIDs: affected, AffectedWorkflowIDs: workflowEffects, Found: true, Key: q.Mutation.Key, Domain: q.Domain.Key, Operation: model.ResourceCommitOperation, IntentDigest: q.Mutation.IntentDigest, PlanDigest: plan, Result: model.ConfigurationPublished{Disposition: "committed", Head: model.ConfigurationHead{Resource: r, Branch: b, Commit: c}}}
	err = configurationFinishReceipt(ctx, tx, scope, out, q.Snapshot, control, mainBytes)
	return out, err
}
func configurationInsertSnapshot(ctx context.Context, tx *sql.Tx, scope, domain string, c model.ConfigurationCommit, s model.PreparedConfigurationSnapshot, currentMainLive bool) error {
	cb, e := encode(c)
	if e != nil {
		return e
	}
	metaSize := len(cb) + len(s.Identity) + len(s.CatalogSummary)
	bodies := make([]json.RawMessage, len(s.References))
	for i, ref := range s.References {
		b, e := encode(ref)
		if e != nil {
			return e
		}
		bodies[i] = b
		metaSize += len(b)
	}
	for _, fact := range s.Associations {
		metaSize += len(fact.Kind) + len(fact.AgentID) + len(fact.SlotID) + len(fact.RobotResourceID)
	}
	var blobPayloadLen, blobManifestLen int64
	err := tx.QueryRowContext(ctx, "SELECT length(payload),length(manifest) FROM core_snapshot_blobs WHERE scope=? AND content_digest=?", scope, c.ContentDigest).Scan(&blobPayloadLen, &blobManifestLen)
	blobExists := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	addRows := int64(1 + len(s.References) + len(s.Associations))
	addBytes := int64(metaSize)
	if blobExists {
		if blobPayloadLen != int64(len(s.Payload)) || blobManifestLen != int64(len(s.Manifest)) ||
			blobPayloadLen > model.MaxConfigurationPayloadBytes || blobManifestLen > model.MaxConfigurationManifestBytes {
			return failure("data_loss", "stored snapshot content blob disagrees with content digest")
		}
		var storedPayload, storedManifest []byte
		if err = tx.QueryRowContext(ctx, "SELECT payload,manifest FROM core_snapshot_blobs WHERE scope=? AND content_digest=?", scope, c.ContentDigest).Scan(&storedPayload, &storedManifest); err != nil {
			return err
		}
		if !bytes.Equal(storedPayload, s.Payload) || !bytes.Equal(storedManifest, s.Manifest) {
			return failure("data_loss", "stored snapshot content blob disagrees with content digest")
		}
	} else {
		var orphanHeader bool
		if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM core_snapshots WHERE scope=? AND content_digest=?)", scope, c.ContentDigest).Scan(&orphanHeader); err != nil {
			return err
		}
		if orphanHeader {
			return failure("data_loss", "existing snapshot header is missing its content blob")
		}
		addRows++
		addBytes += int64(len(s.Payload) + len(s.Manifest))
	}
	if e = reserve(ctx, tx, scope, addRows, addBytes); e != nil {
		return e
	}
	if blobExists {
		res, e := tx.ExecContext(ctx, "UPDATE core_snapshot_blobs SET ref_count=ref_count+1 WHERE scope=? AND content_digest=?", scope, c.ContentDigest)
		if e != nil {
			return e
		}
		n, e := res.RowsAffected()
		if e != nil {
			return e
		}
		if n != 1 {
			return failure("data_loss", "snapshot content blob disappeared during reference increment")
		}
	} else {
		if _, e = tx.ExecContext(ctx, "INSERT INTO core_snapshot_blobs(scope,content_digest,payload,manifest,ref_count) VALUES(?,?,?,?,1)", scope, c.ContentDigest, s.Payload, s.Manifest); e != nil {
			return e
		}
	}
	if _, e = tx.ExecContext(ctx, "INSERT INTO core_snapshots(scope,domain,id,resource_id,branch_id,version,source_commit_id,content_digest,identity_json,catalog_summary_json,body) VALUES(?,?,?,?,?,?,?,?,?,?,?)", scope, domain, c.ID, c.ResourceID, c.BranchID, c.Version, c.SourceCommitID, c.ContentDigest, s.Identity, s.CatalogSummary, []byte(cb)); e != nil {
		return e
	}
	stmt, e := tx.PrepareContext(ctx, "INSERT INTO core_references(scope,domain,commit_id,slot,target_domain,target_resource_id,target_commit_id,body,current_main_live) VALUES(?,?,?,?,?,?,?,?,?)")
	if e != nil {
		return e
	}
	defer stmt.Close()
	for i, ref := range s.References {
		if _, e = stmt.ExecContext(ctx, scope, domain, c.ID, ref.Slot, ref.TargetDomain, ref.TargetResourceID, ref.TargetCommitID, []byte(bodies[i]), currentMainLive); e != nil {
			return e
		}
	}
	for _, fact := range s.Associations {
		if _, e = tx.ExecContext(ctx, "INSERT INTO core_configuration_agent_index VALUES(?,?,?,?,?,?,?)", scope, domain, c.ID, fact.Kind, fact.AgentID, fact.SlotID, fact.RobotResourceID); e != nil {
			return e
		}
	}
	return nil
}
func configurationResourcePath(ctx context.Context, tx *sql.Tx, scope, domain, namespace, name string) (string, error) {
	parts := []string{name}
	seen := map[string]bool{}
	for namespace != "" {
		if seen[namespace] || len(seen) >= model.MaxConfigurationNamespaceDepth {
			return "", failure("data_loss", "namespace path cycle/depth bound exceeded")
		}
		seen[namespace] = true
		var parent, segment string
		e := tx.QueryRowContext(ctx, "SELECT coalesce(parent_id,''),name FROM core_namespaces WHERE scope=? AND domain=? AND id=? AND archived=0", scope, domain, namespace).Scan(&parent, &segment)
		if e != nil {
			return "", e
		}
		if model.ValidateConfigurationName(model.ConfigurationNamespaceName, segment) != nil {
			return "", failure("data_loss", "invalid namespace path segment")
		}
		parts = append(parts, segment)
		namespace = parent
	}
	for i, j := 0, len(parts)-1; i < j; i, j = i+1, j-1 {
		parts[i], parts[j] = parts[j], parts[i]
	}
	return "/" + strings.Join(parts, "/"), nil
}
func configurationChange(ctx context.Context, tx *sql.Tx, scope, domain, resource, commit, op string, m model.ConfigurationMutation, c model.ConfigurationChange, beforePath, afterPath string) error {
	body, e := encode(model.ConfigurationChangeRecord{CreatedAt: time.Now().UTC().Format(time.RFC3339Nano), Operation: op, ResourceID: resource, CommitID: commit, Mutation: m, Change: c, BeforePath: beforePath, AfterPath: afterPath})
	if e != nil {
		return e
	}
	if len(body) > model.MaxConfigurationDecodedBytes {
		return failure("resource_exhausted", "change aggregate exceeds budget")
	}
	if e = reserve(ctx, tx, scope, 1, int64(len(body))); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, "INSERT INTO core_changes VALUES(?,?,?,?,?)", scope, c.ID, domain, resource, []byte(body)); e != nil {
		return e
	}
	return bumpConfigurationGeneration(ctx, tx, scope)
}
