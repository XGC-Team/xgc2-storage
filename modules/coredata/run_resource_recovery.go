package coredata

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"slices"

	"github.com/XGC-Team/xgc2-storage/engine"
	"github.com/XGC-Team/xgc2-storage/modules/coredata/model"
)

// Run recovery is a separate typed control field on the Run, never an
// interpretation of the public node outcome. An empty field means unknown.
const maxRunRecoveryBytes = 2 * model.MaxRunNodesBytes

type recoveryJSONSchema map[string]*recoveryJSONField

type recoveryJSONField struct {
	object *recoveryJSONSchema
	array  *recoveryJSONSchema
}

var (
	legacyLocalScopeSchema = recoveryJSONSchema{
		"previousKernelBootId":    nil,
		"replacementKernelBootId": nil,
	}
	remoteRunLinkSchema = recoveryJSONSchema{
		"ownerRunId":         nil,
		"rootRunId":          nil,
		"targetId":           nil,
		"runId":              nil,
		"callNodeId":         nil,
		"bootId":             nil,
		"phase":              nil,
		"settledDisposition": nil,
		"settledAt":          nil,
		"releasedAt":         nil,
	}
	remoteProviderSelectionSchema = recoveryJSONSchema{
		"link":               {object: &remoteRunLinkSchema},
		"sessionId":          nil,
		"nodeId":             nil,
		"resourceId":         nil,
		"incarnation":        nil,
		"workflowResourceId": nil,
		"workflowCommitId":   nil,
		"workflowDigest":     nil,
	}
	resourceJoinSchema = recoveryJSONSchema{
		"runId":           nil,
		"nodeId":          nil,
		"resourceId":      nil,
		"kind":            nil,
		"agentBootId":     nil,
		"incarnation":     nil,
		"hostBootId":      nil,
		"pid":             nil,
		"pgid":            nil,
		"startTicks":      nil,
		"ownerPid":        nil,
		"ownerStartTicks": nil,
	}
	resourceAdmissionSchema = recoveryJSONSchema{
		"id":                  nil,
		"nodeId":              nil,
		"kind":                nil,
		"join":                {object: &resourceJoinSchema},
		"localPhysicalJoined": nil,
		"localJoined":         nil,
	}
	runResourceRecoverySchema = recoveryJSONSchema{
		"agentBootId":          nil,
		"kernelBootId":         nil,
		"kernelReplacedBy":     nil,
		"resources":            {array: &resourceAdmissionSchema},
		"joined":               nil,
		"localDriver":          nil,
		"legacyLocalScope":     {object: &legacyLocalScopeSchema},
		"trackRemoteProviders": nil,
		"remoteProviders":      {array: &remoteProviderSelectionSchema},
	}
)

// validateCanonicalRecoveryJSON enforces exact case-sensitive field spelling,
// rejects duplicate keys at every nesting level, and rejects trailing tokens so
// Go struct decoding can never diverge from SQLite's case-sensitive JSON paths.
func validateCanonicalRecoveryJSON(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := validateRecoveryJSONObject(dec, runResourceRecoverySchema, false); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return failure("data_loss", "invalid trailing token in Run resource recovery fact")
	}
	return nil
}

func validateRecoveryJSONObject(dec *json.Decoder, schema recoveryJSONSchema, allowNull bool) error {
	tok, err := dec.Token()
	if err != nil {
		return failure("data_loss", "invalid Run resource recovery fact")
	}
	if tok == nil && allowNull {
		return nil
	}
	if tok != json.Delim('{') {
		return failure("data_loss", "invalid Run resource recovery fact")
	}
	seen := make(map[string]struct{}, len(schema))
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return failure("data_loss", "invalid Run resource recovery fact")
		}
		key, ok := keyTok.(string)
		if !ok {
			return failure("data_loss", "invalid Run resource recovery fact")
		}
		if _, dup := seen[key]; dup {
			return failure("data_loss", "duplicate key in Run resource recovery fact")
		}
		seen[key] = struct{}{}
		spec, allowed := schema[key]
		if !allowed {
			return failure("data_loss", "noncanonical or unknown key in Run resource recovery fact")
		}
		switch {
		case spec == nil:
			valTok, err := dec.Token()
			if err != nil {
				return failure("data_loss", "invalid Run resource recovery fact")
			}
			if _, isDelim := valTok.(json.Delim); isDelim {
				return failure("data_loss", "unexpected structured value in Run resource recovery fact")
			}
		case spec.object != nil:
			if err := validateRecoveryJSONObject(dec, *spec.object, true); err != nil {
				return err
			}
		case spec.array != nil:
			arrTok, err := dec.Token()
			if err != nil {
				return failure("data_loss", "invalid Run resource recovery fact")
			}
			if arrTok == nil {
				continue
			}
			if arrTok != json.Delim('[') {
				return failure("data_loss", "invalid array in Run resource recovery fact")
			}
			for dec.More() {
				if err := validateRecoveryJSONObject(dec, *spec.array, false); err != nil {
					return err
				}
			}
			endTok, err := dec.Token()
			if err != nil || endTok != json.Delim(']') {
				return failure("data_loss", "invalid array terminator in Run resource recovery fact")
			}
		}
	}
	endTok, err := dec.Token()
	if err != nil || endTok != json.Delim('}') {
		return failure("data_loss", "invalid object terminator in Run resource recovery fact")
	}
	return nil
}

func encodeRunRecovery(state model.RunResourceRecovery) ([]byte, error) {
	raw, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	if len(raw) > maxRunRecoveryBytes {
		return nil, failure("resource_exhausted", "Run resource admissions exceed their storage budget")
	}
	return raw, nil
}

func decodeRunRecovery(raw []byte) (model.RunResourceRecovery, bool, error) {
	if len(raw) == 0 {
		return model.RunResourceRecovery{}, false, nil
	}
	if len(raw) > maxRunRecoveryBytes || !json.Valid(raw) {
		return model.RunResourceRecovery{}, false, failure("data_loss", "invalid Run resource recovery fact")
	}
	if err := validateCanonicalRecoveryJSON(raw); err != nil {
		return model.RunResourceRecovery{}, false, err
	}
	var state model.RunResourceRecovery
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&state); err != nil {
		return model.RunResourceRecovery{}, false, failure("data_loss", "invalid Run resource recovery fact")
	}
	if state.AgentBootID == "" {
		if !state.TrackRemoteProviders || state.Resources != nil || state.Joined {
			return model.RunResourceRecovery{}, false, failure("data_loss", "invalid local Run resource coverage")
		}
	} else if !textKey(state.AgentBootID) || state.Resources == nil {
		return model.RunResourceRecovery{}, false, failure("data_loss", "invalid local Run resource coverage")
	}
	if state.KernelBootID != "" && (!textKey(state.KernelBootID) || state.AgentBootID == "") ||
		state.KernelReplacedBy != "" && (!textKey(state.KernelReplacedBy) || state.KernelBootID == "" || state.KernelReplacedBy == state.KernelBootID) {
		return model.RunResourceRecovery{}, false, failure("data_loss", "invalid local kernel scope")
	}
	if state.LocalDriver != "" && state.LocalDriver != "pending" && state.LocalDriver != "joined" && state.LocalDriver != "lost" && state.LocalDriver != "failed" || state.Joined && state.LocalDriver != "" && state.LocalDriver != "joined" && state.LocalDriver != "lost" {
		return model.RunResourceRecovery{}, false, failure("data_loss", "invalid local Run driver ownership")
	}
	if scope := state.LegacyLocalScope; scope != nil && (!textKey(scope.PreviousKernelBootID) || !textKey(scope.ReplacementKernelBootID) || scope.PreviousKernelBootID == scope.ReplacementKernelBootID || state.AgentBootID == "" || state.LocalDriver != "") {
		return model.RunResourceRecovery{}, false, failure("data_loss", "invalid witnessed legacy local scope")
	}
	if len(state.RemoteProviders) > model.MaxRemoteRunLinks || !state.TrackRemoteProviders && len(state.RemoteProviders) != 0 {
		return model.RunResourceRecovery{}, false, failure("data_loss", "untracked remote provider selection")
	}
	selected := make(map[string]bool, len(state.RemoteProviders))
	for _, item := range state.RemoteProviders {
		key := item.Link.TargetID + "\x00" + item.Link.RunID
		if validateRemoteProviderSelection(item) != nil || selected[key] {
			return model.RunResourceRecovery{}, false, failure("data_loss", "invalid remote provider selection")
		}
		selected[key] = true
	}
	seen := make(map[string]bool, len(state.Resources))
	for _, resource := range state.Resources {
		if validateRecoveryAdmission(resource) != nil || seen[resource.ID] {
			return model.RunResourceRecovery{}, false, failure("data_loss", "invalid Run resource admission")
		}
		seen[resource.ID] = true
		if resource.Join != nil && (validateRecoveryJoin(*resource.Join) != nil || resource.Join.ResourceID != resource.ID || resource.Join.NodeID != resource.NodeID || resource.Join.AgentBootID != state.AgentBootID || resource.Join.Kind != resource.Kind || resource.Kind == "uncovered-effect") {
			return model.RunResourceRecovery{}, false, failure("data_loss", "invalid Run resource join")
		}
		if (resource.LocalPhysicalJoined || resource.LocalJoined) && (resource.Kind != "local-call" || resource.Join != nil) || resource.LocalJoined && !resource.LocalPhysicalJoined {
			return model.RunResourceRecovery{}, false, failure("data_loss", "invalid local child join")
		}
		if state.Joined && resource.Kind == "local-call" && !resource.LocalJoined {
			return model.RunResourceRecovery{}, false, failure("data_loss", "joined Run retains an unjoined local child")
		}
		if state.Joined && resource.Join == nil && resource.Kind != "workflow-call" && resource.Kind != "local-call" && resource.Kind != "completed-effect" &&
			!(state.KernelReplacedBy != "" && (resource.Kind == "process" || resource.Kind == "command")) {
			return model.RunResourceRecovery{}, false, failure("data_loss", "joined Run retains an unjoined resource")
		}
	}
	return state, true, nil
}

func validateRecoveryAdmission(a model.RunResourceAdmission) error {
	if !textKey(a.ID) || !textKey(a.NodeID) || (a.Kind != "process" && a.Kind != "command" && a.Kind != "workflow-call" && a.Kind != "local-call" && a.Kind != "uncovered-effect" && a.Kind != "completed-effect") {
		return failure("invalid_argument", "exact resource ID, node ID and supported kind are required")
	}
	return nil
}

func validateRecoveryJoin(p model.RunResourceJoin) error {
	for _, id := range []string{p.RunID, p.NodeID, p.ResourceID, p.AgentBootID, p.Incarnation, p.HostBootID} {
		if !textKey(id) {
			return failure("invalid_argument", "exact resource and process owner identities are required")
		}
	}
	if (p.Kind != "process" && p.Kind != "command") || p.PID <= 1 || p.PGID != p.PID || p.StartTicks == 0 || p.OwnerPID < 1 || p.OwnerStartTicks == 0 {
		return failure("invalid_argument", "complete kernel process identities are required")
	}
	return nil
}

func readRunRecovery(ctx context.Context, tx *sql.Tx, scope, runID string) (string, model.RunResourceRecovery, bool, error) {
	var status string
	var stored []byte
	err := tx.QueryRowContext(ctx, "SELECT status,resource_recovery_json FROM runs WHERE scope=? AND id=?", scope, runID).Scan(&status, &stored)
	if errors.Is(err, sql.ErrNoRows) {
		return "", model.RunResourceRecovery{}, false, failure("not_found", "run not found")
	}
	if err != nil {
		return "", model.RunResourceRecovery{}, false, err
	}
	state, found, err := decodeRunRecovery(stored)
	if err == nil && found {
		for _, item := range state.RemoteProviders {
			if item.Link.OwnerRunID != runID {
				return "", model.RunResourceRecovery{}, false, failure("data_loss", "selected provider belongs to a different Run")
			}
		}
		for _, resource := range state.Resources {
			if resource.Join != nil && resource.Join.RunID != runID {
				return "", model.RunResourceRecovery{}, false, failure("data_loss", "resource join belongs to a different Run")
			}
		}
	}
	return status, state, found, err
}

func writeRunRecovery(ctx context.Context, tx *sql.Tx, scope, runID string, state model.RunResourceRecovery, reserveGrowth bool) error {
	stored, err := encodeRunRecovery(state)
	if err != nil {
		return err
	}
	var oldLen int
	if err := tx.QueryRowContext(ctx, "SELECT length(resource_recovery_json) FROM runs WHERE scope=? AND id=?", scope, runID).Scan(&oldLen); err != nil {
		return err
	}
	delta := int64(len(stored) - oldLen)
	if reserveGrowth && delta > 0 {
		err = reserve(ctx, tx, scope, 0, delta)
	} else {
		err = charge(ctx, tx, scope, 0, delta)
	}
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "UPDATE runs SET resource_recovery_json=?,bytes=bytes+? WHERE scope=? AND id=?", stored, delta, scope, runID)
	return err
}

// A changed finish overwrites nodes_json. Subtract the old physical bytes in
// SQLite, without returning or decoding any detail to the batch driver.
func chargeRunFinish(ctx context.Context, tx *sql.Tx, scope, runID string, grown int64) error {
	if _, err := tx.ExecContext(ctx, "INSERT INTO core_data_usage(scope,rows,bytes) VALUES(?,0,0) ON CONFLICT(scope) DO NOTHING", scope); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `UPDATE core_data_usage SET bytes=max(bytes+?-(SELECT length(nodes_json) FROM runs WHERE scope=? AND id=?),0) WHERE scope=?`, grown, scope, runID, scope)
	return err
}

// GetRunResourceRecovery selects one Run's explicit control evidence. A false
// found means no coverage was ever recorded, not that the Run owns nothing.
func (s *Store) GetRunResourceRecovery(ctx context.Context, runID string) (model.RunResourceRecovery, bool, error) {
	if !textKey(runID) {
		return model.RunResourceRecovery{}, false, failure("invalid_argument", "run identity required")
	}
	type result struct {
		state model.RunResourceRecovery
		found bool
	}
	out, err := read(ctx, s, func(ctx context.Context, tx *sql.Tx, scope string) (result, error) {
		_, state, found, err := readRunRecovery(ctx, tx, scope, runID)
		return result{state, found && state.AgentBootID != ""}, err
	})
	return out.state, out.found, err
}

// AdmitRunResource commits an exact owner identity before its target effect.
// A repeated identical admission is a no-op. Storage errors, including an
// unknown COMMIT disposition, must be joined before the caller starts work.
func (s *Store) AdmitRunResource(ctx context.Context, runID, bootID string, admission model.RunResourceAdmission) error {
	_, err := s.AdmitRunResourceOnce(ctx, runID, bootID, admission)
	return err
}

func validateNewRecoveryAdmission(admission model.RunResourceAdmission) error {
	if admission.Join != nil || admission.LocalPhysicalJoined || admission.LocalJoined || admission.Kind == "completed-effect" {
		return failure("invalid_argument", "exact Run and boot admission is required")
	}
	return validateRecoveryAdmission(admission)
}

// AdmitRunResourceOnce reports whether this commit inserted the admission.
// An identical prior admission may already have been handed to an executor.
// An uncertain write never gives the caller a receipt to withdraw it.
func (s *Store) AdmitRunResourceOnce(ctx context.Context, runID, bootID string, admission model.RunResourceAdmission) (bool, error) {
	created, err := s.AdmitRunResourcesBatch(ctx, runID, bootID, []model.RunResourceAdmission{admission})
	if err != nil {
		return false, err
	}
	return created[0], nil
}

// AdmitRunResourcesBatch durably admits a statically known set of resources for
// one (owner, run, boot) in a single FULL transaction before any member is
// dispatched. Every entry in the returned slice reports whether that member was
// newly inserted (true) or replayed from an identical existing admission (false).
// On any error or uncertain commit disposition, no creation receipt is returned.
func (s *Store) AdmitRunResourcesBatch(ctx context.Context, runID, bootID string, admissions []model.RunResourceAdmission) ([]bool, error) {
	if !textKey(runID) || !textKey(bootID) || len(admissions) == 0 || len(admissions) > model.MaxPageSize {
		return nil, engine.WriteRefused(failure("invalid_argument", "exact Run, boot and bounded non-empty admissions are required"))
	}
	var created []bool
	err := s.db.WriteWithInput(ctx, engine.Durable, func(ctx context.Context, tx *sql.Tx, input *engine.WriteInput) error {
		var owned []model.RunResourceAdmission
		if err := input.Own(ctx, func() {
			owned = slices.Clone(admissions)
		}); err != nil {
			return err
		}
		if len(owned) == 0 || len(owned) > model.MaxPageSize {
			return failure("invalid_argument", "bounded non-empty admissions are required")
		}
		seen := make(map[string]struct{}, len(owned))
		approxBytes := 0
		for _, admission := range owned {
			if err := validateNewRecoveryAdmission(admission); err != nil {
				return err
			}
			if _, dup := seen[admission.ID]; dup {
				return failure("invalid_argument", "duplicate resource identity in admission batch")
			}
			seen[admission.ID] = struct{}{}
			approxBytes += len(admission.ID) + len(admission.NodeID) + len(admission.Kind) + 64
			if approxBytes > maxRunRecoveryBytes {
				return failure("resource_exhausted", "Run resource admissions exceed their storage budget")
			}
		}
		status, state, found, err := readRunRecovery(ctx, tx, s.scope, runID)
		if err != nil {
			return err
		}
		if !found || !model.RunStatus(status).Open() || state.Joined || state.AgentBootID != bootID {
			return failure("failed_precondition", "Run has no matching open resource coverage")
		}
		existingByID := make(map[string]model.RunResourceAdmission, len(state.Resources))
		for _, existing := range state.Resources {
			existingByID[existing.ID] = existing
		}
		batchCreated := make([]bool, len(owned))
		changed := false
		for i, admission := range owned {
			if existing, ok := existingByID[admission.ID]; ok {
				if existing.NodeID == admission.NodeID && existing.Kind == admission.Kind {
					batchCreated[i] = false
					continue
				}
				return failure("failed_precondition", "resource identity already has a different admission")
			}
			if admission.Kind == "local-call" {
				var accepted bool
				if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM runs WHERE scope=? AND id=?)", s.scope, admission.ID).Scan(&accepted); err != nil {
					return err
				}
				if accepted {
					return failure("failed_precondition", "local child already accepted")
				}
			}
			state.Resources = append(state.Resources, admission)
			existingByID[admission.ID] = admission
			batchCreated[i] = true
			changed = true
		}
		if changed {
			if err := writeRunRecovery(ctx, tx, s.scope, runID, state, true); err != nil {
				return err
			}
		}
		created = batchCreated
		return nil
	})
	if err != nil {
		return nil, err
	}
	return created, nil
}

// WithdrawUnstartedRunResource drops an exact admission from the original
// owner that still holds the reservation and has never handed it to a producer.
// A producer failure or a missing process receipt does not qualify.
func (s *Store) WithdrawUnstartedRunResource(ctx context.Context, runID, bootID string, admission model.RunResourceAdmission) error {
	if !textKey(runID) || !textKey(bootID) || !textKey(admission.ID) || !textKey(admission.NodeID) ||
		(admission.Kind != "command" && admission.Kind != "process" && admission.Kind != "uncovered-effect" &&
			admission.Kind != "workflow-call" && admission.Kind != "local-call") ||
		admission.Join != nil || admission.LocalPhysicalJoined || admission.LocalJoined {
		return engine.WriteRefused(failure("invalid_argument", "exact unstarted Run resource admission is required"))
	}
	return s.db.Write(ctx, engine.Durable, func(ctx context.Context, tx *sql.Tx) error {
		status, state, found, err := readRunRecovery(ctx, tx, s.scope, runID)
		if err != nil {
			return err
		}
		if !found || state.AgentBootID != bootID {
			return failure("failed_precondition", "Run has no matching resource coverage")
		}
		for i, existing := range state.Resources {
			if existing.ID != admission.ID {
				continue
			}
			if state.Joined || existing != admission {
				return failure("failed_precondition", "resource admission changed or already joined")
			}
			if admission.Kind == "local-call" {
				var accepted bool
				if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM runs WHERE scope=? AND id=?)", s.scope, admission.ID).Scan(&accepted); err != nil {
					return err
				}
				if accepted {
					return failure("failed_precondition", "local child already accepted")
				}
			}
			state.Resources = slices.Delete(state.Resources, i, i+1)
			if err := writeRunRecovery(ctx, tx, s.scope, runID, state, false); err != nil {
				return err
			}
			if model.RunStatus(status).Terminal() {
				if _, err := finishRunRecoveryTransition(ctx, tx, s.scope, runID, bootID, model.RunRetentionPolicy{}, false); err != nil {
					return err
				}
			}
			return nil
		}
		return nil
	})
}

// CompleteRunEffect records the return of the exact previously admitted
// synchronous effect. A canceled or failed transport is not a remote join.
func (s *Store) CompleteRunEffect(ctx context.Context, runID, bootID, id, nodeID string) error {
	for _, value := range []string{runID, bootID, id, nodeID} {
		if !textKey(value) {
			return engine.WriteRefused(failure("invalid_argument", "exact Run effect identity is required"))
		}
	}
	return s.db.Write(ctx, engine.Durable, func(ctx context.Context, tx *sql.Tx) error {
		status, state, found, err := readRunRecovery(ctx, tx, s.scope, runID)
		if err != nil {
			return err
		}
		if !found || state.AgentBootID != bootID {
			return failure("failed_precondition", "effect has no matching execution owner")
		}
		for i := range state.Resources {
			a := &state.Resources[i]
			if a.ID == id && a.NodeID == nodeID {
				if a.Kind == "completed-effect" {
					if model.RunStatus(status).Terminal() && !state.Joined {
						if _, err := finishRunRecoveryTransition(ctx, tx, s.scope, runID, bootID, model.RunRetentionPolicy{}, false); err != nil {
							return err
						}
					}
					return nil
				}
				if a.Kind != "uncovered-effect" || state.Joined {
					return failure("failed_precondition", "effect was not admitted or is already joined")
				}
				// Both kind strings have the same encoded length; this completion
				// consumes no additional storage capacity.
				a.Kind = "completed-effect"
				if err := writeRunRecovery(ctx, tx, s.scope, runID, state, false); err != nil {
					return err
				}
				if model.RunStatus(status).Terminal() {
					if _, err := finishRunRecoveryTransition(ctx, tx, s.scope, runID, bootID, model.RunRetentionPolicy{}, false); err != nil {
						return err
					}
				}
				return nil
			}
		}
		return failure("failed_precondition", "effect was not admitted")
	})
}

func finishRunRecoveryTransition(ctx context.Context, tx *sql.Tx, scope, runID, bootID string, policy model.RunRetentionPolicy, reportExisting bool) (model.RunRecoveryTransition, error) {
	var result model.RunRecoveryTransition
	var cut retentionChanges
	if _, err := sealRunResourceRecovery(ctx, tx, scope, runID, bootID); err != nil {
		return model.RunRecoveryTransition{}, err
	}
	cut.touch(runID)
	var err error
	result.Recovered, err = completeLocalAncestors(ctx, tx, scope, runID, &cut, reportExisting)
	if err != nil {
		return model.RunRecoveryTransition{}, err
	}
	if err := cut.finish(ctx, tx, scope); err != nil {
		return model.RunRecoveryTransition{}, err
	}
	result.Retention, err = retentionEffect(ctx, tx, scope, &cut, policy)
	if err != nil {
		return model.RunRecoveryTransition{}, err
	}
	return result, nil
}

// JoinRunResource persists only the exact process owner's positive join. The
// source PID evidence may retire only after this durable write is accepted.
func (s *Store) JoinRunResource(ctx context.Context, proof model.RunResourceJoin, policy model.RunRetentionPolicy) (model.RunRecoveryTransition, error) {
	return s.JoinRunResourcesBatch(ctx, []model.RunResourceJoin{proof}, policy)
}

// JoinRunResourcesBatch durably persists positive exit proofs for one
// (owner, run, boot) in a single FULL transaction after individual physical
// exit evidence exists, updating recovery coverage, local ancestors, and
// retention atomically before callers retire native PID evidence.
func (s *Store) JoinRunResourcesBatch(ctx context.Context, proofs []model.RunResourceJoin, policy model.RunRetentionPolicy) (model.RunRecoveryTransition, error) {
	if len(proofs) == 0 || len(proofs) > model.MaxPageSize {
		return model.RunRecoveryTransition{}, engine.WriteRefused(failure("invalid_argument", "bounded non-empty resource join proofs are required"))
	}
	if err := validateRetentionPolicy(policy); err != nil {
		return model.RunRecoveryTransition{}, engine.WriteRefused(err)
	}
	var result model.RunRecoveryTransition
	err := s.db.WriteWithInput(ctx, engine.Durable, func(ctx context.Context, tx *sql.Tx, input *engine.WriteInput) error {
		var owned []model.RunResourceJoin
		if err := input.Own(ctx, func() {
			owned = slices.Clone(proofs)
		}); err != nil {
			return err
		}
		if len(owned) == 0 || len(owned) > model.MaxPageSize {
			return failure("invalid_argument", "bounded non-empty resource join proofs are required")
		}
		runID := owned[0].RunID
		bootID := owned[0].AgentBootID
		seen := make(map[string]struct{}, len(owned))
		approxBytes := 0
		for _, proof := range owned {
			if err := validateRecoveryJoin(proof); err != nil {
				return err
			}
			if proof.RunID != runID || proof.AgentBootID != bootID {
				return failure("invalid_argument", "batch join proofs must share one Run and Agent boot")
			}
			if _, dup := seen[proof.ResourceID]; dup {
				return failure("invalid_argument", "duplicate resource identity in join batch")
			}
			seen[proof.ResourceID] = struct{}{}
			approxBytes += len(proof.RunID) + len(proof.NodeID) + len(proof.ResourceID) + len(proof.Kind) + len(proof.AgentBootID) + len(proof.Incarnation) + len(proof.HostBootID) + 128
			if approxBytes > maxRunRecoveryBytes {
				return failure("resource_exhausted", "Run resource join proofs exceed their storage budget")
			}
		}
		_, state, found, err := readRunRecovery(ctx, tx, s.scope, runID)
		if err != nil {
			return err
		}
		if !found || state.AgentBootID != bootID {
			return failure("failed_precondition", "Run has no matching resource coverage")
		}
		idxByID := make(map[string]int, len(state.Resources))
		for i, a := range state.Resources {
			idxByID[a.ID] = i
		}
		changed := false
		for _, proof := range owned {
			i, ok := idxByID[proof.ResourceID]
			if !ok {
				return failure("failed_precondition", "resource was not admitted")
			}
			a := &state.Resources[i]
			if a.NodeID != proof.NodeID || a.Kind != proof.Kind || a.Kind == "uncovered-effect" {
				return failure("failed_precondition", "join does not match the admitted process")
			}
			if a.Join != nil {
				if *a.Join == proof {
					continue
				}
				return failure("failed_precondition", "resource already has a different join")
			}
			// The terminal business outcome can be durable before a physically
			// joined resource's receipt reaches the same owner.
			if state.Joined {
				return failure("failed_precondition", "Run is already joined")
			}
			joinCopy := proof
			a.Join = &joinCopy
			changed = true
		}
		if changed {
			if err := writeRunRecovery(ctx, tx, s.scope, runID, state, false); err != nil {
				return err
			}
		}
		result, err = finishRunRecoveryTransition(ctx, tx, s.scope, runID, bootID, policy, true)
		return err
	})
	if err != nil {
		// The transaction callback can still own result after an early error.
		return model.RunRecoveryTransition{}, err
	}
	return result, nil
}

// JoinRunDriver records the accepted local root owner's actual driver join.
// This does not assert that any admitted process or remote child has joined.
// The values have equal or smaller encoded size than the admitted "pending"
// value, so completion does not require new storage capacity.
func (s *Store) JoinRunDriver(ctx context.Context, runID, bootID, outcome string, policy model.RunRetentionPolicy) (model.RunRetentionEffect, error) {
	if !textKey(runID) || !textKey(bootID) {
		return model.RunRetentionEffect{}, engine.WriteRefused(failure("invalid_argument", "exact root Run and execution boot are required"))
	}
	if outcome != "joined" && outcome != "failed" && outcome != "lost" {
		return model.RunRetentionEffect{}, engine.WriteRefused(failure("invalid_argument", "actual joined, failed, or replaced driver outcome required"))
	}
	if err := validateRetentionPolicy(policy); err != nil {
		return model.RunRetentionEffect{}, engine.WriteRefused(err)
	}
	var effect model.RunRetentionEffect
	err := s.db.Write(ctx, engine.Durable, func(ctx context.Context, tx *sql.Tx) error {
		var parent, root string
		if err := tx.QueryRowContext(ctx, "SELECT parent_run_id,root_run_id FROM runs WHERE scope=? AND id=?", s.scope, runID).Scan(&parent, &root); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return failure("not_found", "run not found")
			}
			return err
		}
		_, state, found, err := readRunRecovery(ctx, tx, s.scope, runID)
		if err != nil {
			return err
		}
		if parent != "" || root != runID || !found || state.AgentBootID != bootID || state.LocalDriver == "" {
			return failure("failed_precondition", "Run has no matching local root driver")
		}
		if state.LocalDriver != "pending" && state.LocalDriver != outcome {
			return failure("failed_precondition", "local root driver already has a different outcome")
		}
		if state.LocalDriver == "pending" {
			state.LocalDriver = outcome
			if err := writeRunRecovery(ctx, tx, s.scope, runID, state, false); err != nil {
				return err
			}
		}
		if _, err := sealRunResourceRecovery(ctx, tx, s.scope, runID, bootID); err != nil {
			return err
		}
		var cut retentionChanges
		cut.touch(runID)
		if err := cut.finish(ctx, tx, s.scope); err != nil {
			return err
		}
		effect, err = retentionEffect(ctx, tx, s.scope, &cut, policy)
		return err
	})
	if err != nil {
		return model.RunRetentionEffect{}, err
	}
	return effect, nil
}

// SealRunResourceRecovery is a positive exact-Run receipt. Incoming retention
// is deliberately not an outbound dependency; any unresolved outbound child
// or missing/unknown resource evidence still refuses the seal.
func (s *Store) SealRunResourceRecovery(ctx context.Context, runID, bootID string) error {
	_, err := s.SealRunResourceRecoveryWithPolicy(ctx, runID, bootID, model.RunRetentionPolicy{})
	return err
}

// SealRunResourceRecoveryWithPolicy seals one exact terminal Run, updates its
// own and local ancestor retention eligibility atomically, and reports newly
// recovered interrupted local ancestors plus the retention policy effect.
func (s *Store) SealRunResourceRecoveryWithPolicy(ctx context.Context, runID, bootID string, policy model.RunRetentionPolicy) (model.RunRecoveryTransition, error) {
	if !textKey(runID) || !textKey(bootID) {
		return model.RunRecoveryTransition{}, engine.WriteRefused(failure("invalid_argument", "exact Run and Agent boot are required"))
	}
	if err := validateRetentionPolicy(policy); err != nil {
		return model.RunRecoveryTransition{}, engine.WriteRefused(err)
	}
	var result model.RunRecoveryTransition
	err := s.db.Write(ctx, engine.Durable, func(ctx context.Context, tx *sql.Tx) error {
		joined, err := sealRunResourceRecovery(ctx, tx, s.scope, runID, bootID)
		if err != nil {
			return err
		}
		if !joined {
			return failure("failed_precondition", "Run resource coverage is unknown or incomplete")
		}
		var cut retentionChanges
		cut.touch(runID)
		result.Recovered, err = completeLocalAncestors(ctx, tx, s.scope, runID, &cut, false)
		if err != nil {
			return err
		}
		if err := cut.finish(ctx, tx, s.scope); err != nil {
			return err
		}
		result.Retention, err = retentionEffect(ctx, tx, s.scope, &cut, policy)
		return err
	})
	if err != nil {
		return model.RunRecoveryTransition{}, err
	}
	return result, nil
}

// Called on one exact terminal Run. Empty bootID is internal to existing
// owner transactions; it selects the already stamped original boot.
func sealRunResourceRecovery(ctx context.Context, tx *sql.Tx, scope, runID, bootID string) (bool, error) {
	status, state, found, err := readRunRecovery(ctx, tx, scope, runID)
	if err != nil {
		return false, err
	}
	if !found || state.AgentBootID == "" || !model.RunStatus(status).Terminal() || (bootID != "" && state.AgentBootID != bootID) {
		return false, nil
	}
	if state.LocalDriver != "" {
		if state.LocalDriver != "joined" && state.LocalDriver != "lost" {
			return false, nil
		}
	} else if model.RunStatus(status) != model.RunInterrupted {
		return false, nil
	}
	if state.Joined {
		return true, nil
	}
	var cleanupFailed bool
	if err := tx.QueryRowContext(ctx, "SELECT cleanup_failed FROM runs WHERE scope=? AND id=?", scope, runID).Scan(&cleanupFailed); err != nil {
		return false, err
	}
	if cleanupFailed {
		return false, nil
	}
	for _, a := range state.Resources {
		if a.Kind == "completed-effect" {
			continue
		}
		// Remote calls first acquire a durable outbound relation. A local child
		// remains unjoined until its physical owner and all of its own admitted
		// resources have supplied their exact evidence.
		if a.Kind == "local-call" && !a.LocalJoined || a.Kind != "workflow-call" && a.Kind != "local-call" && a.Join == nil &&
			!(state.KernelReplacedBy != "" && (a.Kind == "process" || a.Kind == "command")) {
			return false, nil
		}
	}
	var pending bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM run_remote_pending WHERE scope=? AND owner_run_id=?)", scope, runID).Scan(&pending); err != nil {
		return false, err
	}
	if pending {
		return false, nil
	}
	state.Joined = true
	if err := writeRunRecovery(ctx, tx, scope, runID, state, false); err != nil {
		return false, err
	}
	return true, nil
}
