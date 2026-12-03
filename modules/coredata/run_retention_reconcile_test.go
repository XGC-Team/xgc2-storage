package coredata_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/XGC-Team/xgc2-storage/api"
	"github.com/XGC-Team/xgc2-storage/engine"
	"github.com/XGC-Team/xgc2-storage/modules/coredata"
	"github.com/XGC-Team/xgc2-storage/modules/coredata/model"
)

func queryRetentionFlags(t *testing.T, f *store, scopeID, runID string) (int, int) {
	t.Helper()
	var localOK, eligible int
	err := f.db.Read(f.ctx, func(ctx context.Context, tx *sql.Tx) error {
		return tx.QueryRowContext(ctx,
			`SELECT retention_local_ok,retention_eligible FROM runs WHERE scope=? AND id=?`,
			scopeID, runID).Scan(&localOK, &eligible)
	})
	if err != nil {
		t.Fatalf("queryRetentionFlags(%s): %v", runID, err)
	}
	return localOK, eligible
}

func queryRetentionEligibleCount(t *testing.T, f *store, scopeID string) int64 {
	t.Helper()
	var count int64
	err := f.db.Read(f.ctx, func(ctx context.Context, tx *sql.Tx) error {
		return tx.QueryRowContext(ctx,
			`SELECT retention_eligible_count FROM core_data_usage WHERE scope=?`,
			scopeID).Scan(&count)
	})
	if err != nil {
		t.Fatalf("queryRetentionEligibleCount: %v", err)
	}
	return count
}

func localRootRun(id, boot string) model.NewRun {
	q := newRun(id)
	q.RecoveryAgentBootID = boot
	return q
}

func TestJoinLocalRunSealingParentUpdatesRetentionEligibility(t *testing.T) {
	t.Run("driver-first", func(t *testing.T) {
		f := openStore(t)
		scopeID := engine.ScopeID(f.scope)
		root := localRootRun("root", "boot-1")
		if _, _, err := f.core.CreateRun(f.ctx, root); err != nil {
			t.Fatal(err)
		}
		child := childRun("child", root.ID, root.ID, 1)
		child.RecoveryAgentBootID = root.RecoveryAgentBootID
		if err := f.core.AdmitRunResource(f.ctx, root.ID, root.RecoveryAgentBootID,
			model.RunResourceAdmission{ID: child.ID, NodeID: child.CallNodeID, Kind: "local-call"}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := f.core.CreateRun(f.ctx, child); err != nil {
			t.Fatal(err)
		}
		if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: child.ID, Status: model.RunSucceeded, At: epoch, RecoveryAgentBootID: child.RecoveryAgentBootID}, model.RunRetentionPolicy{}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: root.ID, Status: model.RunSucceeded, At: epoch.Add(time.Second), RecoveryAgentBootID: root.RecoveryAgentBootID}, model.RunRetentionPolicy{}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.core.JoinRunDriver(f.ctx, root.ID, root.RecoveryAgentBootID, "joined", model.RunRetentionPolicy{}); err != nil {
			t.Fatal(err)
		}
		if l, e := queryRetentionFlags(t, f, scopeID, root.ID); l != 0 || e != 0 {
			t.Fatalf("root prematurely eligible before local child join: (%d,%d)", l, e)
		}
		policy := model.RunRetentionPolicy{OlderThan: epoch.Add(time.Hour)}
		tr, err := f.core.JoinLocalRun(f.ctx, root.ID, child.CallNodeID, child.ID, root.RecoveryAgentBootID, policy)
		if err != nil {
			t.Fatal(err)
		}
		if !tr.Retention.EligibilityReleased || !tr.Retention.HasVictim {
			t.Fatalf("expected retention effect on root seal via JoinLocalRun: %+v", tr.Retention)
		}
		for _, id := range []string{root.ID, child.ID} {
			if l, e := queryRetentionFlags(t, f, scopeID, id); l != 1 || e != 1 {
				t.Fatalf("run %s not eligible after JoinLocalRun: (%d,%d)", id, l, e)
			}
		}
		if got := queryRetentionEligibleCount(t, f, scopeID); got != 2 {
			t.Fatalf("retention_eligible_count=%d, want 2", got)
		}
		pruned, err := f.core.PruneRuns(f.ctx, model.RunRetention{OlderThan: epoch.Add(time.Hour), Limit: 10})
		if err != nil || pruned.Deleted != 2 {
			t.Fatalf("PruneRuns failed: %+v %v", pruned, err)
		}
	})

	t.Run("child-first", func(t *testing.T) {
		f := openStore(t)
		scopeID := engine.ScopeID(f.scope)
		root := localRootRun("root", "boot-1")
		if _, _, err := f.core.CreateRun(f.ctx, root); err != nil {
			t.Fatal(err)
		}
		child := childRun("child", root.ID, root.ID, 1)
		child.RecoveryAgentBootID = root.RecoveryAgentBootID
		if err := f.core.AdmitRunResource(f.ctx, root.ID, root.RecoveryAgentBootID,
			model.RunResourceAdmission{ID: child.ID, NodeID: child.CallNodeID, Kind: "local-call"}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := f.core.CreateRun(f.ctx, child); err != nil {
			t.Fatal(err)
		}
		if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: child.ID, Status: model.RunSucceeded, At: epoch, RecoveryAgentBootID: child.RecoveryAgentBootID}, model.RunRetentionPolicy{}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.core.JoinLocalRun(f.ctx, root.ID, child.CallNodeID, child.ID, root.RecoveryAgentBootID, model.RunRetentionPolicy{}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: root.ID, Status: model.RunSucceeded, At: epoch.Add(time.Second), RecoveryAgentBootID: root.RecoveryAgentBootID}, model.RunRetentionPolicy{}); err != nil {
			t.Fatal(err)
		}
		eff, err := f.core.JoinRunDriver(f.ctx, root.ID, root.RecoveryAgentBootID, "joined", model.RunRetentionPolicy{OlderThan: epoch.Add(time.Hour)})
		if err != nil || !eff.EligibilityReleased || !eff.HasVictim {
			t.Fatalf("JoinRunDriver failed to release eligibility: %+v %v", eff, err)
		}
		if got := queryRetentionEligibleCount(t, f, scopeID); got != 2 {
			t.Fatalf("retention_eligible_count=%d, want 2", got)
		}
	})

	t.Run("three-level-nested", func(t *testing.T) {
		f := openStore(t)
		scopeID := engine.ScopeID(f.scope)
		root := localRootRun("root", "boot-1")
		if _, _, err := f.core.CreateRun(f.ctx, root); err != nil {
			t.Fatal(err)
		}
		mid := childRun("mid", root.ID, root.ID, 1)
		mid.RecoveryAgentBootID = root.RecoveryAgentBootID
		if err := f.core.AdmitRunResource(f.ctx, root.ID, root.RecoveryAgentBootID,
			model.RunResourceAdmission{ID: mid.ID, NodeID: mid.CallNodeID, Kind: "local-call"}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := f.core.CreateRun(f.ctx, mid); err != nil {
			t.Fatal(err)
		}
		leaf := childRun("leaf", mid.ID, root.ID, 2)
		leaf.RecoveryAgentBootID = root.RecoveryAgentBootID
		if err := f.core.AdmitRunResource(f.ctx, mid.ID, root.RecoveryAgentBootID,
			model.RunResourceAdmission{ID: leaf.ID, NodeID: leaf.CallNodeID, Kind: "local-call"}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := f.core.CreateRun(f.ctx, leaf); err != nil {
			t.Fatal(err)
		}
		for i, id := range []string{leaf.ID, mid.ID, root.ID} {
			if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: id, Status: model.RunSucceeded, At: epoch.Add(time.Duration(i) * time.Second), RecoveryAgentBootID: root.RecoveryAgentBootID}, model.RunRetentionPolicy{}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := f.core.JoinRunDriver(f.ctx, root.ID, root.RecoveryAgentBootID, "joined", model.RunRetentionPolicy{}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.core.JoinLocalRun(f.ctx, root.ID, mid.CallNodeID, mid.ID, root.RecoveryAgentBootID, model.RunRetentionPolicy{}); err != nil {
			t.Fatal(err)
		}
		if got := queryRetentionEligibleCount(t, f, scopeID); got != 0 {
			t.Fatalf("expected 0 eligible while leaf unjoined, got %d", got)
		}
		tr, err := f.core.JoinLocalRun(f.ctx, mid.ID, leaf.CallNodeID, leaf.ID, root.RecoveryAgentBootID, model.RunRetentionPolicy{OlderThan: epoch.Add(time.Hour)})
		if err != nil {
			t.Fatal(err)
		}
		if !tr.Retention.EligibilityReleased || !tr.Retention.HasVictim {
			t.Fatalf("expected nested chain completion to release eligibility: %+v", tr.Retention)
		}
		for _, id := range []string{root.ID, mid.ID, leaf.ID} {
			if l, e := queryRetentionFlags(t, f, scopeID, id); l != 1 || e != 1 {
				t.Fatalf("run %s flags=(%d,%d), want (1,1)", id, l, e)
			}
		}
		if got := queryRetentionEligibleCount(t, f, scopeID); got != 3 {
			t.Fatalf("retention_eligible_count=%d, want 3", got)
		}
	})

	t.Run("exact-max-run-depth", func(t *testing.T) {
		f := openStore(t)
		scopeID := engine.ScopeID(f.scope)
		boot := "boot-max"
		root := localRootRun("r-0", boot)
		if _, _, err := f.core.CreateRun(f.ctx, root); err != nil {
			t.Fatal(err)
		}
		// Seed depths 1..MaxRunDepth inside one setup transaction so we exercise
		// the full 1024-hop completeLocalAncestors loop via real Store.JoinLocalRun
		// without paying 3,000+ individual FULL fsyncs in unit tests.
		if err := f.db.Write(f.ctx, engine.Durable, func(ctx context.Context, tx *sql.Tx) error {
			const cols = `scope,id,target_id,root_run_id,parent_run_id,call_node_id,depth,session_id,session_instance_id,idempotency_key,workflow_resource_id,workflow_commit_id,definition_digest,action_id,inputs_json,trigger_json,source_observation_json,status,termination,error_json,error_summary_json,result_json,nodes_json,resource_recovery_json,cleanup_errors_json,cleanup_failed,created_at,started_at,finished_at,revision,bytes,retention_local_ok,retention_eligible`
			rootRec := fmt.Sprintf(`{"agentBootId":%q,"localDriver":"joined","joined":false,"resources":[{"id":"r-1","nodeId":"call","kind":"local-call","localPhysicalJoined":true}]}`, boot)
			if _, err := tx.ExecContext(ctx,
				`UPDATE runs SET status='succeeded',finished_at=?,resource_recovery_json=CAST(? AS BLOB),retention_local_ok=0,retention_eligible=0 WHERE scope=? AND id=?`,
				epoch.UnixNano(), rootRec, scopeID, root.ID); err != nil {
				return err
			}
			stmt, err := tx.PrepareContext(ctx, `INSERT INTO runs(`+cols+`) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,CAST(? AS BLOB),?,?,?,?,?,?,?,?,?)`)
			if err != nil {
				return err
			}
			defer stmt.Close()
			for d := 1; d <= model.MaxRunDepth; d++ {
				id := fmt.Sprintf("r-%d", d)
				pID := fmt.Sprintf("r-%d", d-1)
				var rec string
				if d < model.MaxRunDepth {
					phys := "true"
					if d == model.MaxRunDepth-1 {
						phys = "false"
					}
					rec = fmt.Sprintf(`{"agentBootId":%q,"joined":false,"resources":[{"id":"r-%d","nodeId":"call","kind":"local-call","localPhysicalJoined":%s}]}`, boot, d+1, phys)
				} else {
					rec = fmt.Sprintf(`{"agentBootId":%q,"joined":false,"resources":[]}`, boot)
				}
				if _, err := stmt.ExecContext(ctx, scopeID, id, root.TargetID, root.ID, pID, "call", d, "", "", "",
					"wf", "c", "d", "run", []byte(`{}`), []byte(`{}`), []byte(`{}`), "succeeded", "",
					[]byte{}, []byte{}, []byte{}, []byte{}, rec, []byte{}, 0,
					epoch.UnixNano(), epoch.UnixNano(), epoch.Add(time.Duration(d)*time.Millisecond).UnixNano(),
					1, 128, 0, 0); err != nil {
					return err
				}
			}
			_, err = tx.ExecContext(ctx, `UPDATE core_data_usage SET rows=rows+?,bytes=bytes+? WHERE scope=?`, model.MaxRunDepth, model.MaxRunDepth*128, scopeID)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		leafParent := fmt.Sprintf("r-%d", model.MaxRunDepth-1)
		leafID := fmt.Sprintf("r-%d", model.MaxRunDepth)
		if _, err := f.core.JoinLocalRun(f.ctx, leafParent, "call", leafID, boot, model.RunRetentionPolicy{}); err != nil {
			t.Fatalf("exact MaxRunDepth JoinLocalRun failed (off-by-one bug): %v", err)
		}
		if l, e := queryRetentionFlags(t, f, scopeID, root.ID); l != 1 || e != 1 {
			t.Fatalf("root at MaxRunDepth not sealed/eligible: (%d,%d)", l, e)
		}
		if got := queryRetentionEligibleCount(t, f, scopeID); got != int64(model.MaxRunDepth+1) {
			t.Fatalf("retention_eligible_count=%d, want %d", got, model.MaxRunDepth+1)
		}
	})
}

func TestSealRunResourceRecoveryWithPolicyPropagatesAncestorsAndEffects(t *testing.T) {
	f := openStore(t)
	scopeID := engine.ScopeID(f.scope)
	root := localRootRun("root", "boot-seal")
	if _, _, err := f.core.CreateRun(f.ctx, root); err != nil {
		t.Fatal(err)
	}
	if err := f.core.AdmitRunResource(f.ctx, root.ID, root.RecoveryAgentBootID,
		model.RunResourceAdmission{ID: "proc-1", NodeID: "n1", Kind: "process"}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: root.ID, Status: model.RunInterrupted, At: epoch, RecoveryAgentBootID: root.RecoveryAgentBootID}, model.RunRetentionPolicy{}); err != nil {
		t.Fatal(err)
	}
	// Incomplete coverage must refuse with failed_precondition and zero writes.
	if tr, err := f.core.SealRunResourceRecoveryWithPolicy(f.ctx, root.ID, root.RecoveryAgentBootID, model.RunRetentionPolicy{OlderThan: epoch.Add(time.Hour)}); errCode(err) != "failed_precondition" || tr.Retention.EligibilityReleased {
		t.Fatalf("incomplete seal did not refuse cleanly: %+v %v", tr, err)
	}
	// Test an interrupted parent waiting on an interrupted child sealed via SealRunResourceRecoveryWithPolicy.
	parentRoot := localRootRun("p-root", "boot-seal")
	if _, _, err := f.core.CreateRun(f.ctx, parentRoot); err != nil {
		t.Fatal(err)
	}
	sub := childRun("sub", parentRoot.ID, parentRoot.ID, 1)
	sub.RecoveryAgentBootID = parentRoot.RecoveryAgentBootID
	if err := f.core.AdmitRunResource(f.ctx, parentRoot.ID, parentRoot.RecoveryAgentBootID,
		model.RunResourceAdmission{ID: sub.ID, NodeID: sub.CallNodeID, Kind: "local-call"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.core.CreateRun(f.ctx, sub); err != nil {
		t.Fatal(err)
	}
	if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: sub.ID, Status: model.RunInterrupted, At: epoch, RecoveryAgentBootID: sub.RecoveryAgentBootID}, model.RunRetentionPolicy{}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: parentRoot.ID, Status: model.RunInterrupted, At: epoch.Add(time.Second), RecoveryAgentBootID: parentRoot.RecoveryAgentBootID}, model.RunRetentionPolicy{}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.core.JoinRunDriver(f.ctx, parentRoot.ID, parentRoot.RecoveryAgentBootID, "lost", model.RunRetentionPolicy{}); err != nil {
		t.Fatal(err)
	}
	// Manually force parent's LocalPhysicalJoined=true and unseal sub & parent to exercise SealRunResourceRecoveryWithPolicy propagating to parent!
	f.exec(t, `UPDATE runs SET resource_recovery_json=json_set(CAST(resource_recovery_json AS TEXT),'$.resources[0].localPhysicalJoined',json('true'),'$.resources[0].localJoined',json('false'),'$.joined',json('false')),retention_local_ok=0,retention_eligible=0 WHERE scope=? AND id=?`, scopeID, parentRoot.ID)
	f.exec(t, `UPDATE runs SET resource_recovery_json=json_set(CAST(resource_recovery_json AS TEXT),'$.joined',json('false')),retention_local_ok=0,retention_eligible=0 WHERE scope=? AND id=?`, scopeID, sub.ID)
	f.exec(t, `UPDATE core_data_usage SET retention_eligible_count=(SELECT COUNT(*) FROM runs WHERE scope=? AND retention_eligible=1) WHERE scope=?`, scopeID, scopeID)

	policy := model.RunRetentionPolicy{OlderThan: epoch.Add(time.Hour)}
	tr, err := f.core.SealRunResourceRecoveryWithPolicy(f.ctx, sub.ID, sub.RecoveryAgentBootID, policy)
	if err != nil {
		t.Fatalf("SealRunResourceRecoveryWithPolicy failed: %v", err)
	}
	if len(tr.Recovered) != 1 || tr.Recovered[0].ID != parentRoot.ID {
		t.Fatalf("expected parentRoot recovered, got %+v", tr.Recovered)
	}
	if !tr.Retention.EligibilityReleased || !tr.Retention.HasVictim {
		t.Fatalf("expected retention release on SealRunResourceRecoveryWithPolicy: %+v", tr.Retention)
	}
	for _, id := range []string{sub.ID, parentRoot.ID} {
		if l, e := queryRetentionFlags(t, f, scopeID, id); l != 1 || e != 1 {
			t.Fatalf("run %s not eligible after seal: (%d,%d)", id, l, e)
		}
	}
	// Replay must be idempotent with no duplicate recovery or eligibility release.
	replay, err := f.core.SealRunResourceRecoveryWithPolicy(f.ctx, sub.ID, sub.RecoveryAgentBootID, policy)
	if err != nil {
		t.Fatalf("replay SealRunResourceRecoveryWithPolicy failed: %v", err)
	}
	if len(replay.Recovered) != 0 || replay.Retention.EligibilityReleased {
		t.Fatalf("replay produced duplicate effects: %+v", replay)
	}
}

func TestTerminalLastProofWithdrawAndCompleteEffectSealAndReconcile(t *testing.T) {
	t.Run("withdraw-last-proof-on-terminal-root", func(t *testing.T) {
		f := openStore(t)
		scopeID := engine.ScopeID(f.scope)
		root := localRootRun("root", "boot-1")
		if _, _, err := f.core.CreateRun(f.ctx, root); err != nil {
			t.Fatal(err)
		}
		adm := model.RunResourceAdmission{ID: "cmd-1", NodeID: "n1", Kind: "command"}
		if err := f.core.AdmitRunResource(f.ctx, root.ID, root.RecoveryAgentBootID, adm); err != nil {
			t.Fatal(err)
		}
		if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: root.ID, Status: model.RunStopped, At: epoch, RecoveryAgentBootID: root.RecoveryAgentBootID}, model.RunRetentionPolicy{}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.core.JoinRunDriver(f.ctx, root.ID, root.RecoveryAgentBootID, "joined", model.RunRetentionPolicy{}); err != nil {
			t.Fatal(err)
		}
		if l, e := queryRetentionFlags(t, f, scopeID, root.ID); l != 0 || e != 0 {
			t.Fatalf("expected root unsealed before withdraw: (%d,%d)", l, e)
		}
		if err := f.core.WithdrawUnstartedRunResource(f.ctx, root.ID, root.RecoveryAgentBootID, adm); err != nil {
			t.Fatal(err)
		}
		state, found, err := f.core.GetRunResourceRecovery(f.ctx, root.ID)
		if err != nil || !found || !state.Joined {
			t.Fatalf("terminal root not sealed after last-proof withdraw: %+v %v %v", state, found, err)
		}
		if l, e := queryRetentionFlags(t, f, scopeID, root.ID); l != 1 || e != 1 {
			t.Fatalf("terminal root not eligible after last-proof withdraw: (%d,%d)", l, e)
		}
		if got := queryRetentionEligibleCount(t, f, scopeID); got != 1 {
			t.Fatalf("retention_eligible_count=%d, want 1", got)
		}
	})

	t.Run("complete-effect-last-proof-on-terminal-child", func(t *testing.T) {
		f := openStore(t)
		scopeID := engine.ScopeID(f.scope)
		root := localRootRun("root", "boot-1")
		if _, _, err := f.core.CreateRun(f.ctx, root); err != nil {
			t.Fatal(err)
		}
		child := childRun("child", root.ID, root.ID, 1)
		child.RecoveryAgentBootID = root.RecoveryAgentBootID
		if err := f.core.AdmitRunResource(f.ctx, root.ID, root.RecoveryAgentBootID,
			model.RunResourceAdmission{ID: child.ID, NodeID: child.CallNodeID, Kind: "local-call"}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := f.core.CreateRun(f.ctx, child); err != nil {
			t.Fatal(err)
		}
		if err := f.core.AdmitRunResource(f.ctx, child.ID, child.RecoveryAgentBootID,
			model.RunResourceAdmission{ID: "eff-1", NodeID: "n1", Kind: "uncovered-effect"}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: child.ID, Status: model.RunSucceeded, At: epoch, RecoveryAgentBootID: child.RecoveryAgentBootID}, model.RunRetentionPolicy{}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.core.JoinLocalRun(f.ctx, root.ID, child.CallNodeID, child.ID, root.RecoveryAgentBootID, model.RunRetentionPolicy{}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: root.ID, Status: model.RunSucceeded, At: epoch.Add(time.Second), RecoveryAgentBootID: root.RecoveryAgentBootID}, model.RunRetentionPolicy{}); err != nil {
			t.Fatal(err)
		}
		if _, err := f.core.JoinRunDriver(f.ctx, root.ID, root.RecoveryAgentBootID, "joined", model.RunRetentionPolicy{}); err != nil {
			t.Fatal(err)
		}
		if got := queryRetentionEligibleCount(t, f, scopeID); got != 0 {
			t.Fatalf("expected 0 eligible before effect completion, got %d", got)
		}
		if err := f.core.CompleteRunEffect(f.ctx, child.ID, child.RecoveryAgentBootID, "eff-1", "n1"); err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{child.ID, root.ID} {
			if l, e := queryRetentionFlags(t, f, scopeID, id); l != 1 || e != 1 {
				t.Fatalf("run %s not eligible after terminal effect completion: (%d,%d)", id, l, e)
			}
		}
		if got := queryRetentionEligibleCount(t, f, scopeID); got != 2 {
			t.Fatalf("retention_eligible_count=%d, want 2", got)
		}
	})

	t.Run("admit-local-call-rejects-existing-child-allows-replay", func(t *testing.T) {
		f := openStore(t)
		root := localRootRun("root", "boot-1")
		if _, _, err := f.core.CreateRun(f.ctx, root); err != nil {
			t.Fatal(err)
		}
		existing := newRun("already-exists")
		if _, _, err := f.core.CreateRun(f.ctx, existing); err != nil {
			t.Fatal(err)
		}
		if created, err := f.core.AdmitRunResourceOnce(f.ctx, root.ID, root.RecoveryAgentBootID,
			model.RunResourceAdmission{ID: existing.ID, NodeID: "call", Kind: "local-call"}); errCode(err) != "failed_precondition" || created {
			t.Fatalf("late local-call admission for existing run was not rejected: created=%v err=%v", created, err)
		}
		// Normal admit before child create, followed by idempotent replay AFTER child create, must still succeed!
		adm := model.RunResourceAdmission{ID: "child-ok", NodeID: "call", Kind: "local-call"}
		created, err := f.core.AdmitRunResourceOnce(f.ctx, root.ID, root.RecoveryAgentBootID, adm)
		if err != nil || !created {
			t.Fatalf("initial local-call admit failed: created=%v err=%v", created, err)
		}
		child := childRun("child-ok", root.ID, root.ID, 1)
		child.RecoveryAgentBootID = root.RecoveryAgentBootID
		if _, _, err := f.core.CreateRun(f.ctx, child); err != nil {
			t.Fatal(err)
		}
		created, err = f.core.AdmitRunResourceOnce(f.ctx, root.ID, root.RecoveryAgentBootID, adm)
		if err != nil || created {
			t.Fatalf("idempotent local-call replay after child creation failed: created=%v err=%v", created, err)
		}
	})
}

func TestReconcileRunRetentionBidirectionalDriftAndIdempotency(t *testing.T) {
	f := openStore(t)
	scopeID := engine.ScopeID(f.scope)
	otherScope := api.Scope{Namespace: f.scope.Namespace, User: "other-user", Workspace: "other-ws"}
	otherStore, err := coredata.New(f.db, otherScope)
	if err != nil {
		t.Fatal(err)
	}
	otherScopeID := engine.ScopeID(otherScope)

	// 1. Upward drift: finished joined root stuck at (0,0).
	rUp := localRootRun("up-root", "boot-1")
	if _, _, err := f.core.CreateRun(f.ctx, rUp); err != nil {
		t.Fatal(err)
	}
	if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: rUp.ID, Status: model.RunSucceeded, At: epoch, RecoveryAgentBootID: rUp.RecoveryAgentBootID}, model.RunRetentionPolicy{}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.core.JoinRunDriver(f.ctx, rUp.ID, rUp.RecoveryAgentBootID, "joined", model.RunRetentionPolicy{}); err != nil {
		t.Fatal(err)
	}

	// 2. Downward drift: finished unsealed root erroneously forced to (1,1) — would trip CHECK on two-step UPDATE!
	rDown := localRootRun("down-root", "boot-1")
	if _, _, err := f.core.CreateRun(f.ctx, rDown); err != nil {
		t.Fatal(err)
	}
	if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: rDown.ID, Status: model.RunSucceeded, At: epoch.Add(time.Second), RecoveryAgentBootID: rDown.RecoveryAgentBootID}, model.RunRetentionPolicy{}); err != nil {
		t.Fatal(err)
	}

	// 3. Protected by live root: finished child whose root is still open -> (1, 0).
	liveRoot := newRun("live-root")
	if _, _, err := f.core.CreateRun(f.ctx, liveRoot); err != nil {
		t.Fatal(err)
	}
	liveChild := childRun("live-child", liveRoot.ID, liveRoot.ID, 1)
	if _, _, err := f.core.CreateRun(f.ctx, liveChild); err != nil {
		t.Fatal(err)
	}
	if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: liveChild.ID, Status: model.RunSucceeded, At: epoch.Add(2 * time.Second)}, model.RunRetentionPolicy{}); err != nil {
		t.Fatal(err)
	}

	// 4. Protected by queued successor session: finished root in session s1 with queued successor s2 -> (1, 0).
	s1 := model.NewSession{ID: "sess-1", TargetID: "target-a", ExperimentResourceID: "exp", ExperimentCommitID: "c1", RunMode: "sim", At: epoch}
	if _, _, err := f.core.OpenSession(f.ctx, s1); err != nil {
		t.Fatal(err)
	}
	rSess := newRun("sess-run")
	rSess.TargetID = "target-a"
	rSess.SessionID = "sess-1"
	if _, _, err := f.core.CreateRun(f.ctx, rSess); err != nil {
		t.Fatal(err)
	}
	if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: rSess.ID, Status: model.RunSucceeded, At: epoch.Add(3 * time.Second)}, model.RunRetentionPolicy{}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.core.CloseSession(f.ctx, "sess-1", model.SessionClose{At: epoch.Add(4 * time.Second), Outcome: model.SessionStopped}, model.RunRetentionPolicy{}); err != nil {
		t.Fatal(err)
	}
	f.exec(t, `INSERT INTO sessions(scope,id,target_id,predecessor_session_id,experiment_resource_id,experiment_commit_id,run_mode,experiment_name,root_run_id,status,stop_intent_json,outcome,error_json,opened_at,closed_at,revision,bytes) VALUES(?,'sess-2','target-a','sess-1','exp','c1','sim','','','queued',x'','',x'',?,0,1,128)`, scopeID, epoch.Add(5*time.Second).UnixNano())
	f.exec(t, `UPDATE core_data_usage SET rows=rows+1,bytes=bytes+128 WHERE scope=?`, scopeID)

	// 5. Unrelated scope row stuck at (0,0) — must stay untouched by f.core.ReconcileRunRetention!
	rOther := newRun("other-run")
	if _, _, err := otherStore.CreateRun(f.ctx, rOther); err != nil {
		t.Fatal(err)
	}
	if _, err := otherStore.FinishRun(f.ctx, model.RunFinish{ID: rOther.ID, Status: model.RunSucceeded, At: epoch}, model.RunRetentionPolicy{}); err != nil {
		t.Fatal(err)
	}

	// Inject bidirectional drift in f.scope and drift in otherScope.
	f.exec(t, `UPDATE runs SET retention_local_ok=0,retention_eligible=0 WHERE scope=? AND id=?`, scopeID, rUp.ID)
	f.exec(t, `UPDATE runs SET retention_local_ok=1,retention_eligible=1 WHERE scope=? AND id=?`, scopeID, rDown.ID)
	f.exec(t, `UPDATE runs SET retention_local_ok=1,retention_eligible=1 WHERE scope=? AND id=?`, scopeID, liveChild.ID)
	f.exec(t, `UPDATE runs SET retention_local_ok=1,retention_eligible=1 WHERE scope=? AND id=?`, scopeID, rSess.ID)
	f.exec(t, `UPDATE core_data_usage SET retention_eligible_count=3 WHERE scope=?`, scopeID)
	f.exec(t, `UPDATE runs SET retention_local_ok=0,retention_eligible=0 WHERE scope=? AND id=?`, otherScopeID, rOther.ID)
	f.exec(t, `UPDATE core_data_usage SET retention_eligible_count=0 WHERE scope=?`, otherScopeID)

	// Dry-run must preview exact counts without mutating DB!
	preview, err := f.core.ReconcileRunRetention(f.ctx, true)
	if err != nil {
		t.Fatalf("dry-run ReconcileRunRetention failed: %v", err)
	}
	if !preview.DryRun || preview.EligibleBefore != 3 || preview.EligibleAfter != 1 ||
		preview.PromotedLocalOK != 1 || preview.DemotedLocalOK != 1 ||
		preview.PromotedEligible != 1 || preview.DemotedEligible != 3 || preview.ChangedRows != 4 {
		t.Fatalf("unexpected dry-run preview: %+v", preview)
	}
	if got := queryRetentionEligibleCount(t, f, scopeID); got != 3 {
		t.Fatalf("dry-run mutated core_data_usage: got %d", got)
	}

	// Apply must succeed without CHECK failure on downward (1,1)->(0,0)!
	applied, err := f.core.ReconcileRunRetention(f.ctx, false)
	if err != nil {
		t.Fatalf("apply ReconcileRunRetention failed: %v", err)
	}
	if applied.DryRun || applied.EligibleBefore != 3 || applied.EligibleAfter != 1 ||
		applied.PromotedLocalOK != 1 || applied.DemotedLocalOK != 1 ||
		applied.PromotedEligible != 1 || applied.DemotedEligible != 3 || applied.ChangedRows != 4 {
		t.Fatalf("unexpected apply result: %+v", applied)
	}
	if l, e := queryRetentionFlags(t, f, scopeID, rUp.ID); l != 1 || e != 1 {
		t.Fatalf("rUp=(%d,%d), want (1,1)", l, e)
	}
	if l, e := queryRetentionFlags(t, f, scopeID, rDown.ID); l != 0 || e != 0 {
		t.Fatalf("rDown=(%d,%d), want (0,0)", l, e)
	}
	if l, e := queryRetentionFlags(t, f, scopeID, liveChild.ID); l != 1 || e != 0 {
		t.Fatalf("liveChild=(%d,%d), want (1,0)", l, e)
	}
	if l, e := queryRetentionFlags(t, f, scopeID, rSess.ID); l != 1 || e != 0 {
		t.Fatalf("rSess=(%d,%d), want (1,0)", l, e)
	}
	if got := queryRetentionEligibleCount(t, f, scopeID); got != 1 {
		t.Fatalf("retention_eligible_count=%d, want 1", got)
	}
	// Unrelated scope MUST remain untouched!
	if l, e := queryRetentionFlags(t, f, otherScopeID, rOther.ID); l != 0 || e != 0 {
		t.Fatalf("unrelated scope was modified: (%d,%d)", l, e)
	}

	// Second pass MUST be strictly idempotent (0 changes).
	second, err := f.core.ReconcileRunRetention(f.ctx, false)
	if err != nil {
		t.Fatalf("second pass failed: %v", err)
	}
	if second.ChangedRows != 0 || second.EligibleBefore != 1 || second.EligibleAfter != 1 {
		t.Fatalf("second pass was not idempotent: %+v", second)
	}

	// Corrupt '{}' JSON MUST be rejected with data_loss before updating any row!
	f.exec(t, `UPDATE runs SET resource_recovery_json=CAST('{}' AS BLOB) WHERE scope=? AND id=?`, scopeID, rUp.ID)
	if _, err := f.core.ReconcileRunRetention(f.ctx, true); errCode(err) != "data_loss" {
		t.Fatalf("expected data_loss on corrupt '{}' recovery JSON (dry-run), got %v", err)
	}
	if _, err := f.core.ReconcileRunRetention(f.ctx, false); errCode(err) != "data_loss" {
		t.Fatalf("expected data_loss on corrupt '{}' recovery JSON (apply), got %v", err)
	}
}

func TestRunResourceCausalBatchAdmitAndJoin(t *testing.T) {
	f := openStore(t)
	scopeID := engine.ScopeID(f.scope)
	root := localRootRun("root", "boot-batch")
	if _, _, err := f.core.CreateRun(f.ctx, root); err != nil {
		t.Fatal(err)
	}

	// Pre-admit one member to test mixed replay + new creation in one batch.
	a1 := model.RunResourceAdmission{ID: "p1", NodeID: "n1", Kind: "process"}
	a2 := model.RunResourceAdmission{ID: "p2", NodeID: "n2", Kind: "command"}
	a3 := model.RunResourceAdmission{ID: "p3", NodeID: "n3", Kind: "command"}
	if created, err := f.core.AdmitRunResourceOnce(f.ctx, root.ID, root.RecoveryAgentBootID, a1); err != nil || !created {
		t.Fatalf("pre-admit failed: %v %v", created, err)
	}

	// Duplicate ID within one batch is refused before TX.
	if _, err := f.core.AdmitRunResourcesBatch(f.ctx, root.ID, root.RecoveryAgentBootID, []model.RunResourceAdmission{a2, a2}); errCode(err) != "invalid_argument" {
		t.Fatalf("duplicate batch ID not refused: %v", err)
	}

	// Conflicting member aborts entire batch atomically (a2 must NOT be committed!).
	conflict := model.RunResourceAdmission{ID: "p1", NodeID: "other-node", Kind: "process"}
	if _, err := f.core.AdmitRunResourcesBatch(f.ctx, root.ID, root.RecoveryAgentBootID, []model.RunResourceAdmission{a2, conflict}); errCode(err) != "failed_precondition" {
		t.Fatalf("conflicting batch did not fail: %v", err)
	}
	state, _, err := f.core.GetRunResourceRecovery(f.ctx, root.ID)
	if err != nil || len(state.Resources) != 1 {
		t.Fatalf("conflicting batch leaked partial admission: %+v %v", state.Resources, err)
	}

	// Valid batch returns exact per-member created/replayed flags in one TX.
	created, err := f.core.AdmitRunResourcesBatch(f.ctx, root.ID, root.RecoveryAgentBootID, []model.RunResourceAdmission{a1, a2, a3})
	if err != nil {
		t.Fatalf("AdmitRunResourcesBatch failed: %v", err)
	}
	if len(created) != 3 || created[0] || !created[1] || !created[2] {
		t.Fatalf("unexpected created flags: %v, want [false true true]", created)
	}

	// Simulate partial-dispatch cancellation: p3 was newly created and never started -> withdraw only p3!
	if err := f.core.WithdrawUnstartedRunResource(f.ctx, root.ID, root.RecoveryAgentBootID, a3); err != nil {
		t.Fatalf("withdraw newly created unstarted member failed: %v", err)
	}

	// Finish root and join driver, leaving p1 and p2 awaiting physical exit proofs.
	if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: root.ID, Status: model.RunSucceeded, At: epoch, RecoveryAgentBootID: root.RecoveryAgentBootID}, model.RunRetentionPolicy{}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.core.JoinRunDriver(f.ctx, root.ID, root.RecoveryAgentBootID, "joined", model.RunRetentionPolicy{}); err != nil {
		t.Fatal(err)
	}

	j1 := model.RunResourceJoin{RunID: root.ID, NodeID: "n1", ResourceID: "p1", Kind: "process", AgentBootID: root.RecoveryAgentBootID,
		Incarnation: "inc-1", HostBootID: "host-1", PID: 101, PGID: 101, StartTicks: 11, OwnerPID: 1, OwnerStartTicks: 1}
	j2 := model.RunResourceJoin{RunID: root.ID, NodeID: "n2", ResourceID: "p2", Kind: "command", AgentBootID: root.RecoveryAgentBootID,
		Incarnation: "inc-2", HostBootID: "host-1", PID: 102, PGID: 102, StartTicks: 12, OwnerPID: 1, OwnerStartTicks: 1}

	// Cross-run join batch must be refused upfront.
	badRun := j2
	badRun.RunID = "other-run"
	if _, err := f.core.JoinRunResourcesBatch(f.ctx, []model.RunResourceJoin{j1, badRun}, model.RunRetentionPolicy{}); errCode(err) != "invalid_argument" {
		t.Fatalf("cross-run join batch not refused: %v", err)
	}

	// Missing member in join batch must fail atomically (j1 must NOT be persisted!).
	missing := j2
	missing.ResourceID = "does-not-exist"
	if _, err := f.core.JoinRunResourcesBatch(f.ctx, []model.RunResourceJoin{j1, missing}, model.RunRetentionPolicy{}); errCode(err) != "failed_precondition" {
		t.Fatalf("missing member join batch did not fail: %v", err)
	}
	state, _, err = f.core.GetRunResourceRecovery(f.ctx, root.ID)
	if err != nil || state.Resources[0].Join != nil {
		t.Fatalf("failed join batch leaked partial join: %+v %v", state.Resources, err)
	}

	// Valid atomic JoinRunResourcesBatch joins both, seals root, and releases retention in one TX!
	tr, err := f.core.JoinRunResourcesBatch(f.ctx, []model.RunResourceJoin{j1, j2}, model.RunRetentionPolicy{OlderThan: epoch.Add(time.Hour)})
	if err != nil {
		t.Fatalf("JoinRunResourcesBatch failed: %v", err)
	}
	if !tr.Retention.EligibilityReleased || !tr.Retention.HasVictim {
		t.Fatalf("expected retention release on JoinRunResourcesBatch: %+v", tr.Retention)
	}
	if l, e := queryRetentionFlags(t, f, scopeID, root.ID); l != 1 || e != 1 {
		t.Fatalf("root flags=(%d,%d), want (1,1)", l, e)
	}
	if got := queryRetentionEligibleCount(t, f, scopeID); got != 1 {
		t.Fatalf("retention_eligible_count=%d, want 1", got)
	}
	// Exact idempotent replay succeeds cleanly.
	if _, err := f.core.JoinRunResourcesBatch(f.ctx, []model.RunResourceJoin{j1, j2}, model.RunRetentionPolicy{}); err != nil {
		t.Fatalf("idempotent JoinRunResourcesBatch replay failed: %v", err)
	}
}

func TestListRecordingsIncludeMetadataOptIn(t *testing.T) {
	f := openStore(t)
	run := newRun("rec-run")
	if _, _, err := f.core.CreateRun(f.ctx, run); err != nil {
		t.Fatal(err)
	}
	meta := json.RawMessage(`{"parts":[{"path":"/tmp/a.bag","size":123}],"timeSource":"wall"}`)
	if _, _, err := f.core.AddRecording(f.ctx, model.NewRecording{
		ID:       "rec-1",
		RunID:    run.ID,
		Kind:     "rosbag-set",
		Path:     "/tmp/Data",
		Metadata: meta,
		At:       epoch,
	}); err != nil {
		t.Fatal(err)
	}
	summaryPage, err := f.core.ListRecordings(f.ctx, model.RecordingFilter{Kind: "rosbag-set"})
	if err != nil || len(summaryPage.Recordings) != 1 {
		t.Fatalf("default ListRecordings failed: %+v %v", summaryPage, err)
	}
	if len(summaryPage.Recordings[0].Metadata) != 0 {
		t.Fatalf("default ListRecordings unexpectedly returned metadata: %s", summaryPage.Recordings[0].Metadata)
	}
	fullPage, err := f.core.ListRecordings(f.ctx, model.RecordingFilter{Kind: "rosbag-set", IncludeMetadata: true})
	if err != nil || len(fullPage.Recordings) != 1 {
		t.Fatalf("IncludeMetadata ListRecordings failed: %+v %v", fullPage, err)
	}
	if string(fullPage.Recordings[0].Metadata) != string(meta) {
		t.Fatalf("IncludeMetadata mismatch: got %s, want %s", fullPage.Recordings[0].Metadata, meta)
	}
}

// Finding #1 (CRITICAL): Non-canonical field spelling ("LocalDriver") and
// duplicate keys in resource_recovery_json must be rejected with data_loss by
// BOTH ReconcileRunRetention and PruneRuns, with zero updates and zero deletions.
func TestReconcileAndPruneRejectNonCanonicalCaseAndDuplicateRecoveryJSON(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{
			name: "noncanonical-case-LocalDriver",
			raw:  `{"agentBootId":"boot-1","LocalDriver":"pending","joined":false,"resources":[]}`,
		},
		{
			name: "duplicate-key-localDriver",
			raw:  `{"agentBootId":"boot-1","localDriver":"pending","localDriver":"","joined":false,"resources":[]}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := openStore(t)
			scopeID := engine.ScopeID(f.scope)
			root := localRootRun("root-case", "boot-1")
			if _, _, err := f.core.CreateRun(f.ctx, root); err != nil {
				t.Fatal(err)
			}
			if _, err := f.core.FinishRun(f.ctx, model.RunFinish{ID: root.ID, Status: model.RunSucceeded, At: epoch, RecoveryAgentBootID: root.RecoveryAgentBootID}, model.RunRetentionPolicy{}); err != nil {
				t.Fatal(err)
			}
			f.exec(t, `UPDATE runs SET resource_recovery_json=CAST(? AS BLOB),retention_local_ok=0,retention_eligible=0 WHERE scope=? AND id=?`, tc.raw, scopeID, root.ID)
			if _, err := f.core.ReconcileRunRetention(f.ctx, true); errCode(err) != "data_loss" {
				t.Fatalf("expected data_loss on dry-run reconcile, got %v", err)
			}
			if _, err := f.core.ReconcileRunRetention(f.ctx, false); errCode(err) != "data_loss" {
				t.Fatalf("expected data_loss on apply reconcile, got %v", err)
			}
			if l, e := queryRetentionFlags(t, f, scopeID, root.ID); l != 0 || e != 0 {
				t.Fatalf("reconcile mutated flags on corrupt JSON: (%d,%d)", l, e)
			}
			// Even if retention flags were erroneously forced to (1,1), PruneRuns
			// must reject the corrupt JSON with data_loss and delete zero rows.
			f.exec(t, `UPDATE runs SET retention_local_ok=1,retention_eligible=1 WHERE scope=? AND id=?`, scopeID, root.ID)
			f.exec(t, `UPDATE core_data_usage SET retention_eligible_count=1 WHERE scope=?`, scopeID)
			if pruned, err := f.core.PruneRuns(f.ctx, model.RunRetention{OlderThan: epoch.Add(time.Hour), Limit: 10}); errCode(err) != "data_loss" || pruned.Deleted != 0 {
				t.Fatalf("expected PruneRuns data_loss with 0 deleted, got %+v %v", pruned, err)
			}
			if got, err := f.core.GetRun(f.ctx, root.ID); err != nil || got.ID != root.ID {
				t.Fatalf("protected run was deleted despite corrupt recovery JSON: %+v %v", got, err)
			}
		})
	}
}

// Finding #4: Batch admit and join bound input lengths and copy caller-owned
// slices via WriteWithInput/Own so post-cancel slice reuse cannot race.
func TestBatchAdmitAndJoinOwnCallerSlicesAcrossCancellation(t *testing.T) {
	f := openStore(t)
	root := localRootRun("root-own", "boot-own")
	if _, _, err := f.core.CreateRun(f.ctx, root); err != nil {
		t.Fatal(err)
	}
	tooManyAdmits := make([]model.RunResourceAdmission, model.MaxPageSize+1)
	if _, err := f.core.AdmitRunResourcesBatch(f.ctx, root.ID, root.RecoveryAgentBootID, tooManyAdmits); errCode(err) != "invalid_argument" {
		t.Fatalf("expected invalid_argument for oversized admission batch, got %v", err)
	}
	tooManyJoins := make([]model.RunResourceJoin, model.MaxPageSize+1)
	if _, err := f.core.JoinRunResourcesBatch(f.ctx, tooManyJoins, model.RunRetentionPolicy{}); errCode(err) != "invalid_argument" {
		t.Fatalf("expected invalid_argument for oversized join batch, got %v", err)
	}

	// Race cancellation + immediate caller buffer mutation under -race.
	for i := 0; i < 6; i++ {
		holdReady := make(chan struct{})
		releaseHold := make(chan struct{})
		holdDone := make(chan error, 1)
		go func() {
			holdDone <- f.db.Write(f.ctx, engine.Durable, func(ctx context.Context, tx *sql.Tx) error {
				close(holdReady)
				<-releaseHold
				return nil
			})
		}()
		<-holdReady

		admits := []model.RunResourceAdmission{{ID: fmt.Sprintf("r-%d", i), NodeID: "n1", Kind: "process"}}
		cctx, cancel := context.WithTimeout(f.ctx, 15*time.Millisecond)
		callDone := make(chan error, 1)
		go func() {
			_, err := f.core.AdmitRunResourcesBatch(cctx, root.ID, root.RecoveryAgentBootID, admits)
			callDone <- err
		}()
		time.Sleep(10 * time.Millisecond)
		close(releaseHold)
		<-callDone
		cancel()
		// Immediately mutate caller's slice after return: under -race this must
		// never race with the writer callback!
		admits[0] = model.RunResourceAdmission{ID: "mutated-after-return", NodeID: "bad", Kind: "invalid"}
		if err := <-holdDone; err != nil {
			t.Fatal(err)
		}
	}
	state, _, err := f.core.GetRunResourceRecovery(f.ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range state.Resources {
		if r.ID == "mutated-after-return" {
			t.Fatalf("mutated caller slice leaked into durable storage: %+v", state.Resources)
		}
	}
}

// Finding #19: IncludeMetadata list reads bound cumulative response bytes at
// MaxResponseBytes and return a continuation cursor without skipping or
// duplicating rows.
func TestListRecordingsIncludeMetadataRespectsResponseBudget(t *testing.T) {
	f := openStore(t)
	run := newRun("rec-budget-run")
	if _, _, err := f.core.CreateRun(f.ctx, run); err != nil {
		t.Fatal(err)
	}
	const total = 70
	pad := make([]byte, 240<<10)
	for i := range pad {
		pad[i] = 'a'
	}
	meta := json.RawMessage(`{"blob":"` + string(pad) + `"}`)
	for i := 0; i < total; i++ {
		if _, _, err := f.core.AddRecording(f.ctx, model.NewRecording{
			ID:       fmt.Sprintf("big-rec-%03d", i),
			RunID:    run.ID,
			Kind:     "rosbag-set",
			Path:     fmt.Sprintf("/tmp/Data/%03d", i),
			Metadata: meta,
			At:       epoch.Add(time.Duration(i) * time.Second),
		}); err != nil {
			t.Fatalf("AddRecording %d: %v", i, err)
		}
	}
	seen := map[string]bool{}
	pages := 0
	cursor := ""
	for {
		page, err := f.core.ListRecordings(f.ctx, model.RecordingFilter{
			Kind:            "rosbag-set",
			Limit:           model.MaxPageSize,
			Cursor:          cursor,
			IncludeMetadata: true,
		})
		if err != nil {
			t.Fatalf("ListRecordings page %d: %v", pages, err)
		}
		pages++
		pageBytes := 0
		for _, rec := range page.Recordings {
			if seen[rec.ID] {
				t.Fatalf("duplicate recording across pages: %s", rec.ID)
			}
			seen[rec.ID] = true
			pageBytes += len(rec.Metadata)
		}
		if pageBytes > model.MaxResponseBytes {
			t.Fatalf("page %d exceeded MaxResponseBytes: %d > %d", pages, pageBytes, model.MaxResponseBytes)
		}
		if page.Next == "" {
			break
		}
		cursor = page.Next
	}
	if pages < 2 {
		t.Fatalf("expected >16 MiB total metadata to paginate across >=2 pages, got %d page(s)", pages)
	}
	if len(seen) != total {
		t.Fatalf("expected all %d recordings across pages, got %d", total, len(seen))
	}
}
