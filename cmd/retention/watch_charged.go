package retention

import (
	"context"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/site/nexusphp"
)

// A charged task has already reserved its complete contents. Exhausting the
// admission allowance does not by itself make that existing commitment unsafe.
func guardChargedWatch(ctx context.Context, ci client.Client, account *nexusphp.IloliRetentionSnapshot, all []*client.Torrent, live map[string]*client.Torrent, s *watchState, o watchOptions) {
	hasCharged := false
	for _, w := range s.Tasks {
		hasCharged = hasCharged || w.Charged
	}
	if !hasCharged {
		s.ChargedPolicy = nil
		return
	}
	policy := chargedBudgetReport{Hold: "charged_policy_missing"}
	var err error
	if o.Charged.AllowCharged {
		policy, err = evaluateChargedBudget(snapshot{Account: account, Torrents: all}, o.Charged)
	}
	s.ChargedPolicy = &policy
	if err == nil && policy.Hold == "" {
		return
	}
	reason := "charged_budget_unsafe"
	if !o.Charged.AllowCharged {
		reason = "charged_policy_missing"
	}
	var protectionCancel context.CancelFunc
	for id, w := range s.Tasks {
		t := live[id]
		if !w.Charged || !w.ProtectionOK || w.Paused || t == nil || t.IsComplete() || t.State == "paused" {
			continue
		}
		if o.Apply && protectionCancel == nil {
			// Reserve one bounded context for actual protection, even when the
			// observation deadline expires during the pause or its readback.
			// This cannot authorize additions or resume a task.
			var protectionContext context.Context
			protectionContext, protectionCancel = context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
			defer protectionCancel()
			if contextual, ok := ci.(interface{ SetContext(context.Context) }); ok {
				contextual.SetContext(protectionContext)
				defer contextual.SetContext(ctx)
			}
			ctx = protectionContext
		}
		s.Issues = append(s.Issues, id+":"+reason)
		if pauseErr := guardWatchTask(ctx, ci, w, reason, o.Apply); pauseErr != nil {
			s.Issues = append(s.Issues, id+":pause_unverified")
			continue
		}
		action := "would_pause:"
		if o.Apply {
			action = "pause_verified:"
		}
		s.Actions = append(s.Actions, action+id+":"+reason)
	}
}
