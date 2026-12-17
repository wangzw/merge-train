package train

import "context"

type postCommitHooks struct {
	arb *arbiter
	act *actionExecutor
}

// SegmentsVoided releases the arbiter reservations held by the voided segments.
func (h *postCommitHooks) SegmentsVoided(ctx context.Context, target string, segmentIDs []int64) error {
	if h == nil || h.arb == nil {
		return nil
	}
	for _, id := range segmentIDs {
		h.arb.Release(target, int(id))
	}
	return nil
}

// SegmentLanded releases the arbiter reservation held by a landed segment and wakes cleanup actions.
func (h *postCommitHooks) SegmentLanded(ctx context.Context, target string, segmentID int64) error {
	if h == nil {
		return nil
	}
	if h.arb != nil {
		h.arb.Release(target, int(segmentID))
	}
	if h.act != nil {
		h.act.Kick()
	}
	return nil
}

// PendingActions wakes the action executor for actions persisted by the committed transaction.
func (h *postCommitHooks) PendingActions(ctx context.Context, target string, actionIDs []int64) error {
	if h == nil || h.act == nil {
		return nil
	}
	if logger := h.act.logger; logger != nil && len(actionIDs) > 0 {
		logger.Debug("train pending actions enqueued", "target", target, "action_ids", actionIDs)
	}
	h.act.Kick()
	return nil
}

// CleanupTargetMissing releases every reservation and runtime entry owned by the missing target.
func (h *postCommitHooks) CleanupTargetMissing(ctx context.Context, a *targetActor, st *tickState, outcome voidOutcome) error {
	if h == nil {
		return nil
	}
	target := ""
	if a != nil {
		target = a.target
	}
	if target == "" && st != nil {
		target = st.Target.Target
	}
	if target == "" {
		return nil
	}
	if h.arb != nil {
		h.arb.cleanupTarget(target)
	}
	return nil
}

func (a *arbiter) cleanupTarget(target string) {
	if a == nil || target == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for key := range a.reservations {
		if key.Target == target {
			delete(a.reservations, key)
		}
	}
	for key := range a.segments {
		if key.Target == target {
			delete(a.segments, key)
		}
	}
	for key := range a.conflicts {
		if key.Target == target {
			delete(a.conflicts, key)
		}
	}
	if len(a.queue) > 0 {
		kept := a.queue[:0]
		for _, candidate := range a.queue {
			if candidate.Target == target {
				continue
			}
			kept = append(kept, candidate)
		}
		a.queue = kept
	}
	delete(a.demandHistory, target)
}

func voidTargetAfterCommit(ctx context.Context, s *Service, target string, outcome voidOutcome) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return s.runVoidHooks(ctx, target, outcome)
}
