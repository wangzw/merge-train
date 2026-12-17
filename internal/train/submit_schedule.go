package train

import (
	"context"
	"errors"
)

const submitScheduleFailedLog = "train schedule after submission failed"

// queueSchedule queues one resource scheduling pass on the target actor after a
// segment is accepted. It never blocks and reports delivery failures only in logs.
func (s *Service) queueSchedule(ctx context.Context, a *targetActor, segmentID int64) {
	if s == nil || a == nil {
		return
	}
	s.mu.Lock()
	active := s.started && !s.stopping
	s.mu.Unlock()
	if !active {
		return
	}
	target := a.target
	err := a.submit(func() error {
		s.mu.Lock()
		stopping := s.stopping
		arb := s.arb
		act := s.act
		s.mu.Unlock()
		if stopping {
			return nil
		}
		if err := stageSchedule(ctx, s, arb, act, a, nil, s.clockNow()); err != nil {
			s.logWarn(submitScheduleFailedLog, "target", target, "segment_id", segmentID, "error", err)
		}
		return nil
	})
	if errors.Is(err, errActorMailboxFull) {
		s.logWarn(submitScheduleFailedLog, "target", target, "segment_id", segmentID, "error", err)
	}
}
