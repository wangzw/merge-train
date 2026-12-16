package train

import (
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/github"
)

var l0BaseTime = time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)

func l0PtrInt(value int) *int {
	copied := value
	return &copied
}

func l0Snapshot(selfHosted map[string]runnerCapacity, hostedInProgress int, max *int, conflicts map[string]bool) capacitySnapshot {
	if conflicts == nil {
		conflicts = map[string]bool{}
	}
	return capacitySnapshot{
		SelfHosted:        selfHosted,
		HostedInProgress:  hostedInProgress,
		MaxConcurrentJobs: max,
		PoolConflicts:     conflicts,
	}
}

func l0IntPtrEqual(left, right *int) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

func l0IntValue(value *int) any {
	if value == nil {
		return nil
	}
	return *value
}

func l0RequireResource(t *testing.T, got, want ResourceSnapshot) {
	t.Helper()
	if got.Online != want.Online || got.Busy != want.Busy || got.Pending != want.Pending ||
		!l0IntPtrEqual(got.Available, want.Available) ||
		!l0IntPtrEqual(got.MaxConcurrentJobs, want.MaxConcurrentJobs) ||
		!l0IntPtrEqual(got.InProgress, want.InProgress) {
		t.Fatalf("resource = {online:%d busy:%d pending:%d available:%v max:%v in_progress:%v}, want {online:%d busy:%d pending:%d available:%v max:%v in_progress:%v}",
			got.Online, got.Busy, got.Pending, l0IntValue(got.Available), l0IntValue(got.MaxConcurrentJobs), l0IntValue(got.InProgress),
			want.Online, want.Busy, want.Pending, l0IntValue(want.Available), l0IntValue(want.MaxConcurrentJobs), l0IntValue(want.InProgress))
	}
}

func l0RequireView(t *testing.T, got, want map[string]ResourceSnapshot) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("ResourceView() pools = %v, want %v", got, want)
	}
	for pool, wantSnap := range want {
		gotSnap, ok := got[pool]
		if !ok {
			t.Fatalf("ResourceView() missing pool %q; got %v", pool, got)
		}
		l0RequireResource(t, gotSnap, wantSnap)
	}
}

func l0RequireResourceInvariants(t *testing.T, view map[string]ResourceSnapshot) {
	t.Helper()
	for pool, snap := range view {
		if pool == arbiterHostedPool {
			if snap.MaxConcurrentJobs == nil {
				if snap.Available != nil {
					t.Fatalf("hosted unlimited available = %v, want nil", l0IntValue(snap.Available))
				}
				continue
			}
			if snap.InProgress == nil || snap.Available == nil {
				t.Fatalf("hosted limited snapshot missing in_progress/available: %+v", snap)
			}
			want := *snap.MaxConcurrentJobs - *snap.InProgress - snap.Pending
			if *snap.Available != want {
				t.Fatalf("hosted available = %d, want max(%d)-in_progress(%d)-pending(%d)=%d", *snap.Available, *snap.MaxConcurrentJobs, *snap.InProgress, snap.Pending, want)
			}
			continue
		}
		if snap.Available == nil {
			t.Fatalf("self-hosted pool %q available = nil", pool)
		}
		want := snap.Online - snap.Busy - snap.Pending
		if *snap.Available != want {
			t.Fatalf("self-hosted pool %q available = %d, want online(%d)-busy(%d)-pending(%d)=%d", pool, *snap.Available, snap.Online, snap.Busy, snap.Pending, want)
		}
	}
}

func l0ReadReservation(a *arbiter, target string, segmentID int, pool string) (arbiterReservation, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	reservation, ok := a.reservations[arbiterReservationKey{Target: target, SegmentID: segmentID, Pool: pool}]
	if !ok {
		return arbiterReservation{}, false
	}
	return *reservation, true
}

func l0ReservationCount(a *arbiter) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.reservations)
}

type l0WantAdmission struct {
	target    string
	segmentID int
	granted   bool
	detail    string
	pools     map[string]int
}

func l0RequireAdmission(t *testing.T, got admission, want l0WantAdmission) {
	t.Helper()
	if got.Target != want.target || got.SegmentID != want.segmentID || got.Granted != want.granted ||
		got.BlockedDetail != want.detail || !reflect.DeepEqual(got.Pools, want.pools) {
		t.Fatalf("admission = {target:%q segment:%d granted:%v detail:%q pools:%v}, want {target:%q segment:%d granted:%v detail:%q pools:%v}",
			got.Target, got.SegmentID, got.Granted, got.BlockedDetail, got.Pools,
			want.target, want.segmentID, want.granted, want.detail, want.pools)
	}
}

func l0ExpectedReservationsFromAdmissions(admissions []l0WantAdmission) int {
	count := 0
	for _, adm := range admissions {
		if !adm.granted {
			continue
		}
		for _, demand := range adm.pools {
			if demand > 0 {
				count++
			}
		}
	}
	return count
}

type l0WantReservation struct {
	target    string
	segmentID int
	pool      string
	exists    bool
	state     string
	demand    int
	runID     int64
}

func l0RequireReservations(t *testing.T, a *arbiter, wants []l0WantReservation) {
	t.Helper()
	expectedCount := 0
	for _, want := range wants {
		if want.exists {
			expectedCount++
		}
		got, ok := l0ReadReservation(a, want.target, want.segmentID, want.pool)
		if ok != want.exists {
			t.Fatalf("reservation %s/%d/%s exists = %v, want %v", want.target, want.segmentID, want.pool, ok, want.exists)
		}
		if !ok {
			continue
		}
		if got.State != want.state || got.Demand != want.demand || got.RunID != want.runID {
			t.Fatalf("reservation %s/%d/%s = {state:%q demand:%d run_id:%d}, want {state:%q demand:%d run_id:%d}",
				want.target, want.segmentID, want.pool, got.State, got.Demand, got.RunID, want.state, want.demand, want.runID)
		}
	}
	if got := l0ReservationCount(a); got != expectedCount {
		t.Fatalf("reservation count = %d, want %d", got, expectedCount)
	}
}

// TestL0ResourceAvailability checks self-hosted and hosted availability formulas and admission boundaries.
func TestL0ResourceAvailability(t *testing.T) {
	cases := []struct {
		name          string
		labels        []string
		configuredMax *int
		snapshot      capacitySnapshot
		candidate     segmentCandidate
		wantAdmission l0WantAdmission
		wantView      map[string]ResourceSnapshot
	}{
		{
			name:          "self-hosted subtracts pending",
			labels:        []string{"linux"},
			snapshot:      l0Snapshot(map[string]runnerCapacity{"linux": {Online: 4, Busy: 1}}, 0, nil, nil),
			candidate:     segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"linux": 2}},
			wantAdmission: l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{"linux": 2}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 4, Busy: 1, Pending: 2, Available: l0PtrInt(1)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
		},
		{
			name:          "self-hosted exact boundary",
			labels:        []string{"linux"},
			snapshot:      l0Snapshot(map[string]runnerCapacity{"linux": {Online: 4, Busy: 1}}, 0, nil, nil),
			candidate:     segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"linux": 3}},
			wantAdmission: l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{"linux": 3}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 4, Busy: 1, Pending: 3, Available: l0PtrInt(0)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
		},
		{
			name:          "self-hosted over capacity",
			labels:        []string{"linux"},
			snapshot:      l0Snapshot(map[string]runnerCapacity{"linux": {Online: 4, Busy: 1}}, 0, nil, nil),
			candidate:     segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"linux": 4}},
			wantAdmission: l0WantAdmission{target: "main", segmentID: 1, granted: false, detail: "pool=linux demand=4 available=3", pools: map[string]int{"linux": 4}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 4, Busy: 1, Pending: 0, Available: l0PtrInt(3)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
		},
		{
			name:          "self-hosted overcommitted snapshot",
			labels:        []string{"linux"},
			snapshot:      l0Snapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 3}}, 0, nil, nil),
			candidate:     segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"linux": 1}},
			wantAdmission: l0WantAdmission{target: "main", segmentID: 1, granted: false, detail: "pool=linux demand=1 available=-1", pools: map[string]int{"linux": 1}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 2, Busy: 3, Pending: 0, Available: l0PtrInt(-1)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
		},
		{
			name:          "self-hosted zero demand boundary",
			labels:        []string{"linux"},
			snapshot:      l0Snapshot(map[string]runnerCapacity{"linux": {Online: 4, Busy: 1}}, 0, nil, nil),
			candidate:     segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"linux": 0}},
			wantAdmission: l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{"linux": 0}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 4, Busy: 1, Pending: 0, Available: l0PtrInt(3)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
		},
		{
			name:          "hosted exact boundary",
			snapshot:      l0Snapshot(nil, 2, l0PtrInt(5), nil),
			candidate:     segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"hosted": 3}},
			wantAdmission: l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{"hosted": 3}},
			wantView: map[string]ResourceSnapshot{
				arbiterHostedPool: {Pending: 3, Available: l0PtrInt(0), MaxConcurrentJobs: l0PtrInt(5), InProgress: l0PtrInt(2)},
			},
		},
		{
			name:          "hosted over limit",
			snapshot:      l0Snapshot(nil, 2, l0PtrInt(5), nil),
			candidate:     segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"hosted": 4}},
			wantAdmission: l0WantAdmission{target: "main", segmentID: 1, granted: false, detail: "pool=hosted demand=4 available=3", pools: map[string]int{"hosted": 4}},
			wantView: map[string]ResourceSnapshot{
				arbiterHostedPool: {Pending: 0, Available: l0PtrInt(3), MaxConcurrentJobs: l0PtrInt(5), InProgress: l0PtrInt(2)},
			},
		},
		{
			name:          "hosted unlimited",
			snapshot:      l0Snapshot(nil, 4, nil, nil),
			candidate:     segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"hosted": 10}},
			wantAdmission: l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{"hosted": 10}},
			wantView: map[string]ResourceSnapshot{
				arbiterHostedPool: {Pending: 10, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(4)},
			},
		},
		{
			name:          "configured max survives snapshot without max",
			configuredMax: l0PtrInt(3),
			snapshot:      l0Snapshot(nil, 1, nil, nil),
			candidate:     segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"hosted": 1}},
			wantAdmission: l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{"hosted": 1}},
			wantView: map[string]ResourceSnapshot{
				arbiterHostedPool: {Pending: 1, Available: l0PtrInt(1), MaxConcurrentJobs: l0PtrInt(3), InProgress: l0PtrInt(1)},
			},
		},
		{
			name:          "snapshot max overrides configured",
			configuredMax: l0PtrInt(5),
			snapshot:      l0Snapshot(nil, 1, l0PtrInt(2), nil),
			candidate:     segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"hosted": 1}},
			wantAdmission: l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{"hosted": 1}},
			wantView: map[string]ResourceSnapshot{
				arbiterHostedPool: {Pending: 1, Available: l0PtrInt(0), MaxConcurrentJobs: l0PtrInt(2), InProgress: l0PtrInt(1)},
			},
		},
		{
			name:          "multiple pools all fit",
			labels:        []string{"linux"},
			configuredMax: l0PtrInt(4),
			snapshot:      l0Snapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}}, 1, l0PtrInt(4), nil),
			candidate:     segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"linux": 1, "hosted": 2}},
			wantAdmission: l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{"linux": 1, "hosted": 2}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 2, Busy: 0, Pending: 1, Available: l0PtrInt(1)},
				arbiterHostedPool: {Pending: 2, Available: l0PtrInt(1), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(1)},
			},
		},
		{
			name:          "multiple pools one short reserves none",
			labels:        []string{"linux"},
			configuredMax: l0PtrInt(4),
			snapshot:      l0Snapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}}, 0, l0PtrInt(4), nil),
			candidate:     segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"linux": 5, "hosted": 1}},
			wantAdmission: l0WantAdmission{target: "main", segmentID: 1, granted: false, detail: "pool=linux demand=5 available=2", pools: map[string]int{"linux": 5, "hosted": 1}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 2, Busy: 0, Pending: 0, Available: l0PtrInt(2)},
				arbiterHostedPool: {Pending: 0, Available: l0PtrInt(4), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(0)},
			},
		},
		{
			name:          "multiple pools sorted deterministic detail",
			labels:        []string{"linux"},
			configuredMax: l0PtrInt(4),
			snapshot:      l0Snapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}}, 0, l0PtrInt(4), nil),
			candidate:     segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"linux": 5, "hosted": 5}},
			wantAdmission: l0WantAdmission{target: "main", segmentID: 1, granted: false, detail: "pool=hosted demand=5 available=4", pools: map[string]int{"linux": 5, "hosted": 5}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 2, Busy: 0, Pending: 0, Available: l0PtrInt(2)},
				arbiterHostedPool: {Pending: 0, Available: l0PtrInt(4), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(0)},
			},
		},
		{
			name:          "explicit empty pools boundary",
			labels:        []string{"linux"},
			configuredMax: l0PtrInt(4),
			snapshot:      l0Snapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}}, 0, l0PtrInt(4), nil),
			candidate:     segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{}},
			wantAdmission: l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 2, Busy: 0, Pending: 0, Available: l0PtrInt(2)},
				arbiterHostedPool: {Pending: 0, Available: l0PtrInt(4), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(0)},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := newArbiter(tc.labels, tc.configuredMax)
			a.UpdateSnapshot(tc.snapshot)
			a.Submit(tc.candidate)
			results := a.Admit(l0BaseTime)
			if len(results) != 1 {
				t.Fatalf("Admit() returned %d results, want 1: %+v", len(results), results)
			}
			l0RequireAdmission(t, results[0], tc.wantAdmission)
			view := a.ResourceView()
			l0RequireView(t, view, tc.wantView)
			l0RequireResourceInvariants(t, view)
			wantReservations := l0ExpectedReservationsFromAdmissions([]l0WantAdmission{tc.wantAdmission})
			if got := l0ReservationCount(a); got != wantReservations {
				t.Fatalf("reservation count = %d, want %d", got, wantReservations)
			}
			if tc.wantAdmission.granted {
				for pool, demand := range tc.wantAdmission.pools {
					if demand <= 0 {
						continue
					}
					res, ok := l0ReadReservation(a, tc.wantAdmission.target, tc.wantAdmission.segmentID, pool)
					if !ok || res.State != arbiterPendingState || res.Demand != demand {
						t.Fatalf("reservation for pool %q = (%+v, %v), want pending demand %d", pool, res, ok, demand)
					}
				}
			}
		})
	}
}

// TestL0AdmissionOrdering checks urgent priority, acceptance-time and target tie-breakers, skipped blocked segments, and shared capacity.
func TestL0AdmissionOrdering(t *testing.T) {
	base := l0BaseTime
	linuxView := func(online, busy, pending, available int) map[string]ResourceSnapshot {
		return map[string]ResourceSnapshot{
			"linux":           {Online: online, Busy: busy, Pending: pending, Available: l0PtrInt(available)},
			arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
		}
	}
	cases := []struct {
		name           string
		labels         []string
		max            *int
		snapshot       capacitySnapshot
		candidates     []segmentCandidate
		wantAdmissions []l0WantAdmission
		wantView       map[string]ResourceSnapshot
	}{
		{
			name:     "urgent then accepted time target and id",
			labels:   []string{"linux"},
			snapshot: l0Snapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 0}}, 0, nil, nil),
			candidates: []segmentCandidate{
				{Target: "alpha", SegmentID: 4, Kind: "segment", AcceptedAt: base.Add(2 * time.Minute), Pools: map[string]int{"linux": 1}},
				{Target: "beta", SegmentID: 3, Kind: "segment", AcceptedAt: base.Add(time.Minute), Pools: map[string]int{"linux": 1}},
				{Target: "alpha", SegmentID: 2, Kind: "segment", AcceptedAt: base.Add(time.Minute), Pools: map[string]int{"linux": 1}},
				{Target: "alpha", SegmentID: 1, Kind: "segment", AcceptedAt: base.Add(time.Minute), Pools: map[string]int{"linux": 1}},
				{Target: "zeta", SegmentID: 10, Kind: "urgent", AcceptedAt: base.Add(5 * time.Minute), Pools: map[string]int{"linux": 1}},
			},
			wantAdmissions: []l0WantAdmission{
				{target: "zeta", segmentID: 10, granted: true, pools: map[string]int{"linux": 1}},
				{target: "alpha", segmentID: 1, granted: true, pools: map[string]int{"linux": 1}},
				{target: "alpha", segmentID: 2, granted: true, pools: map[string]int{"linux": 1}},
				{target: "beta", segmentID: 3, granted: true, pools: map[string]int{"linux": 1}},
				{target: "alpha", segmentID: 4, granted: true, pools: map[string]int{"linux": 1}},
			},
			wantView: linuxView(5, 0, 5, 0),
		},
		{
			name:     "blocked segment skipped without oversell",
			max:      l0PtrInt(3),
			snapshot: l0Snapshot(nil, 0, l0PtrInt(3), nil),
			candidates: []segmentCandidate{
				{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: base, Pools: map[string]int{"hosted": 4}},
				{Target: "main", SegmentID: 2, Kind: "segment", AcceptedAt: base.Add(time.Minute), Pools: map[string]int{"hosted": 2}},
				{Target: "main", SegmentID: 3, Kind: "segment", AcceptedAt: base.Add(2 * time.Minute), Pools: map[string]int{"hosted": 2}},
			},
			wantAdmissions: []l0WantAdmission{
				{target: "main", segmentID: 1, granted: false, detail: "pool=hosted demand=4 available=3", pools: map[string]int{"hosted": 4}},
				{target: "main", segmentID: 2, granted: true, pools: map[string]int{"hosted": 2}},
				{target: "main", segmentID: 3, granted: false, detail: "pool=hosted demand=2 available=1", pools: map[string]int{"hosted": 2}},
			},
			wantView: map[string]ResourceSnapshot{
				arbiterHostedPool: {Pending: 2, Available: l0PtrInt(1), MaxConcurrentJobs: l0PtrInt(3), InProgress: l0PtrInt(0)},
			},
		},
		{
			name:     "shared pool across targets tie breaks by target",
			labels:   []string{"linux"},
			snapshot: l0Snapshot(map[string]runnerCapacity{"linux": {Online: 1, Busy: 0}}, 0, nil, nil),
			candidates: []segmentCandidate{
				{Target: "beta", SegmentID: 1, Kind: "segment", AcceptedAt: base, Pools: map[string]int{"linux": 1}},
				{Target: "alpha", SegmentID: 1, Kind: "segment", AcceptedAt: base, Pools: map[string]int{"linux": 1}},
			},
			wantAdmissions: []l0WantAdmission{
				{target: "alpha", segmentID: 1, granted: true, pools: map[string]int{"linux": 1}},
				{target: "beta", segmentID: 1, granted: false, detail: "pool=linux demand=1 available=0", pools: map[string]int{"linux": 1}},
			},
			wantView: linuxView(1, 0, 1, 0),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := newArbiter(tc.labels, tc.max)
			a.UpdateSnapshot(tc.snapshot)
			for _, candidate := range tc.candidates {
				a.Submit(candidate)
			}
			results := a.Admit(base)
			if len(results) != len(tc.wantAdmissions) {
				t.Fatalf("Admit() returned %d results, want %d: %+v", len(results), len(tc.wantAdmissions), results)
			}
			for i, want := range tc.wantAdmissions {
				l0RequireAdmission(t, results[i], want)
				_, ok := l0ReadReservation(a, want.target, want.segmentID, "linux")
				_, hostedOK := l0ReadReservation(a, want.target, want.segmentID, "hosted")
				if want.granted && want.pools["linux"] > 0 && (!ok || hostedOK) {
					t.Fatalf("granted admission %d reservation state: linux=%v hosted=%v", i, ok, hostedOK)
				}
				if want.granted && want.pools["hosted"] > 0 && !hostedOK {
					t.Fatalf("granted admission %d missing hosted reservation", i)
				}
				if !want.granted && (ok || hostedOK) {
					t.Fatalf("denied admission %d created reservations: linux=%v hosted=%v", i, ok, hostedOK)
				}
			}
			view := a.ResourceView()
			l0RequireView(t, view, tc.wantView)
			l0RequireResourceInvariants(t, view)
			if got, want := l0ReservationCount(a), l0ExpectedReservationsFromAdmissions(tc.wantAdmissions); got != want {
				t.Fatalf("reservation count = %d, want %d", got, want)
			}
		})
	}
}

// TestL0ReservationReleaseAndDuplicateSubmit checks duplicate queue submission and reservation release capacity behavior.
func TestL0ReservationReleaseAndDuplicateSubmit(t *testing.T) {
	cases := []struct {
		name              string
		duplicate         bool
		release           bool
		next              *segmentCandidate
		wantSecond        []l0WantAdmission
		wantView          map[string]ResourceSnapshot
		wantReservationNo int
	}{
		{
			name:      "duplicate submit while reserved is ignored",
			duplicate: true,
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 1, Busy: 0, Pending: 1, Available: l0PtrInt(0)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
			wantReservationNo: 1,
		},
		{
			name:    "release frees capacity",
			release: true,
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 1, Busy: 0, Pending: 0, Available: l0PtrInt(1)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
			wantReservationNo: 0,
		},
		{
			name:    "release then submit later segment",
			release: true,
			next:    &segmentCandidate{Target: "beta", SegmentID: 2, Kind: "segment", AcceptedAt: l0BaseTime, Pools: map[string]int{"linux": 1}},
			wantSecond: []l0WantAdmission{
				{target: "beta", segmentID: 2, granted: true, pools: map[string]int{"linux": 1}},
			},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 1, Busy: 0, Pending: 1, Available: l0PtrInt(0)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
			wantReservationNo: 1,
		},
	}
	first := segmentCandidate{Target: "alpha", SegmentID: 1, Kind: "segment", AcceptedAt: l0BaseTime, Pools: map[string]int{"linux": 1}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := newArbiter([]string{"linux"}, nil)
			a.UpdateSnapshot(l0Snapshot(map[string]runnerCapacity{"linux": {Online: 1, Busy: 0}}, 0, nil, nil))
			a.Submit(first)
			results := a.Admit(l0BaseTime)
			if len(results) != 1 || !results[0].Granted {
				t.Fatalf("initial Admit() = %+v, want one grant", results)
			}
			if tc.duplicate {
				a.Submit(first)
			}
			if tc.release {
				a.Release(first.Target, first.SegmentID)
			}
			if tc.next != nil {
				a.Submit(*tc.next)
			}
			second := a.Admit(l0BaseTime)
			if len(second) != len(tc.wantSecond) {
				t.Fatalf("second Admit() = %+v, want %+v", second, tc.wantSecond)
			}
			for i, want := range tc.wantSecond {
				l0RequireAdmission(t, second[i], want)
			}
			view := a.ResourceView()
			l0RequireView(t, view, tc.wantView)
			l0RequireResourceInvariants(t, view)
			if got := l0ReservationCount(a); got != tc.wantReservationNo {
				t.Fatalf("reservation count = %d, want %d", got, tc.wantReservationNo)
			}
		})
	}
}

// TestL0PendingVisibleAccounting checks pending-to-visible transitions, demand updates, pool switches, and empty job boundaries.
func TestL0PendingVisibleAccounting(t *testing.T) {
	hostedJob := func(status string) github.Job {
		return github.Job{ID: 1, Status: status, Labels: []string{"ubuntu-latest"}}
	}
	selfHostedJob := func(status string) github.Job {
		return github.Job{ID: 1, Status: status, Labels: []string{"self-hosted", "linux"}}
	}
	hostedView := func(pending int, available *int, max *int, inProgress int) map[string]ResourceSnapshot {
		return map[string]ResourceSnapshot{
			arbiterHostedPool: {Pending: pending, Available: available, MaxConcurrentJobs: max, InProgress: l0PtrInt(inProgress)},
		}
	}
	selfHostedView := func(online, busy, pending, available, hostedInProgress int) map[string]ResourceSnapshot {
		return map[string]ResourceSnapshot{
			"linux":           {Online: online, Busy: busy, Pending: pending, Available: l0PtrInt(available)},
			arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(hostedInProgress)},
		}
	}
	cases := []struct {
		name             string
		labels           []string
		max              *int
		snapshot         capacitySnapshot
		pools            map[string]int
		observeJobs      []github.Job
		wantView         map[string]ResourceSnapshot
		wantReservations []l0WantReservation
	}{
		{
			name:        "hosted queued becomes visible",
			max:         l0PtrInt(5),
			snapshot:    l0Snapshot(nil, 2, l0PtrInt(5), nil),
			pools:       map[string]int{"hosted": 1},
			observeJobs: []github.Job{hostedJob("queued")},
			wantView:    hostedView(0, l0PtrInt(3), l0PtrInt(5), 2),
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "hosted", exists: true, state: arbiterVisibleState, demand: 1, runID: 7},
			},
		},
		{
			name:        "hosted in progress becomes visible",
			max:         l0PtrInt(5),
			snapshot:    l0Snapshot(nil, 1, l0PtrInt(5), nil),
			pools:       map[string]int{"hosted": 1},
			observeJobs: []github.Job{hostedJob("in_progress")},
			wantView:    hostedView(0, l0PtrInt(4), l0PtrInt(5), 1),
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "hosted", exists: true, state: arbiterVisibleState, demand: 1, runID: 7},
			},
		},
		{
			name:        "hosted queued without snapshot count stays pending",
			max:         l0PtrInt(5),
			snapshot:    l0Snapshot(nil, 0, l0PtrInt(5), nil),
			pools:       map[string]int{"hosted": 1},
			observeJobs: []github.Job{hostedJob("queued")},
			wantView:    hostedView(1, l0PtrInt(4), l0PtrInt(5), 0),
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "hosted", exists: true, state: arbiterPendingState, demand: 1, runID: 7},
			},
		},
		{
			name:        "hosted in progress without snapshot count stays pending",
			max:         l0PtrInt(5),
			snapshot:    l0Snapshot(nil, 0, l0PtrInt(5), nil),
			pools:       map[string]int{"hosted": 1},
			observeJobs: []github.Job{hostedJob("in_progress")},
			wantView:    hostedView(1, l0PtrInt(4), l0PtrInt(5), 0),
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "hosted", exists: true, state: arbiterPendingState, demand: 1, runID: 7},
			},
		},
		{
			name:        "hosted completed job updates demand and stays pending",
			max:         l0PtrInt(5),
			snapshot:    l0Snapshot(nil, 2, l0PtrInt(5), nil),
			pools:       map[string]int{"hosted": 2},
			observeJobs: []github.Job{hostedJob("completed")},
			wantView:    hostedView(1, l0PtrInt(2), l0PtrInt(5), 2),
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "hosted", exists: true, state: arbiterPendingState, demand: 1, runID: 7},
			},
		},
		{
			name:        "self-hosted in progress with busy becomes visible",
			labels:      []string{"linux"},
			snapshot:    l0Snapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 1}}, 0, nil, nil),
			pools:       map[string]int{"linux": 1},
			observeJobs: []github.Job{selfHostedJob("in_progress")},
			wantView:    selfHostedView(5, 1, 0, 4, 0),
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "linux", exists: true, state: arbiterVisibleState, demand: 1, runID: 7},
				{target: "main", segmentID: 1, pool: "hosted", exists: false},
			},
		},
		{
			name:        "self-hosted queued stays pending",
			labels:      []string{"linux"},
			snapshot:    l0Snapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 1}}, 0, nil, nil),
			pools:       map[string]int{"linux": 1},
			observeJobs: []github.Job{selfHostedJob("queued")},
			wantView:    selfHostedView(5, 1, 1, 3, 0),
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "linux", exists: true, state: arbiterPendingState, demand: 1, runID: 7},
				{target: "main", segmentID: 1, pool: "hosted", exists: false},
			},
		},
		{
			name:        "self-hosted in progress without busy stays pending",
			labels:      []string{"linux"},
			snapshot:    l0Snapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 0}}, 0, nil, nil),
			pools:       map[string]int{"linux": 1},
			observeJobs: []github.Job{selfHostedJob("in_progress")},
			wantView:    selfHostedView(5, 0, 1, 4, 0),
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "linux", exists: true, state: arbiterPendingState, demand: 1, runID: 7},
				{target: "main", segmentID: 1, pool: "hosted", exists: false},
			},
		},
		{
			name:        "self-hosted multiple jobs update demand",
			labels:      []string{"linux"},
			snapshot:    l0Snapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 2}}, 0, nil, nil),
			pools:       map[string]int{"linux": 1},
			observeJobs: []github.Job{selfHostedJob("in_progress"), selfHostedJob("in_progress")},
			wantView:    selfHostedView(5, 2, 0, 3, 0),
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "linux", exists: true, state: arbiterVisibleState, demand: 2, runID: 7},
				{target: "main", segmentID: 1, pool: "hosted", exists: false},
			},
		},
		{
			name:        "self-hosted demand shrinks and visible not deducted",
			labels:      []string{"linux"},
			snapshot:    l0Snapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 3}}, 0, nil, nil),
			pools:       map[string]int{"linux": 2},
			observeJobs: []github.Job{selfHostedJob("in_progress")},
			wantView:    selfHostedView(5, 3, 0, 2, 0),
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "linux", exists: true, state: arbiterVisibleState, demand: 1, runID: 7},
				{target: "main", segmentID: 1, pool: "hosted", exists: false},
			},
		},
		{
			name:        "pool switch replaces reservation",
			labels:      []string{"linux"},
			max:         l0PtrInt(4),
			snapshot:    l0Snapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}}, 1, l0PtrInt(4), nil),
			pools:       map[string]int{"linux": 1},
			observeJobs: []github.Job{hostedJob("queued")},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 2, Busy: 0, Pending: 0, Available: l0PtrInt(2)},
				arbiterHostedPool: {Pending: 0, Available: l0PtrInt(3), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(1)},
			},
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "linux", exists: false},
				{target: "main", segmentID: 1, pool: "hosted", exists: true, state: arbiterVisibleState, demand: 1, runID: 7},
			},
		},
		{
			name:        "empty jobs leave reservation untouched",
			max:         l0PtrInt(4),
			snapshot:    l0Snapshot(nil, 0, l0PtrInt(4), nil),
			pools:       map[string]int{"hosted": 1},
			observeJobs: nil,
			wantView:    hostedView(1, l0PtrInt(3), l0PtrInt(4), 0),
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "hosted", exists: true, state: arbiterPendingState, demand: 1, runID: 0},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := newArbiter(tc.labels, tc.max)
			a.UpdateSnapshot(tc.snapshot)
			candidate := segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: l0BaseTime, Pools: tc.pools}
			a.Submit(candidate)
			results := a.Admit(l0BaseTime)
			if len(results) != 1 || !results[0].Granted {
				t.Fatalf("initial Admit() = %+v, want one grant", results)
			}
			a.ObserveJobs("main", 1, 7, tc.observeJobs, l0BaseTime)
			l0RequireReservations(t, a, tc.wantReservations)
			view := a.ResourceView()
			l0RequireView(t, view, tc.wantView)
			l0RequireResourceInvariants(t, view)
		})
	}
}

// TestL0PendingExpiryBoundaries checks three-cycle pending expiry thresholds, visible retention, and interval guards.
func TestL0PendingExpiryBoundaries(t *testing.T) {
	interval := 3 * time.Minute
	cases := []struct {
		name           string
		labels         []string
		max            *int
		snapshot       capacitySnapshot
		observeVisible bool
		pollInterval   time.Duration
		elapsed        time.Duration
		wantExpiredIDs []int
		wantExists     bool
		wantState      string
		wantView       map[string]ResourceSnapshot
	}{
		{
			name:         "exact threshold stays pending",
			max:          l0PtrInt(4),
			snapshot:     l0Snapshot(nil, 0, l0PtrInt(4), nil),
			pollInterval: interval,
			elapsed:      3 * interval,
			wantExists:   true,
			wantState:    arbiterPendingState,
			wantView:     map[string]ResourceSnapshot{arbiterHostedPool: {Pending: 1, Available: l0PtrInt(3), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(0)}},
		},
		{
			name:           "one nanosecond over threshold marks expired and retains occupancy",
			max:            l0PtrInt(4),
			snapshot:       l0Snapshot(nil, 0, l0PtrInt(4), nil),
			pollInterval:   interval,
			elapsed:        3*interval + time.Nanosecond,
			wantExpiredIDs: []int{1},
			wantExists:     true,
			wantState:      arbiterPendingState,
			wantView:       map[string]ResourceSnapshot{arbiterHostedPool: {Pending: 1, Available: l0PtrInt(3), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(0)}},
		},
		{
			name:         "below threshold stays pending",
			max:          l0PtrInt(4),
			snapshot:     l0Snapshot(nil, 0, l0PtrInt(4), nil),
			pollInterval: interval,
			elapsed:      3*interval - time.Nanosecond,
			wantExists:   true,
			wantState:    arbiterPendingState,
			wantView:     map[string]ResourceSnapshot{arbiterHostedPool: {Pending: 1, Available: l0PtrInt(3), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(0)}},
		},
		{
			name:           "visible reservation never expires",
			max:            l0PtrInt(4),
			snapshot:       l0Snapshot(nil, 1, l0PtrInt(4), nil),
			observeVisible: true,
			pollInterval:   interval,
			elapsed:        100 * interval,
			wantExists:     true,
			wantState:      arbiterVisibleState,
			wantView:       map[string]ResourceSnapshot{arbiterHostedPool: {Pending: 0, Available: l0PtrInt(3), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(1)}},
		},
		{
			name:         "zero poll interval returns nil",
			max:          l0PtrInt(4),
			snapshot:     l0Snapshot(nil, 0, l0PtrInt(4), nil),
			pollInterval: 0,
			elapsed:      time.Hour,
			wantExists:   true,
			wantState:    arbiterPendingState,
			wantView:     map[string]ResourceSnapshot{arbiterHostedPool: {Pending: 1, Available: l0PtrInt(3), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(0)}},
		},
		{
			name:         "negative poll interval returns nil",
			max:          l0PtrInt(4),
			snapshot:     l0Snapshot(nil, 0, l0PtrInt(4), nil),
			pollInterval: -interval,
			elapsed:      time.Hour,
			wantExists:   true,
			wantState:    arbiterPendingState,
			wantView:     map[string]ResourceSnapshot{arbiterHostedPool: {Pending: 1, Available: l0PtrInt(3), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(0)}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := newArbiter(tc.labels, tc.max)
			a.UpdateSnapshot(tc.snapshot)
			a.Submit(segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: l0BaseTime, Pools: map[string]int{"hosted": 1}})
			results := a.Admit(l0BaseTime)
			if len(results) != 1 || !results[0].Granted {
				t.Fatalf("initial Admit() = %+v, want one grant", results)
			}
			if tc.observeVisible {
				a.ObserveJobs("main", 1, 7, []github.Job{{ID: 1, Status: "queued", Labels: []string{"ubuntu-latest"}}}, l0BaseTime)
			}
			expired := a.ExpirePending(l0BaseTime.Add(tc.elapsed), tc.pollInterval)
			if len(expired) != len(tc.wantExpiredIDs) {
				t.Fatalf("ExpirePending() = %+v, want ids %v", expired, tc.wantExpiredIDs)
			}
			for i, id := range tc.wantExpiredIDs {
				if expired[i].SegmentID != id {
					t.Fatalf("ExpirePending()[%d].SegmentID = %d, want %d", i, expired[i].SegmentID, id)
				}
			}
			res, ok := l0ReadReservation(a, "main", 1, "hosted")
			if ok != tc.wantExists {
				t.Fatalf("reservation exists = %v, want %v", ok, tc.wantExists)
			}
			if ok && res.State != tc.wantState {
				t.Fatalf("reservation state = %q, want %q", res.State, tc.wantState)
			}
			view := a.ResourceView()
			l0RequireView(t, view, tc.wantView)
			l0RequireResourceInvariants(t, view)
		})
	}
}

// TestL0PendingExpiryCandidates checks expired candidate metadata, ordering, pending retention across pools, and reconciliation results.
func TestL0PendingExpiryCandidates(t *testing.T) {
	base := l0BaseTime
	interval := time.Minute
	a := newArbiter([]string{"linux"}, l0PtrInt(4))
	a.UpdateSnapshot(l0Snapshot(map[string]runnerCapacity{"linux": {Online: 3, Busy: 0}}, 0, l0PtrInt(4), nil))
	candidates := []segmentCandidate{
		{Target: "beta", SegmentID: 2, Kind: "segment", AcceptedAt: base.Add(2 * time.Minute), Pools: map[string]int{"linux": 1}},
		{Target: "alpha", SegmentID: 5, Kind: "urgent", AcceptedAt: base.Add(5 * time.Minute), Pools: map[string]int{"linux": 1, "hosted": 1}},
		{Target: "alpha", SegmentID: 7, Kind: "segment", AcceptedAt: base, Pools: map[string]int{"linux": 1}},
	}
	for _, candidate := range candidates {
		a.Submit(candidate)
	}
	results := a.Admit(base)
	if len(results) != 3 {
		t.Fatalf("Admit() returned %d results, want 3", len(results))
	}
	for i, result := range results {
		if !result.Granted {
			t.Fatalf("Admit()[%d] = %+v, want granted", i, result)
		}
	}
	expired := a.ExpirePending(base.Add(3*interval+time.Nanosecond), interval)
	want := []segmentCandidate{
		{Target: "alpha", SegmentID: 5, Kind: "urgent", AcceptedAt: base.Add(5 * time.Minute), Pools: map[string]int{"linux": 1, "hosted": 1}},
		{Target: "alpha", SegmentID: 7, Kind: "segment", AcceptedAt: base, Pools: map[string]int{"linux": 1}},
		{Target: "beta", SegmentID: 2, Kind: "segment", AcceptedAt: base.Add(2 * time.Minute), Pools: map[string]int{"linux": 1}},
	}
	if !reflect.DeepEqual(expired, want) {
		t.Fatalf("ExpirePending() = %+v, want %+v", expired, want)
	}
	if got := l0ReservationCount(a); got != 4 {
		t.Fatalf("reservation count after expiry = %d, want 4 retained until reconciliation", got)
	}
	l0RequireView(t, a.ResourceView(), map[string]ResourceSnapshot{
		"linux":           {Online: 3, Busy: 0, Pending: 3, Available: l0PtrInt(0)},
		arbiterHostedPool: {Pending: 1, Available: l0PtrInt(3), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(0)},
	})
	l0RequireResourceInvariants(t, a.ResourceView())

	alphaPending := a.ExpiredCandidates("alpha")
	if len(alphaPending) != 2 || alphaPending[0].SegmentID != 5 || alphaPending[1].SegmentID != 7 {
		t.Fatalf("ExpiredCandidates(alpha) = %+v, want segments 5 and 7", alphaPending)
	}
	betaPending := a.ExpiredCandidates("beta")
	if len(betaPending) != 1 || betaPending[0].SegmentID != 2 {
		t.Fatalf("ExpiredCandidates(beta) = %+v, want segment 2", betaPending)
	}

	reconcileAt := base.Add(4 * interval)
	a.Release("beta", 2)
	a.Release("alpha", 5)
	if err := a.ReconcileExpired("alpha", []segmentCandidate{alphaPending[1]}, func() time.Time { return reconcileAt }, func(int) (bool, error) {
		return true, nil
	}); err != nil {
		t.Fatalf("ReconcileExpired() error = %v", err)
	}
	if got := l0ReservationCount(a); got != 1 {
		t.Fatalf("reservation count after reconcile = %d, want 1 restored", got)
	}
	reserved, ok := l0ReadReservation(a, "alpha", 7, "linux")
	if !ok || reserved.State != arbiterPendingState || !reserved.CreatedAt.Equal(reconcileAt) {
		t.Fatalf("reservation after reconcile = %+v ok=%v, want pending refreshed at %v", reserved, ok, reconcileAt)
	}
	if got := a.ExpiredCandidates("alpha"); len(got) != 0 {
		t.Fatalf("ExpiredCandidates(alpha) after reconcile = %+v, want none", got)
	}
	if got := a.ExpiredCandidates("beta"); len(got) != 0 {
		t.Fatalf("ExpiredCandidates(beta) after reconcile = %+v, want none", got)
	}
	l0RequireView(t, a.ResourceView(), map[string]ResourceSnapshot{
		"linux":           {Online: 3, Busy: 0, Pending: 1, Available: l0PtrInt(2)},
		arbiterHostedPool: {Pending: 0, Available: l0PtrInt(4), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(0)},
	})
	l0RequireResourceInvariants(t, a.ResourceView())
	if expired := a.ExpirePending(reconcileAt.Add(3*interval), interval); len(expired) != 0 {
		t.Fatalf("ExpirePending(refreshed window) = %+v, want none", expired)
	}
	a.Release("alpha", 7)
	if got := l0ReservationCount(a); got != 0 {
		t.Fatalf("reservation count after release = %d, want 0", got)
	}
	l0RequireView(t, a.ResourceView(), map[string]ResourceSnapshot{
		"linux":           {Online: 3, Busy: 0, Pending: 0, Available: l0PtrInt(3)},
		arbiterHostedPool: {Pending: 0, Available: l0PtrInt(4), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(0)},
	})
}

// TestL0RebuildReservationVisibility checks snapshot-based rebuild visibility, demand limits, and ignored seeds.
func TestL0RebuildReservationVisibility(t *testing.T) {
	base := l0BaseTime
	hostedJob := func(status string) []github.Job {
		return []github.Job{{ID: 1, Status: status, Labels: []string{"ubuntu-latest"}}}
	}
	selfHostedJob := func(status string) []github.Job {
		return []github.Job{{ID: 1, Status: status, Labels: []string{"self-hosted", "linux"}}}
	}
	cases := []struct {
		name             string
		labels           []string
		max              *int
		snapshot         capacitySnapshot
		prior            bool
		seeds            []reservationSeed
		wantView         map[string]ResourceSnapshot
		wantReservations []l0WantReservation
	}{
		{
			name:     "hosted seed becomes visible",
			max:      l0PtrInt(4),
			snapshot: l0Snapshot(nil, 1, l0PtrInt(4), nil),
			seeds: []reservationSeed{
				{Target: "main", SegmentID: 1, Pool: "hosted", Demand: 1, RunID: 7, CreatedAt: base, Jobs: hostedJob("queued")},
			},
			wantView: map[string]ResourceSnapshot{
				arbiterHostedPool: {Pending: 0, Available: l0PtrInt(3), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(1)},
			},
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "hosted", exists: true, state: arbiterVisibleState, demand: 1, runID: 7},
			},
		},
		{
			name:     "hosted seed without snapshot count stays pending",
			max:      l0PtrInt(4),
			snapshot: l0Snapshot(nil, 0, l0PtrInt(4), nil),
			seeds: []reservationSeed{
				{Target: "main", SegmentID: 1, Pool: "hosted", Demand: 1, RunID: 7, CreatedAt: base, Jobs: hostedJob("queued")},
			},
			wantView: map[string]ResourceSnapshot{
				arbiterHostedPool: {Pending: 1, Available: l0PtrInt(3), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(0)},
			},
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "hosted", exists: true, state: arbiterPendingState, demand: 1, runID: 7},
			},
		},
		{
			name:     "self-hosted seed in progress becomes visible",
			labels:   []string{"linux"},
			snapshot: l0Snapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 1}}, 0, nil, nil),
			seeds: []reservationSeed{
				{Target: "main", SegmentID: 1, Pool: "linux", Demand: 1, RunID: 7, CreatedAt: base, Jobs: selfHostedJob("in_progress")},
			},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 5, Busy: 1, Pending: 0, Available: l0PtrInt(4)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "linux", exists: true, state: arbiterVisibleState, demand: 1, runID: 7},
				{target: "main", segmentID: 1, pool: "hosted", exists: false},
			},
		},
		{
			name:     "self-hosted seed queued stays pending",
			labels:   []string{"linux"},
			snapshot: l0Snapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 0}}, 0, nil, nil),
			seeds: []reservationSeed{
				{Target: "main", SegmentID: 1, Pool: "linux", Demand: 1, RunID: 7, CreatedAt: base, Jobs: selfHostedJob("queued")},
			},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 5, Busy: 0, Pending: 1, Available: l0PtrInt(4)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "linux", exists: true, state: arbiterPendingState, demand: 1, runID: 7},
				{target: "main", segmentID: 1, pool: "hosted", exists: false},
			},
		},
		{
			name:     "self-hosted in progress without busy stays pending",
			labels:   []string{"linux"},
			snapshot: l0Snapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 0}}, 0, nil, nil),
			seeds: []reservationSeed{
				{Target: "main", SegmentID: 1, Pool: "linux", Demand: 1, RunID: 7, CreatedAt: base, Jobs: selfHostedJob("in_progress")},
			},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 5, Busy: 0, Pending: 1, Available: l0PtrInt(4)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "linux", exists: true, state: arbiterPendingState, demand: 1, runID: 7},
				{target: "main", segmentID: 1, pool: "hosted", exists: false},
			},
		},
		{
			name:     "excess visible demand stays pending",
			labels:   []string{"linux"},
			snapshot: l0Snapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 1}}, 0, nil, nil),
			seeds: []reservationSeed{
				{Target: "main", SegmentID: 1, Pool: "linux", Demand: 1, RunID: 7, CreatedAt: base, Jobs: selfHostedJob("in_progress")},
				{Target: "main", SegmentID: 2, Pool: "linux", Demand: 1, RunID: 7, CreatedAt: base, Jobs: selfHostedJob("in_progress")},
			},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 5, Busy: 1, Pending: 1, Available: l0PtrInt(3)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "linux", exists: true, state: arbiterVisibleState, demand: 1, runID: 7},
				{target: "main", segmentID: 2, pool: "linux", exists: true, state: arbiterPendingState, demand: 1, runID: 7},
			},
		},
		{
			name:     "demand above occupancy stays pending",
			labels:   []string{"linux"},
			snapshot: l0Snapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 1}}, 0, nil, nil),
			seeds: []reservationSeed{
				{Target: "main", SegmentID: 1, Pool: "linux", Demand: 2, RunID: 7, CreatedAt: base, Jobs: selfHostedJob("in_progress")},
			},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 5, Busy: 1, Pending: 2, Available: l0PtrInt(2)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
			wantReservations: []l0WantReservation{
				{target: "main", segmentID: 1, pool: "linux", exists: true, state: arbiterPendingState, demand: 2, runID: 7},
			},
		},
		{
			name:     "empty pool and nonpositive demand seeds ignored",
			labels:   []string{"linux"},
			snapshot: l0Snapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 0}}, 0, nil, nil),
			seeds: []reservationSeed{
				{Target: "main", SegmentID: 1, Pool: "", Demand: 1, RunID: 7, CreatedAt: base},
				{Target: "main", SegmentID: 2, Pool: "linux", Demand: 0, RunID: 7, CreatedAt: base},
				{Target: "main", SegmentID: 3, Pool: "linux", Demand: -1, RunID: 7, CreatedAt: base},
			},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 5, Busy: 0, Pending: 0, Available: l0PtrInt(5)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
		},
		{
			name:     "rebuild clears prior reservations",
			max:      l0PtrInt(4),
			snapshot: l0Snapshot(nil, 0, l0PtrInt(4), nil),
			prior:    true,
			wantView: map[string]ResourceSnapshot{
				arbiterHostedPool: {Pending: 0, Available: l0PtrInt(4), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(0)},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := newArbiter(tc.labels, tc.max)
			if tc.prior {
				a.UpdateSnapshot(l0Snapshot(nil, 0, l0PtrInt(4), nil))
				a.Submit(segmentCandidate{Target: "main", SegmentID: 9, Kind: "segment", AcceptedAt: base, Pools: map[string]int{"hosted": 1}})
				if results := a.Admit(base); len(results) != 1 || !results[0].Granted {
					t.Fatalf("prior Admit() = %+v, want one grant", results)
				}
			}
			a.Rebuild(tc.seeds, tc.snapshot)
			l0RequireReservations(t, a, tc.wantReservations)
			view := a.ResourceView()
			l0RequireView(t, view, tc.wantView)
			l0RequireResourceInvariants(t, view)
		})
	}
}

// TestL0JobPoolClassification checks job pool matching for hosted, single self-hosted, and conflicted labels.
func TestL0JobPoolClassification(t *testing.T) {
	cases := []struct {
		name       string
		configured []string
		jobLabels  []string
		wantPool   string
		wantOK     bool
	}{
		{name: "no labels hosted", jobLabels: nil, wantPool: "hosted", wantOK: true},
		{name: "hosted label", jobLabels: []string{"ubuntu-latest"}, wantPool: "hosted", wantOK: true},
		{name: "self-hosted single match", configured: []string{"linux", "gpu"}, jobLabels: []string{"self-hosted", "linux"}, wantPool: "linux", wantOK: true},
		{name: "self-hosted second match", configured: []string{"linux", "gpu"}, jobLabels: []string{"self-hosted", "gpu"}, wantPool: "gpu", wantOK: true},
		{name: "self-hosted missing configured label", configured: []string{"linux"}, jobLabels: []string{"self-hosted"}, wantPool: "", wantOK: false},
		{name: "self-hosted unknown label", configured: []string{"linux"}, jobLabels: []string{"self-hosted", "macos"}, wantPool: "", wantOK: false},
		{name: "multiple configured labels conflict", configured: []string{"linux", "gpu"}, jobLabels: []string{"linux", "gpu"}, wantPool: "", wantOK: false},
		{name: "self-hosted multiple configured labels conflict", configured: []string{"linux", "gpu"}, jobLabels: []string{"self-hosted", "linux", "gpu"}, wantPool: "", wantOK: false},
		{name: "label case sensitive", configured: []string{"linux"}, jobLabels: []string{"self-hosted", "Linux"}, wantPool: "", wantOK: false},
		{name: "no configured pools treats as hosted", jobLabels: []string{"linux"}, wantPool: "hosted", wantOK: true},
		{name: "no configured pools self-hosted conflicts", jobLabels: []string{"self-hosted"}, wantPool: "", wantOK: false},
		{name: "duplicate label deduped", configured: []string{"linux"}, jobLabels: []string{"self-hosted", "linux", "linux"}, wantPool: "linux", wantOK: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := newArbiter(tc.configured, nil)
			pool, ok := a.jobPoolLocked(github.Job{Labels: tc.jobLabels})
			if pool != tc.wantPool || ok != tc.wantOK {
				t.Fatalf("jobPoolLocked(%v) = (%q, %v), want (%q, %v)", tc.jobLabels, pool, ok, tc.wantPool, tc.wantOK)
			}
		})
	}
}

// TestL0DemandResolution checks explicit pools, demand history, estimates, and target-scoped history.
func TestL0DemandResolution(t *testing.T) {
	cases := []struct {
		name        string
		labels      []string
		max         *int
		snapshot    capacitySnapshot
		observeJobs []github.Job
		candidate   segmentCandidate
		wantAdm     l0WantAdmission
		wantView    map[string]ResourceSnapshot
	}{
		{
			name:      "explicit pools used directly",
			labels:    []string{"linux"},
			snapshot:  l0Snapshot(map[string]runnerCapacity{"linux": {Online: 4, Busy: 0}}, 0, nil, nil),
			candidate: segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"linux": 2}},
			wantAdm:   l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{"linux": 2}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 4, Busy: 0, Pending: 2, Available: l0PtrInt(2)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
		},
		{
			name:        "demand history adopted",
			labels:      []string{"linux"},
			max:         l0PtrInt(4),
			snapshot:    l0Snapshot(map[string]runnerCapacity{"linux": {Online: 3, Busy: 0}}, 0, l0PtrInt(4), nil),
			observeJobs: []github.Job{{ID: 1, Status: "queued", Labels: []string{"ubuntu-latest"}}},
			candidate:   segmentCandidate{Target: "main", SegmentID: 1},
			wantAdm:     l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{"hosted": 1}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 3, Busy: 0, Pending: 0, Available: l0PtrInt(3)},
				arbiterHostedPool: {Pending: 1, Available: l0PtrInt(3), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(0)},
			},
		},
		{
			name:      "estimate includes hosted and all labels",
			labels:    []string{"linux", "gpu"},
			max:       l0PtrInt(6),
			snapshot:  l0Snapshot(map[string]runnerCapacity{"linux": {Online: 1, Busy: 0}, "gpu": {Online: 1, Busy: 0}}, 0, l0PtrInt(6), nil),
			candidate: segmentCandidate{Target: "main", SegmentID: 1},
			wantAdm:   l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{"hosted": 1, "linux": 1, "gpu": 1}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 1, Busy: 0, Pending: 1, Available: l0PtrInt(0)},
				"gpu":             {Online: 1, Busy: 0, Pending: 1, Available: l0PtrInt(0)},
				arbiterHostedPool: {Pending: 1, Available: l0PtrInt(5), MaxConcurrentJobs: l0PtrInt(6), InProgress: l0PtrInt(0)},
			},
		},
		{
			name:      "estimate without hosted limit omits hosted",
			labels:    []string{"linux"},
			snapshot:  l0Snapshot(map[string]runnerCapacity{"linux": {Online: 0, Busy: 0}}, 0, nil, nil),
			candidate: segmentCandidate{Target: "main", SegmentID: 1},
			wantAdm:   l0WantAdmission{target: "main", segmentID: 1, granted: false, detail: "pool=linux demand=1 available=0", pools: map[string]int{"linux": 1}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 0, Busy: 0, Pending: 0, Available: l0PtrInt(0)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
		},
		{
			name:        "history preferred over estimate",
			labels:      []string{"linux"},
			max:         l0PtrInt(6),
			snapshot:    l0Snapshot(map[string]runnerCapacity{"linux": {Online: 1, Busy: 0}}, 0, l0PtrInt(6), nil),
			observeJobs: []github.Job{{ID: 1, Status: "queued", Labels: []string{"ubuntu-latest"}}},
			candidate:   segmentCandidate{Target: "main", SegmentID: 1},
			wantAdm:     l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{"hosted": 1}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 1, Busy: 0, Pending: 0, Available: l0PtrInt(1)},
				arbiterHostedPool: {Pending: 1, Available: l0PtrInt(5), MaxConcurrentJobs: l0PtrInt(6), InProgress: l0PtrInt(0)},
			},
		},
		{
			name:      "empty estimate boundary",
			snapshot:  l0Snapshot(nil, 0, nil, nil),
			candidate: segmentCandidate{Target: "main", SegmentID: 1},
			wantAdm:   l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{}},
			wantView: map[string]ResourceSnapshot{
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
		},
		{
			name:        "history is scoped to target",
			labels:      []string{"linux"},
			snapshot:    l0Snapshot(map[string]runnerCapacity{"linux": {Online: 1, Busy: 0}}, 0, nil, nil),
			observeJobs: []github.Job{{ID: 1, Status: "queued", Labels: []string{"ubuntu-latest"}}},
			candidate:   segmentCandidate{Target: "beta", SegmentID: 1},
			wantAdm:     l0WantAdmission{target: "beta", segmentID: 1, granted: true, pools: map[string]int{"linux": 1}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 1, Busy: 0, Pending: 1, Available: l0PtrInt(0)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := newArbiter(tc.labels, tc.max)
			a.UpdateSnapshot(tc.snapshot)
			if tc.observeJobs != nil {
				a.ObserveJobs("main", 99, 7, tc.observeJobs, l0BaseTime)
			}
			a.Submit(tc.candidate)
			results := a.Admit(l0BaseTime)
			if len(results) != 1 {
				t.Fatalf("Admit() returned %d results, want 1: %+v", len(results), results)
			}
			l0RequireAdmission(t, results[0], tc.wantAdm)
			view := a.ResourceView()
			l0RequireView(t, view, tc.wantView)
			l0RequireResourceInvariants(t, view)
			if got, want := l0ReservationCount(a), l0ExpectedReservationsFromAdmissions([]l0WantAdmission{tc.wantAdm}); got != want {
				t.Fatalf("reservation count = %d, want %d", got, want)
			}
		})
	}
}

// TestL0PoolConflict checks snapshot and observed-label pool_conflict blocking and boundaries.
func TestL0PoolConflict(t *testing.T) {
	cases := []struct {
		name        string
		labels      []string
		max         *int
		snapshot    capacitySnapshot
		observeJobs []github.Job
		candidate   segmentCandidate
		wantAdm     l0WantAdmission
		wantView    map[string]ResourceSnapshot
	}{
		{
			name:      "snapshot conflict blocks pool",
			labels:    []string{"linux"},
			snapshot:  l0Snapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}}, 0, nil, map[string]bool{"linux": true}),
			candidate: segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"linux": 1}},
			wantAdm:   l0WantAdmission{target: "main", segmentID: 1, granted: false, detail: arbiterPoolConflictDetail, pools: map[string]int{"linux": 1}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 2, Busy: 0, Pending: 0, Available: l0PtrInt(2)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
		},
		{
			name:      "snapshot false conflict does not block",
			labels:    []string{"linux"},
			snapshot:  l0Snapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}}, 0, nil, map[string]bool{"linux": false}),
			candidate: segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"linux": 1}},
			wantAdm:   l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{"linux": 1}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 2, Busy: 0, Pending: 1, Available: l0PtrInt(1)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
		},
		{
			name:      "linux conflict does not block hosted",
			labels:    []string{"linux"},
			max:       l0PtrInt(4),
			snapshot:  l0Snapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}}, 0, l0PtrInt(4), map[string]bool{"linux": true}),
			candidate: segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"hosted": 1}},
			wantAdm:   l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{"hosted": 1}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 2, Busy: 0, Pending: 0, Available: l0PtrInt(2)},
				arbiterHostedPool: {Pending: 1, Available: l0PtrInt(3), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(0)},
			},
		},
		{
			name:      "hosted snapshot conflict blocks hosted",
			max:       l0PtrInt(4),
			snapshot:  l0Snapshot(nil, 0, l0PtrInt(4), map[string]bool{"hosted": true}),
			candidate: segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"hosted": 1}},
			wantAdm:   l0WantAdmission{target: "main", segmentID: 1, granted: false, detail: arbiterPoolConflictDetail, pools: map[string]int{"hosted": 1}},
			wantView: map[string]ResourceSnapshot{
				arbiterHostedPool: {Pending: 0, Available: l0PtrInt(4), MaxConcurrentJobs: l0PtrInt(4), InProgress: l0PtrInt(0)},
			},
		},
		{
			name:      "zero demand not blocked by conflict",
			labels:    []string{"linux"},
			snapshot:  l0Snapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}}, 0, nil, map[string]bool{"linux": true}),
			candidate: segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"linux": 0}},
			wantAdm:   l0WantAdmission{target: "main", segmentID: 1, granted: true, pools: map[string]int{"linux": 0}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 2, Busy: 0, Pending: 0, Available: l0PtrInt(2)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
		},
		{
			name:        "observed job hitting multiple pools conflicts",
			labels:      []string{"linux", "gpu"},
			snapshot:    l0Snapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}, "gpu": {Online: 2, Busy: 0}}, 0, nil, nil),
			observeJobs: []github.Job{{ID: 1, Status: "in_progress", Labels: []string{"self-hosted", "linux", "gpu"}}},
			candidate:   segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"linux": 1}},
			wantAdm:     l0WantAdmission{target: "main", segmentID: 1, granted: false, detail: arbiterPoolConflictDetail, pools: map[string]int{"linux": 1}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 2, Busy: 0, Pending: 0, Available: l0PtrInt(2)},
				"gpu":             {Online: 2, Busy: 0, Pending: 0, Available: l0PtrInt(2)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
		},
		{
			name:        "observed job hitting no configured pool conflicts",
			labels:      []string{"linux"},
			snapshot:    l0Snapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}}, 0, nil, nil),
			observeJobs: []github.Job{{ID: 1, Status: "in_progress", Labels: []string{"self-hosted"}}},
			candidate:   segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"linux": 1}},
			wantAdm:     l0WantAdmission{target: "main", segmentID: 1, granted: false, detail: arbiterPoolConflictDetail, pools: map[string]int{"linux": 1}},
			wantView: map[string]ResourceSnapshot{
				"linux":           {Online: 2, Busy: 0, Pending: 0, Available: l0PtrInt(2)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := newArbiter(tc.labels, tc.max)
			a.UpdateSnapshot(tc.snapshot)
			if tc.observeJobs != nil {
				a.ObserveJobs(tc.candidate.Target, int64(tc.candidate.SegmentID), 7, tc.observeJobs, l0BaseTime)
			}
			a.Submit(tc.candidate)
			results := a.Admit(l0BaseTime)
			if len(results) != 1 {
				t.Fatalf("Admit() returned %d results, want 1: %+v", len(results), results)
			}
			l0RequireAdmission(t, results[0], tc.wantAdm)
			view := a.ResourceView()
			l0RequireView(t, view, tc.wantView)
			l0RequireResourceInvariants(t, view)
			if got, want := l0ReservationCount(a), l0ExpectedReservationsFromAdmissions([]l0WantAdmission{tc.wantAdm}); got != want {
				t.Fatalf("reservation count = %d, want %d", got, want)
			}
		})
	}
}

// TestL0PoolConflictClearedByObservationAndRelease checks conflict blocking is cleared by valid observation or release.
func TestL0PoolConflictClearedByObservationAndRelease(t *testing.T) {
	cases := []struct {
		name       string
		useObserve bool
	}{
		{name: "valid observation clears conflict", useObserve: true},
		{name: "release clears conflict", useObserve: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := newArbiter([]string{"linux"}, nil)
			snapshot := l0Snapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}}, 0, nil, nil)
			a.UpdateSnapshot(snapshot)
			candidate := segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: l0BaseTime, Pools: map[string]int{"linux": 1}}
			a.ObserveJobs("main", 1, 7, []github.Job{{ID: 1, Status: "in_progress", Labels: []string{"self-hosted"}}}, l0BaseTime)
			a.Submit(candidate)
			first := a.Admit(l0BaseTime)
			if len(first) != 1 || first[0].Granted || first[0].BlockedDetail != arbiterPoolConflictDetail {
				t.Fatalf("conflicted Admit() = %+v, want denied pool_conflict", first)
			}
			if got := l0ReservationCount(a); got != 0 {
				t.Fatalf("reservation count while conflicted = %d, want 0", got)
			}
			if tc.useObserve {
				a.ObserveJobs("main", 1, 7, []github.Job{{ID: 1, Status: "queued", Labels: []string{"self-hosted", "linux"}}}, l0BaseTime)
			} else {
				a.Release("main", 1)
			}
			a.Submit(candidate)
			second := a.Admit(l0BaseTime)
			if len(second) != 1 || !second[0].Granted {
				t.Fatalf("recovered Admit() = %+v, want grant", second)
			}
			l0RequireReservations(t, a, []l0WantReservation{
				{target: "main", segmentID: 1, pool: "linux", exists: true, state: arbiterPendingState, demand: 1, runID: 0},
				{target: "main", segmentID: 1, pool: "hosted", exists: false},
			})
			view := a.ResourceView()
			l0RequireView(t, view, map[string]ResourceSnapshot{
				"linux":           {Online: 2, Busy: 0, Pending: 1, Available: l0PtrInt(1)},
				arbiterHostedPool: {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: l0PtrInt(0)},
			})
			l0RequireResourceInvariants(t, view)
		})
	}
}

// TestL0RetentionParsingBoundaries checks retention duration parsing at exact minimum, below minimum, and overflow boundaries.
func TestL0RetentionParsingBoundaries(t *testing.T) {
	cases := []struct {
		name       string
		raw        string
		want       time.Duration
		wantDetail string
	}{
		{name: "exact minimum days", raw: "30d", want: 30 * 24 * time.Hour},
		{name: "default days", raw: "90d", want: 90 * 24 * time.Hour},
		{name: "hours form", raw: "720h", want: 720 * time.Hour},
		{name: "hours with zero minutes", raw: "720h0m0s", want: 720 * time.Hour},
		{name: "large days boundary", raw: "106751d", want: 106751 * 24 * time.Hour},
		{name: "below minimum days", raw: "29d", wantDetail: "must be at least 30d"},
		{name: "below minimum compound", raw: "719h59m59s", wantDetail: "must be at least 30d"},
		{name: "zero days below minimum", raw: "0d", wantDetail: "must be at least 30d"},
		{name: "negative days below minimum", raw: "-30d", wantDetail: "must be at least 30d"},
		{name: "fractional days unparsable", raw: "1.5d", wantDetail: "must be a duration such as 30d or 720h"},
		{name: "missing number", raw: "d", wantDetail: "must be a duration such as 30d or 720h"},
		{name: "bogus text", raw: "bogus", wantDetail: "must be a duration such as 30d or 720h"},
		{name: "overflow days", raw: "106752d", wantDetail: "must be a duration such as 30d or 720h"},
		{name: "overflow max int", raw: "9223372036854775807d", wantDetail: "must be a duration such as 30d or 720h"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseRetention("train.history-retention", tc.raw)
			if tc.wantDetail != "" {
				l0RequireConfigError(t, err, "train.history-retention", tc.raw, tc.wantDetail)
				return
			}
			if err != nil {
				t.Fatalf("parseRetention(%q) error = %v, want nil", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("parseRetention(%q) = %v, want %v", tc.raw, got, tc.want)
			}
		})
	}

	textCases := []struct {
		raw     string
		want    time.Duration
		wantErr bool
	}{
		{raw: "30d", want: 30 * 24 * time.Hour},
		{raw: "90d", want: 90 * 24 * time.Hour},
		{raw: "720h", want: 720 * time.Hour},
		{raw: "-1d", want: -24 * time.Hour},
		{raw: "0d", want: 0},
		{raw: "106751d", want: 106751 * 24 * time.Hour},
		{raw: "106752d", wantErr: true},
		{raw: "1.5d", wantErr: true},
		{raw: "bogus", wantErr: true},
	}
	for _, tc := range textCases {
		got, err := parseRetentionText(tc.raw)
		if tc.wantErr {
			if err == nil {
				t.Errorf("parseRetentionText(%q) error = nil, want error", tc.raw)
			}
			continue
		}
		if err != nil {
			t.Errorf("parseRetentionText(%q) error = %v", tc.raw, err)
			continue
		}
		if got != tc.want {
			t.Errorf("parseRetentionText(%q) = %v, want %v", tc.raw, got, tc.want)
		}
	}
}

// TestL0DurationParsingBoundaries checks failure-timeout and cleanup-interval parsing boundaries.
func TestL0DurationParsingBoundaries(t *testing.T) {
	positiveCases := []struct {
		name       string
		raw        string
		want       time.Duration
		wantDetail string
	}{
		{name: "one nanosecond", raw: "1ns", want: time.Nanosecond},
		{name: "default thirty minutes", raw: "30m", want: 30 * time.Minute},
		{name: "fractional minutes", raw: "1.5m", want: 90 * time.Second},
		{name: "zero duration", raw: "0s", wantDetail: "must be greater than 0"},
		{name: "bare zero", raw: "0", wantDetail: "must be greater than 0"},
		{name: "negative", raw: "-1ns", wantDetail: "must be greater than 0"},
		{name: "empty", raw: "", wantDetail: "must be a Go duration such as 20s"},
		{name: "bogus", raw: "bogus", wantDetail: "must be a Go duration such as 20s"},
	}
	for _, tc := range positiveCases {
		t.Run("positive "+tc.name, func(t *testing.T) {
			got, err := parsePositiveDuration("train.failure-timeout", tc.raw)
			if tc.wantDetail != "" {
				l0RequireConfigError(t, err, "train.failure-timeout", tc.raw, tc.wantDetail)
				return
			}
			if err != nil {
				t.Fatalf("parsePositiveDuration(%q) error = %v, want nil", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("parsePositiveDuration(%q) = %v, want %v", tc.raw, got, tc.want)
			}
		})
	}

	cleanupCases := []struct {
		name       string
		raw        string
		want       time.Duration
		wantDetail string
	}{
		{name: "exact minimum", raw: "1m", want: time.Minute},
		{name: "sixty seconds", raw: "60s", want: time.Minute},
		{name: "one hour", raw: "1h", want: time.Hour},
		{name: "below minimum", raw: "59s", wantDetail: "must be at least 1m"},
		{name: "one nanosecond below minimum", raw: "59.999999999s", wantDetail: "must be at least 1m"},
		{name: "zero", raw: "0s", wantDetail: "must be at least 1m"},
		{name: "negative", raw: "-1m", wantDetail: "must be at least 1m"},
		{name: "bogus", raw: "bogus", wantDetail: "must be a Go duration such as 1h"},
	}
	for _, tc := range cleanupCases {
		t.Run("cleanup "+tc.name, func(t *testing.T) {
			got, err := parseCleanupInterval("train.cleanup-interval", tc.raw)
			if tc.wantDetail != "" {
				l0RequireConfigError(t, err, "train.cleanup-interval", tc.raw, tc.wantDetail)
				return
			}
			if err != nil {
				t.Fatalf("parseCleanupInterval(%q) error = %v, want nil", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("parseCleanupInterval(%q) = %v, want %v", tc.raw, got, tc.want)
			}
		})
	}
}

// TestL0DurationFormatting checks compact duration formatting used in configuration values.
func TestL0DurationFormatting(t *testing.T) {
	cases := []struct {
		in   time.Duration
		want string
	}{
		{in: 30 * 24 * time.Hour, want: "30d"},
		{in: 24 * time.Hour, want: "1d"},
		{in: 36 * time.Hour, want: "36h"},
		{in: time.Hour, want: "1h"},
		{in: 30 * time.Minute, want: "30m"},
		{in: 20 * time.Second, want: "20s"},
		{in: time.Minute, want: "1m"},
		{in: 90 * time.Second, want: "1m30s"},
		{in: time.Hour + 30*time.Second, want: "1h30s"},
		{in: 1500 * time.Millisecond, want: "1.5s"},
		{in: 0, want: "0s"},
		{in: -30 * time.Minute, want: "-30m"},
		{in: 30*24*time.Hour - time.Nanosecond, want: "719h59m59.999999999s"},
		{in: time.Minute - time.Nanosecond, want: "59.999999999s"},
	}
	for _, tc := range cases {
		if got := formatDuration(tc.in); got != tc.want {
			t.Errorf("formatDuration(%v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// TestL0ResourceConfigValidation checks capacity, timeout, retention, cleanup, and runner-label validation boundaries.
func TestL0ResourceConfigValidation(t *testing.T) {
	cases := []struct {
		name       string
		mutate     func(*Config)
		wantKey    string
		wantValue  string
		wantDetail string
	}{
		{name: "valid base", mutate: func(c *Config) {}},
		{name: "max targets lower boundary", mutate: func(c *Config) { c.MaxTargets = 1 }},
		{name: "max targets upper boundary", mutate: func(c *Config) { c.MaxTargets = 1000 }},
		{name: "capacity lower boundary", mutate: func(c *Config) { c.TrainCapacity = 1 }},
		{name: "poll interval minimum positive", mutate: func(c *Config) { c.PollInterval = time.Nanosecond }},
		{name: "failure timeout minimum positive", mutate: func(c *Config) { c.FailureTimeout = time.Nanosecond }},
		{name: "max concurrent nil means unlimited", mutate: func(c *Config) { c.MaxConcurrentJobs = nil }},
		{name: "max concurrent lower boundary", mutate: func(c *Config) { c.MaxConcurrentJobs = l0PtrInt(1) }},
		{name: "self hosted nil allowed", mutate: func(c *Config) { c.SelfHostedLabels = nil }},
		{name: "self hosted multiple allowed", mutate: func(c *Config) { c.SelfHostedLabels = []string{"linux", "gpu"} }},
		{name: "history retention lower boundary", mutate: func(c *Config) { c.HistoryRetention = 30 * 24 * time.Hour }},
		{name: "event retention lower boundary", mutate: func(c *Config) { c.EventRetention = 30 * 24 * time.Hour }},
		{name: "cleanup interval lower boundary", mutate: func(c *Config) { c.CleanupInterval = time.Minute }},
		{name: "max targets zero", mutate: func(c *Config) { c.MaxTargets = 0 }, wantKey: "train.max-targets", wantValue: "0", wantDetail: "must be between 1 and 1000"},
		{name: "max targets over limit", mutate: func(c *Config) { c.MaxTargets = 1001 }, wantKey: "train.max-targets", wantValue: "1001", wantDetail: "must be between 1 and 1000"},
		{name: "capacity zero", mutate: func(c *Config) { c.TrainCapacity = 0 }, wantKey: "train.train-capacity", wantValue: "0", wantDetail: "must be at least 1"},
		{name: "capacity negative", mutate: func(c *Config) { c.TrainCapacity = -1 }, wantKey: "train.train-capacity", wantValue: "-1", wantDetail: "must be at least 1"},
		{name: "poll interval zero", mutate: func(c *Config) { c.PollInterval = 0 }, wantKey: "train.poll-interval", wantValue: "0s", wantDetail: "must be greater than 0"},
		{name: "poll interval negative", mutate: func(c *Config) { c.PollInterval = -5 * time.Second }, wantKey: "train.poll-interval", wantValue: "-5s", wantDetail: "must be greater than 0"},
		{name: "failure timeout zero", mutate: func(c *Config) { c.FailureTimeout = 0 }, wantKey: "train.failure-timeout", wantValue: "0s", wantDetail: "must be greater than 0"},
		{name: "failure timeout negative", mutate: func(c *Config) { c.FailureTimeout = -2 * time.Minute }, wantKey: "train.failure-timeout", wantValue: "-2m", wantDetail: "must be greater than 0"},
		{name: "max concurrent zero", mutate: func(c *Config) { c.MaxConcurrentJobs = l0PtrInt(0) }, wantKey: "train.max-concurrent-jobs", wantValue: "0", wantDetail: "must be at least 1"},
		{name: "max concurrent negative", mutate: func(c *Config) { c.MaxConcurrentJobs = l0PtrInt(-3) }, wantKey: "train.max-concurrent-jobs", wantValue: "-3", wantDetail: "must be at least 1"},
		{name: "self hosted empty label", mutate: func(c *Config) { c.SelfHostedLabels = []string{""} }, wantKey: "train.self-hosted-labels", wantValue: "", wantDetail: "labels must be non-empty"},
		{name: "self hosted whitespace label", mutate: func(c *Config) { c.SelfHostedLabels = []string{" "} }, wantKey: "train.self-hosted-labels", wantValue: " ", wantDetail: "labels must be non-empty"},
		{name: "self hosted reserved label", mutate: func(c *Config) { c.SelfHostedLabels = []string{"hosted"} }, wantKey: "train.self-hosted-labels", wantValue: "hosted", wantDetail: "must not contain the hosted pool"},
		{name: "self hosted reserved case folded", mutate: func(c *Config) { c.SelfHostedLabels = []string{" Hosted "} }, wantKey: "train.self-hosted-labels", wantValue: " Hosted ", wantDetail: "must not contain the hosted pool"},
		{name: "self hosted duplicate label", mutate: func(c *Config) { c.SelfHostedLabels = []string{"linux", "linux"} }, wantKey: "train.self-hosted-labels", wantValue: "linux", wantDetail: "labels must be unique"},
		{name: "history retention below minimum", mutate: func(c *Config) { c.HistoryRetention = 29 * 24 * time.Hour }, wantKey: "train.history-retention", wantValue: "29d", wantDetail: "must be at least 30d"},
		{name: "history retention just below minimum", mutate: func(c *Config) { c.HistoryRetention = 30*24*time.Hour - time.Nanosecond }, wantKey: "train.history-retention", wantValue: "719h59m59.999999999s", wantDetail: "must be at least 30d"},
		{name: "event retention below minimum", mutate: func(c *Config) { c.EventRetention = 29 * 24 * time.Hour }, wantKey: "train.event-retention", wantValue: "29d", wantDetail: "must be at least 30d"},
		{name: "event retention just below minimum", mutate: func(c *Config) { c.EventRetention = 30*24*time.Hour - time.Nanosecond }, wantKey: "train.event-retention", wantValue: "719h59m59.999999999s", wantDetail: "must be at least 30d"},
		{name: "cleanup interval below minimum", mutate: func(c *Config) { c.CleanupInterval = 59 * time.Second }, wantKey: "train.cleanup-interval", wantValue: "59s", wantDetail: "must be at least 1m"},
		{name: "cleanup interval just below minimum", mutate: func(c *Config) { c.CleanupInterval = time.Minute - time.Nanosecond }, wantKey: "train.cleanup-interval", wantValue: "59.999999999s", wantDetail: "must be at least 1m"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := l0BaseValidConfig()
			tc.mutate(&cfg)
			err := cfg.validate()
			if tc.wantKey == "" {
				if err != nil {
					t.Fatalf("Config.validate() error = %v, want nil", err)
				}
				return
			}
			l0RequireConfigError(t, err, tc.wantKey, tc.wantValue, tc.wantDetail)
		})
	}
}
