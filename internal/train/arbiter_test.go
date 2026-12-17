package train

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/github"
)

func arbiterTestPtr(value int) *int {
	copied := value
	return &copied
}

func arbiterTestSnapshot(selfHosted map[string]runnerCapacity, hostedInProgress int, max *int) capacitySnapshot {
	return capacitySnapshot{
		SelfHosted:        selfHosted,
		HostedInProgress:  hostedInProgress,
		MaxConcurrentJobs: cloneInt(max),
		PoolConflicts:     map[string]bool{},
	}
}

func arbiterTestSameIntPtr(left, right *int) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

func arbiterTestRequireResource(t *testing.T, got, want ResourceSnapshot) {
	t.Helper()
	if got.Online != want.Online || got.Busy != want.Busy || got.Pending != want.Pending {
		t.Fatalf("resource snapshot = online %d busy %d pending %d; want online %d busy %d pending %d",
			got.Online, got.Busy, got.Pending, want.Online, want.Busy, want.Pending)
	}
	if !arbiterTestSameIntPtr(got.Available, want.Available) {
		t.Fatalf("available = %v; want %v", arbiterTestIntValue(got.Available), arbiterTestIntValue(want.Available))
	}
	if !arbiterTestSameIntPtr(got.MaxConcurrentJobs, want.MaxConcurrentJobs) {
		t.Fatalf("max_concurrent_jobs = %v; want %v", arbiterTestIntValue(got.MaxConcurrentJobs), arbiterTestIntValue(want.MaxConcurrentJobs))
	}
	if !arbiterTestSameIntPtr(got.InProgress, want.InProgress) {
		t.Fatalf("in_progress = %v; want %v", arbiterTestIntValue(got.InProgress), arbiterTestIntValue(want.InProgress))
	}
}

func arbiterTestIntValue(value *int) any {
	if value == nil {
		return nil
	}
	return *value
}

func arbiterTestReservation(a *arbiter, target string, segmentID int, pool string) (arbiterReservation, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	reservation, ok := a.reservations[arbiterReservationKey{Target: target, SegmentID: segmentID, Pool: pool}]
	if !ok {
		return arbiterReservation{}, false
	}
	return *reservation, true
}

// TestArbiterResourceView checks capacity formulas, unlimited hosted availability, and visible reservation accounting.
func TestArbiterResourceView(t *testing.T) {
	tests := []struct {
		name          string
		labels        []string
		max           *int
		snapshot      capacitySnapshot
		candidate     segmentCandidate
		laterSnapshot *capacitySnapshot
		observeJobs   []github.Job
		wantGranted   bool
		wantView      map[string]ResourceSnapshot
	}{
		{
			name:        "self-hosted available subtracts pending",
			labels:      []string{"linux"},
			snapshot:    arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 2}}, 0, nil),
			candidate:   segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"linux": 2}},
			wantGranted: true,
			wantView: map[string]ResourceSnapshot{
				"linux":  {Online: 5, Busy: 2, Pending: 2, Available: arbiterTestPtr(1)},
				"hosted": {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: arbiterTestPtr(0)},
			},
		},
		{
			name:        "hosted available subtracts pending",
			max:         arbiterTestPtr(10),
			snapshot:    arbiterTestSnapshot(nil, 3, arbiterTestPtr(10)),
			candidate:   segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"hosted": 2}},
			wantGranted: true,
			wantView: map[string]ResourceSnapshot{
				"hosted": {Pending: 2, Available: arbiterTestPtr(5), MaxConcurrentJobs: arbiterTestPtr(10), InProgress: arbiterTestPtr(3)},
			},
		},
		{
			name:        "hosted unlimited available is null and does not block",
			snapshot:    arbiterTestSnapshot(nil, 4, nil),
			candidate:   segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"hosted": 10}},
			wantGranted: true,
			wantView: map[string]ResourceSnapshot{
				"hosted": {Pending: 10, Available: nil, MaxConcurrentJobs: nil, InProgress: arbiterTestPtr(4)},
			},
		},
		{
			name:        "configured hosted limit survives snapshot without max",
			max:         arbiterTestPtr(3),
			snapshot:    arbiterTestSnapshot(nil, 1, nil),
			candidate:   segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"hosted": 1}},
			wantGranted: true,
			wantView: map[string]ResourceSnapshot{
				"hosted": {Pending: 1, Available: arbiterTestPtr(1), MaxConcurrentJobs: arbiterTestPtr(3), InProgress: arbiterTestPtr(1)},
			},
		},
		{
			name:        "self-hosted visible is not deducted again",
			labels:      []string{"linux"},
			snapshot:    arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 1}}, 0, nil),
			candidate:   segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"linux": 2}},
			wantGranted: true,
			laterSnapshot: &capacitySnapshot{
				SelfHosted:    map[string]runnerCapacity{"linux": {Online: 5, Busy: 3}},
				PoolConflicts: map[string]bool{},
			},
			observeJobs: []github.Job{{ID: 1, Status: "in_progress", Labels: []string{"self-hosted", "linux"}}},
			wantView: map[string]ResourceSnapshot{
				"linux":  {Online: 5, Busy: 3, Pending: 0, Available: arbiterTestPtr(2)},
				"hosted": {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: arbiterTestPtr(0)},
			},
		},
		{
			name:        "hosted visible is not deducted again",
			max:         arbiterTestPtr(10),
			snapshot:    arbiterTestSnapshot(nil, 3, arbiterTestPtr(10)),
			candidate:   segmentCandidate{Target: "main", SegmentID: 1, Pools: map[string]int{"hosted": 2}},
			wantGranted: true,
			laterSnapshot: &capacitySnapshot{
				HostedInProgress:  5,
				MaxConcurrentJobs: arbiterTestPtr(10),
				PoolConflicts:     map[string]bool{},
			},
			observeJobs: []github.Job{{ID: 1, Status: "queued", Labels: []string{"ubuntu-latest"}}},
			wantView: map[string]ResourceSnapshot{
				"hosted": {Pending: 0, Available: arbiterTestPtr(5), MaxConcurrentJobs: arbiterTestPtr(10), InProgress: arbiterTestPtr(5)},
			},
		},
	}
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := newArbiter(tt.labels, tt.max)
			a.UpdateSnapshot(tt.snapshot)
			a.Submit(tt.candidate)
			results := a.Admit(now)
			if len(results) != 1 {
				t.Fatalf("Admit() returned %d decisions; want 1", len(results))
			}
			if results[0].Granted != tt.wantGranted {
				t.Fatalf("Admit().Granted = %v; want %v", results[0].Granted, tt.wantGranted)
			}
			if tt.laterSnapshot != nil {
				a.UpdateSnapshot(*tt.laterSnapshot)
			}
			if len(tt.observeJobs) > 0 {
				a.ObserveJobs(tt.candidate.Target, int64(tt.candidate.SegmentID), 7, tt.observeJobs, now)
			}
			view := a.ResourceView()
			if len(view) != len(tt.wantView) {
				t.Fatalf("ResourceView() has %d pools; want %d (%v)", len(view), len(tt.wantView), view)
			}
			for pool, want := range tt.wantView {
				got, ok := view[pool]
				if !ok {
					t.Fatalf("ResourceView() missing pool %q", pool)
				}
				arbiterTestRequireResource(t, got, want)
			}
		})
	}
}

// TestArbiterPendingVisibility checks the positive and negative conditions for pending-to-visible transitions.
func TestArbiterPendingVisibility(t *testing.T) {
	tests := []struct {
		name          string
		labels        []string
		max           *int
		snapshot      capacitySnapshot
		pools         map[string]int
		jobs          []github.Job
		wantState     string
		wantPending   int
		poolToInspect string
	}{
		{
			name:          "hosted queued converts when snapshot counts it",
			max:           arbiterTestPtr(4),
			snapshot:      arbiterTestSnapshot(nil, 2, arbiterTestPtr(4)),
			pools:         map[string]int{"hosted": 1},
			jobs:          []github.Job{{ID: 1, Status: "queued", Labels: []string{"ubuntu-latest"}}},
			poolToInspect: "hosted",
			wantState:     arbiterVisibleState,
			wantPending:   0,
		},
		{
			name:          "hosted in_progress converts when snapshot counts it",
			max:           arbiterTestPtr(4),
			snapshot:      arbiterTestSnapshot(nil, 1, arbiterTestPtr(4)),
			pools:         map[string]int{"hosted": 1},
			jobs:          []github.Job{{ID: 1, Status: "in_progress", Labels: []string{"ubuntu-latest"}}},
			poolToInspect: "hosted",
			wantState:     arbiterVisibleState,
			wantPending:   0,
		},
		{
			name:          "hosted queued stays pending when snapshot is empty",
			max:           arbiterTestPtr(4),
			snapshot:      arbiterTestSnapshot(nil, 0, arbiterTestPtr(4)),
			pools:         map[string]int{"hosted": 1},
			jobs:          []github.Job{{ID: 1, Status: "queued", Labels: []string{"ubuntu-latest"}}},
			poolToInspect: "hosted",
			wantState:     arbiterPendingState,
			wantPending:   1,
		},
		{
			name:          "hosted completed stays pending",
			max:           arbiterTestPtr(4),
			snapshot:      arbiterTestSnapshot(nil, 2, arbiterTestPtr(4)),
			pools:         map[string]int{"hosted": 1},
			jobs:          []github.Job{{ID: 1, Status: "completed", Labels: []string{"ubuntu-latest"}}},
			poolToInspect: "hosted",
			wantState:     arbiterPendingState,
			wantPending:   1,
		},
		{
			name:          "self-hosted in_progress converts when runner busy includes it",
			labels:        []string{"linux"},
			snapshot:      arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 1}}, 0, nil),
			pools:         map[string]int{"linux": 1},
			jobs:          []github.Job{{ID: 1, Status: "in_progress", Labels: []string{"self-hosted", "linux"}}},
			poolToInspect: "linux",
			wantState:     arbiterVisibleState,
			wantPending:   0,
		},
		{
			name:          "self-hosted in_progress stays pending without busy runner",
			labels:        []string{"linux"},
			snapshot:      arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}}, 0, nil),
			pools:         map[string]int{"linux": 1},
			jobs:          []github.Job{{ID: 1, Status: "in_progress", Labels: []string{"self-hosted", "linux"}}},
			poolToInspect: "linux",
			wantState:     arbiterPendingState,
			wantPending:   1,
		},
		{
			name:          "self-hosted queued stays pending",
			labels:        []string{"linux"},
			snapshot:      arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 1}}, 0, nil),
			pools:         map[string]int{"linux": 1},
			jobs:          []github.Job{{ID: 1, Status: "queued", Labels: []string{"self-hosted", "linux"}}},
			poolToInspect: "linux",
			wantState:     arbiterPendingState,
			wantPending:   1,
		},
		{
			name:          "run or check-run visibility alone does not convert",
			labels:        []string{"linux"},
			max:           arbiterTestPtr(4),
			snapshot:      arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 1}}, 2, arbiterTestPtr(4)),
			pools:         map[string]int{"linux": 1},
			jobs:          nil,
			poolToInspect: "linux",
			wantState:     arbiterPendingState,
			wantPending:   1,
		},
	}
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := newArbiter(tt.labels, tt.max)
			a.UpdateSnapshot(tt.snapshot)
			a.Submit(segmentCandidate{Target: "main", SegmentID: 1, Pools: tt.pools})
			results := a.Admit(now)
			if len(results) != 1 || !results[0].Granted {
				t.Fatalf("Admit() = %+v; want one granted decision", results)
			}
			a.ObserveJobs("main", 1, 55, tt.jobs, now)
			reservation, ok := arbiterTestReservation(a, "main", 1, tt.poolToInspect)
			if !ok {
				t.Fatalf("reservation for pool %q is missing", tt.poolToInspect)
			}
			if reservation.State != tt.wantState {
				t.Fatalf("reservation state = %q; want %q", reservation.State, tt.wantState)
			}
			view := a.ResourceView()
			if view[tt.poolToInspect].Pending != tt.wantPending {
				t.Fatalf("pending = %d; want %d", view[tt.poolToInspect].Pending, tt.wantPending)
			}
		})
	}
}

// TestArbiterAdmissionOrdering checks urgent priority, accepted_at ordering, tie-breakers, and no oversell.
func TestArbiterAdmissionOrdering(t *testing.T) {
	a := newArbiter([]string{"linux"}, nil)
	a.UpdateSnapshot(arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}}, 0, nil))
	base := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	candidates := []segmentCandidate{
		{Target: "zeta", SegmentID: 1, Kind: "segment", AcceptedAt: base.Add(2 * time.Minute)},
		{Target: "main", SegmentID: 2, Kind: "segment", AcceptedAt: base.Add(time.Minute)},
		{Target: "alpha", SegmentID: 1, Kind: "segment", AcceptedAt: base.Add(time.Minute)},
		{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: base.Add(time.Minute)},
		{Target: "omega", SegmentID: 5, Kind: "urgent", AcceptedAt: base.Add(9 * time.Minute)},
	}
	for _, candidate := range candidates {
		a.Submit(candidate)
	}
	results := a.Admit(base.Add(10 * time.Minute))
	wantOrder := []struct {
		target    string
		segmentID int
		granted   bool
	}{
		{target: "omega", segmentID: 5, granted: true},
		{target: "alpha", segmentID: 1, granted: true},
		{target: "main", segmentID: 1, granted: false},
		{target: "main", segmentID: 2, granted: false},
		{target: "zeta", segmentID: 1, granted: false},
	}
	if len(results) != len(wantOrder) {
		t.Fatalf("Admit() returned %d decisions; want %d", len(results), len(wantOrder))
	}
	for index, want := range wantOrder {
		got := results[index]
		if got.Target != want.target || got.SegmentID != want.segmentID {
			t.Fatalf("decision %d = %s/%d; want %s/%d", index, got.Target, got.SegmentID, want.target, want.segmentID)
		}
		if got.Granted != want.granted {
			t.Fatalf("decision %d granted = %v; want %v", index, got.Granted, want.granted)
		}
		if !want.granted && got.BlockedDetail != "pool=linux demand=1 available=0" {
			t.Fatalf("decision %d blocked detail = %q; want pool=linux demand=1 available=0", index, got.BlockedDetail)
		}
	}
	view := a.ResourceView()["linux"]
	arbiterTestRequireResource(t, view, ResourceSnapshot{Online: 2, Busy: 0, Pending: 2, Available: arbiterTestPtr(0)})
}

// TestArbiterAdmissionSkipsNonFitting checks that a non-fitting segment is skipped for later candidates.
func TestArbiterAdmissionSkipsNonFitting(t *testing.T) {
	a := newArbiter([]string{"linux"}, nil)
	a.UpdateSnapshot(arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 1, Busy: 0}}, 0, nil))
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	a.Submit(segmentCandidate{Target: "main", SegmentID: 1, AcceptedAt: now.Add(time.Minute), Pools: map[string]int{"linux": 2}})
	a.Submit(segmentCandidate{Target: "main", SegmentID: 2, AcceptedAt: now.Add(2 * time.Minute), Pools: map[string]int{"linux": 1}})
	results := a.Admit(now)
	if len(results) != 2 {
		t.Fatalf("Admit() returned %d decisions; want 2", len(results))
	}
	if results[0].SegmentID != 1 || results[0].Granted || results[0].BlockedDetail != "pool=linux demand=2 available=1" {
		t.Fatalf("first decision = %+v; want segment 1 denied with pool=linux demand=2 available=1", results[0])
	}
	if results[1].SegmentID != 2 || !results[1].Granted {
		t.Fatalf("second decision = %+v; want segment 2 granted", results[1])
	}
}

// TestArbiterCrossTargetNoOversell checks shared capacity across targets and admission after release.
func TestArbiterCrossTargetNoOversell(t *testing.T) {
	a := newArbiter([]string{"linux"}, nil)
	a.UpdateSnapshot(arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 1, Busy: 0}}, 0, nil))
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	a.Submit(segmentCandidate{Target: "main", SegmentID: 1, AcceptedAt: now})
	a.Submit(segmentCandidate{Target: "integ", SegmentID: 1, AcceptedAt: now.Add(time.Second)})
	first := a.Admit(now)
	if len(first) != 2 || !first[0].Granted || first[1].Granted {
		t.Fatalf("first Admit() = %+v; want main granted and integ denied", first)
	}
	if got := a.ResourceView()["linux"].Pending; got != 1 {
		t.Fatalf("pending after first round = %d; want 1", got)
	}
	a.Release("main", 1)
	a.Submit(segmentCandidate{Target: "integ", SegmentID: 1, AcceptedAt: now.Add(time.Second)})
	second := a.Admit(now.Add(2 * time.Second))
	if len(second) != 1 || !second[0].Granted || second[0].Target != "integ" {
		t.Fatalf("second Admit() = %+v; want integ granted after release", second)
	}
	view := a.ResourceView()["linux"]
	arbiterTestRequireResource(t, view, ResourceSnapshot{Online: 1, Busy: 0, Pending: 1, Available: arbiterTestPtr(0)})
}

// TestArbiterPoolConflicts checks runner and job-label conflicts and their clearing.
func TestArbiterPoolConflicts(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	t.Run("snapshot runner conflict blocks conflicted pool", func(t *testing.T) {
		a := newArbiter([]string{"linux"}, arbiterTestPtr(2))
		snapshot := arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}}, 0, arbiterTestPtr(2))
		snapshot.PoolConflicts["linux"] = true
		a.UpdateSnapshot(snapshot)
		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, AcceptedAt: now})
		a.Submit(segmentCandidate{Target: "main", SegmentID: 2, AcceptedAt: now.Add(time.Second), Pools: map[string]int{"hosted": 1}})
		results := a.Admit(now)
		if len(results) != 2 {
			t.Fatalf("Admit() returned %d decisions; want 2", len(results))
		}
		if results[0].Granted || results[0].BlockedDetail != "pool_conflict" {
			t.Fatalf("estimate decision = %+v; want denied with pool_conflict", results[0])
		}
		if !results[1].Granted {
			t.Fatalf("hosted-only decision = %+v; want granted", results[1])
		}
	})

	jobConflictCases := []struct {
		name   string
		labels []string
	}{
		{name: "zero configured matches", labels: []string{"self-hosted", "other"}},
		{name: "multiple configured matches", labels: []string{"linux", "gpu"}},
	}
	for _, tt := range jobConflictCases {
		t.Run("job label conflict "+tt.name, func(t *testing.T) {
			a := newArbiter([]string{"linux", "gpu"}, nil)
			a.UpdateSnapshot(arbiterTestSnapshot(map[string]runnerCapacity{
				"linux": {Online: 4, Busy: 0},
				"gpu":   {Online: 4, Busy: 0},
			}, 0, nil))
			a.ObserveJobs("main", 1, 100, []github.Job{{ID: 10, Status: "in_progress", Labels: tt.labels}}, now)
			a.Submit(segmentCandidate{Target: "main", SegmentID: 1, AcceptedAt: now})
			results := a.Admit(now)
			if len(results) != 1 || results[0].Granted || results[0].BlockedDetail != "pool_conflict" {
				t.Fatalf("Admit() = %+v; want denied with pool_conflict", results)
			}
			a.Release("main", 1)
			a.Submit(segmentCandidate{Target: "main", SegmentID: 1, AcceptedAt: now})
			recovered := a.Admit(now.Add(time.Second))
			if len(recovered) != 1 || !recovered[0].Granted {
				t.Fatalf("Admit() after release = %+v; want granted", recovered)
			}
		})
	}

	t.Run("valid single match clears conflict", func(t *testing.T) {
		a := newArbiter([]string{"linux"}, nil)
		a.UpdateSnapshot(arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}}, 0, nil))
		a.ObserveJobs("main", 1, 100, []github.Job{{ID: 10, Status: "in_progress", Labels: []string{"self-hosted"}}}, now)
		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, AcceptedAt: now})
		if results := a.Admit(now); len(results) != 1 || results[0].Granted {
			t.Fatalf("Admit() with conflict = %+v; want denied", results)
		}
		a.ObserveJobs("main", 1, 101, []github.Job{{ID: 11, Status: "in_progress", Labels: []string{"self-hosted", "linux"}}}, now)
		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, AcceptedAt: now})
		results := a.Admit(now.Add(time.Second))
		if len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit() after valid jobs = %+v; want granted", results)
		}
		if !reflect.DeepEqual(results[0].Pools, map[string]int{"linux": 1}) {
			t.Fatalf("admitted pools = %v; want map[linux:1]", results[0].Pools)
		}
	})
}

// TestArbiterDemandEstimateAndUpdate checks first-run estimates and observed demand updates.
func TestArbiterDemandEstimateAndUpdate(t *testing.T) {
	estimateCases := []struct {
		name      string
		labels    []string
		max       *int
		snapshot  capacitySnapshot
		wantPools map[string]int
	}{
		{
			name:   "limited hosted and every self-hosted label",
			labels: []string{"linux", "gpu"},
			max:    arbiterTestPtr(3),
			snapshot: arbiterTestSnapshot(map[string]runnerCapacity{
				"linux": {Online: 2, Busy: 0},
				"gpu":   {Online: 2, Busy: 0},
			}, 0, arbiterTestPtr(3)),
			wantPools: map[string]int{"hosted": 1, "linux": 1, "gpu": 1},
		},
		{
			name:   "unlimited hosted omitted",
			labels: []string{"linux"},
			snapshot: arbiterTestSnapshot(map[string]runnerCapacity{
				"linux": {Online: 1, Busy: 0},
			}, 0, nil),
			wantPools: map[string]int{"linux": 1},
		},
	}
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	for _, tt := range estimateCases {
		t.Run(tt.name, func(t *testing.T) {
			a := newArbiter(tt.labels, tt.max)
			a.UpdateSnapshot(tt.snapshot)
			a.Submit(segmentCandidate{Target: "main", SegmentID: 1, AcceptedAt: now})
			results := a.Admit(now)
			if len(results) != 1 || !results[0].Granted {
				t.Fatalf("Admit() = %+v; want granted", results)
			}
			if !reflect.DeepEqual(results[0].Pools, tt.wantPools) {
				t.Fatalf("admitted pools = %v; want %v", results[0].Pools, tt.wantPools)
			}
		})
	}

	t.Run("observed jobs update demand and release extras", func(t *testing.T) {
		a := newArbiter([]string{"linux", "gpu"}, arbiterTestPtr(3))
		a.UpdateSnapshot(arbiterTestSnapshot(map[string]runnerCapacity{
			"linux": {Online: 3, Busy: 1},
			"gpu":   {Online: 2, Busy: 0},
		}, 1, arbiterTestPtr(3)))
		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, AcceptedAt: now})
		first := a.Admit(now)
		if len(first) != 1 || !first[0].Granted {
			t.Fatalf("first Admit() = %+v; want granted", first)
		}
		if !reflect.DeepEqual(first[0].Pools, map[string]int{"hosted": 1, "linux": 1, "gpu": 1}) {
			t.Fatalf("estimate pools = %v; want hosted/linux/gpu each 1", first[0].Pools)
		}
		a.ObserveJobs("main", 1, 42, []github.Job{
			{ID: 1, Status: "queued", Labels: []string{"ubuntu-latest"}},
			{ID: 2, Status: "in_progress", Labels: []string{"self-hosted", "linux"}},
		}, now)
		view := a.ResourceView()
		if view["hosted"].Pending != 0 || view["linux"].Pending != 0 || view["gpu"].Pending != 0 {
			t.Fatalf("pending after observation = hosted %d linux %d gpu %d; want all zero", view["hosted"].Pending, view["linux"].Pending, view["gpu"].Pending)
		}
		if _, ok := arbiterTestReservation(a, "main", 1, "gpu"); ok {
			t.Fatal("gpu reservation was not released after observing actual jobs")
		}

		a.Submit(segmentCandidate{Target: "main", SegmentID: 2, AcceptedAt: now.Add(time.Second)})
		second := a.Admit(now.Add(time.Second))
		if len(second) != 1 || !second[0].Granted {
			t.Fatalf("second Admit() = %+v; want granted", second)
		}
		if !reflect.DeepEqual(second[0].Pools, map[string]int{"hosted": 1, "linux": 1}) {
			t.Fatalf("second admission pools = %v; want recorded demand hosted/linux each 1", second[0].Pools)
		}

		a.ObserveJobs("main", 2, 43, []github.Job{
			{ID: 3, Status: "in_progress", Labels: []string{"linux"}},
			{ID: 4, Status: "queued", Labels: []string{"linux"}},
		}, now.Add(2*time.Second))
		a.Submit(segmentCandidate{Target: "main", SegmentID: 3, AcceptedAt: now.Add(3 * time.Second)})
		third := a.Admit(now.Add(3 * time.Second))
		if len(third) != 1 || !third[0].Granted {
			t.Fatalf("third Admit() = %+v; want granted with updated linux demand", third)
		}
		if !reflect.DeepEqual(third[0].Pools, map[string]int{"linux": 2}) {
			t.Fatalf("third admission pools = %v; want map[linux:2]", third[0].Pools)
		}
	})
}

// TestArbiterPendingExpiry checks three-cycle expiry of pending reservations and visible retention.
func TestArbiterPendingExpiry(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	pollInterval := 20 * time.Second

	t.Run("pending expiry retains occupancy until reconciled", func(t *testing.T) {
		a := newArbiter([]string{"linux"}, nil)
		a.UpdateSnapshot(arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 1, Busy: 0}}, 0, nil))
		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, Kind: "urgent", AcceptedAt: now, Pools: map[string]int{"linux": 1}})
		if results := a.Admit(now); len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit() = %+v; want granted", results)
		}
		if got := a.ExpirePending(now.Add(2*pollInterval), pollInterval); len(got) != 0 {
			t.Fatalf("ExpirePending(two cycles) = %+v; want none", got)
		}
		if view := a.ResourceView()["linux"]; view.Pending != 1 {
			t.Fatalf("pending after two cycles = %d; want 1", view.Pending)
		}
		expiredAt := now.Add(3*pollInterval + time.Second)
		expired := a.ExpirePending(expiredAt, pollInterval)
		if len(expired) != 1 {
			t.Fatalf("ExpirePending(over three cycles) returned %d candidates; want 1", len(expired))
		}
		want := segmentCandidate{Target: "main", SegmentID: 1, Kind: "urgent", AcceptedAt: now, Pools: map[string]int{"linux": 1}}
		if !reflect.DeepEqual(expired[0], want) {
			t.Fatalf("expired candidate = %+v; want %+v", expired[0], want)
		}
		reservation, ok := arbiterTestReservation(a, "main", 1, "linux")
		if !ok || reservation.State != arbiterPendingState {
			t.Fatalf("reservation after expiry = %+v ok=%v; want pending and still counted", reservation, ok)
		}
		view := a.ResourceView()["linux"]
		arbiterTestRequireResource(t, view, ResourceSnapshot{Online: 1, Busy: 0, Pending: 1, Available: arbiterTestPtr(0)})
		a.Submit(segmentCandidate{Target: "main", SegmentID: 2, Kind: "segment", AcceptedAt: expiredAt, Pools: map[string]int{"linux": 1}})
		if results := a.Admit(expiredAt); len(results) != 1 || results[0].Granted {
			t.Fatalf("Admit() after expiry = %+v; want second segment denied by retained occupancy", results)
		}
		if got := a.ResourceView()["linux"].Pending; got != 1 {
			t.Fatalf("pending after denied second admission = %d; want 1", got)
		}
	})

	t.Run("visible reservations never expire", func(t *testing.T) {
		a := newArbiter([]string{"linux"}, nil)
		a.UpdateSnapshot(arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 1}}, 0, nil))
		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, AcceptedAt: now, Pools: map[string]int{"linux": 1}})
		if results := a.Admit(now); len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit() = %+v; want granted", results)
		}
		a.ObserveJobs("main", 1, 20, []github.Job{{ID: 1, Status: "in_progress", Labels: []string{"linux"}}}, now)
		reservation, ok := arbiterTestReservation(a, "main", 1, "linux")
		if !ok || reservation.State != arbiterVisibleState {
			t.Fatalf("reservation = %+v, ok=%v; want visible", reservation, ok)
		}
		if expired := a.ExpirePending(now.Add(10*time.Hour), pollInterval); len(expired) != 0 {
			t.Fatalf("ExpirePending(visible) = %+v; want none", expired)
		}
		if _, ok := arbiterTestReservation(a, "main", 1, "linux"); !ok {
			t.Fatal("visible reservation was expired")
		}
	})
}

// TestArbiterPendingExpiryObservation checks expired pending reservations survive empty observations and transition to visible without duplicates.
func TestArbiterPendingExpiryObservation(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	pollInterval := 20 * time.Second
	expiredAt := now.Add(3*pollInterval + time.Second)

	t.Run("empty jobs retain expired reservation", func(t *testing.T) {
		a := newArbiter(nil, arbiterTestPtr(1))
		a.UpdateSnapshot(arbiterTestSnapshot(nil, 0, arbiterTestPtr(1)))
		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: now, Pools: map[string]int{arbiterHostedPool: 1}})
		if results := a.Admit(now); len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit() = %+v; want granted", results)
		}
		if expired := a.ExpirePending(expiredAt, pollInterval); len(expired) != 1 {
			t.Fatalf("ExpirePending() = %+v; want one candidate", expired)
		}
		a.ObserveJobs("main", 1, 55, nil, expiredAt)
		if reservation, ok := arbiterTestReservation(a, "main", 1, arbiterHostedPool); !ok || reservation.State != arbiterPendingState {
			t.Fatalf("reservation after empty observation = %+v ok=%v; want pending", reservation, ok)
		}
		hosted := a.ResourceView()[arbiterHostedPool]
		if hosted.Pending != 1 || hosted.Available == nil || *hosted.Available != 0 {
			t.Fatalf("hosted view after empty observation = %+v; want pending=1 available=0", hosted)
		}
	})

	t.Run("visible jobs reuse expired reservation without duplicate", func(t *testing.T) {
		a := newArbiter(nil, arbiterTestPtr(1))
		a.UpdateSnapshot(arbiterTestSnapshot(nil, 0, arbiterTestPtr(1)))
		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: now, Pools: map[string]int{arbiterHostedPool: 1}})
		if results := a.Admit(now); len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit() = %+v; want granted", results)
		}
		if expired := a.ExpirePending(expiredAt, pollInterval); len(expired) != 1 {
			t.Fatalf("ExpirePending() = %+v; want one candidate", expired)
		}
		a.UpdateSnapshot(arbiterTestSnapshot(nil, 1, arbiterTestPtr(1)))
		a.ObserveJobs("main", 1, 55, []github.Job{{ID: 7, Status: "in_progress", Labels: []string{"ubuntu-latest"}}}, expiredAt)
		a.ObserveJobs("main", 1, 55, []github.Job{{ID: 7, Status: "in_progress", Labels: []string{"ubuntu-latest"}}}, expiredAt.Add(time.Second))
		reservation, ok := arbiterTestReservation(a, "main", 1, arbiterHostedPool)
		if !ok || reservation.State != arbiterVisibleState || reservation.Demand != 1 || reservation.RunID != 55 || reservation.Expired {
			t.Fatalf("reservation after visible observation = %+v ok=%v; want visible demand=1 run=55 not expired", reservation, ok)
		}
		if candidates := a.ExpiredCandidates("main"); len(candidates) != 0 {
			t.Fatalf("ExpiredCandidates() after visible observation = %+v; want none", candidates)
		}
		if count := l0ReservationCount(a); count != 1 {
			t.Fatalf("reservation count after visible observation = %d; want 1", count)
		}
		hosted := a.ResourceView()[arbiterHostedPool]
		if hosted.Pending != 0 || hosted.Available == nil || *hosted.Available != 0 || hosted.InProgress == nil || *hosted.InProgress != 1 {
			t.Fatalf("hosted view after visible observation = %+v; want pending=0 available=0 in_progress=1", hosted)
		}
	})
}

// TestArbiterExpiredReconciliation checks expired reservations are restored with a refreshed window and recreated after loss.
func TestArbiterExpiredReconciliation(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	pollInterval := 20 * time.Second
	expiredAt := now.Add(3*pollInterval + time.Second)

	fixedClock := func(at time.Time) func() time.Time {
		return func() time.Time { return at }
	}
	alwaysActive := func(int) (bool, error) { return true, nil }

	t.Run("confirm restores pending and refreshes window", func(t *testing.T) {
		a := newArbiter(nil, arbiterTestPtr(1))
		a.UpdateSnapshot(arbiterTestSnapshot(nil, 0, arbiterTestPtr(1)))
		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: now, Pools: map[string]int{arbiterHostedPool: 1}})
		if results := a.Admit(now); len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit() = %+v; want granted", results)
		}
		if expired := a.ExpirePending(expiredAt, pollInterval); len(expired) != 1 {
			t.Fatalf("ExpirePending() = %+v; want one candidate", expired)
		}
		candidates := a.ExpiredCandidates("main")
		if len(candidates) != 1 || candidates[0].SegmentID != 1 {
			t.Fatalf("ExpiredCandidates() = %+v; want segment 1", candidates)
		}
		reconcileAt := expiredAt.Add(time.Second)
		if err := a.ReconcileExpired("main", candidates, fixedClock(reconcileAt), alwaysActive); err != nil {
			t.Fatalf("ReconcileExpired() error = %v", err)
		}
		if got := a.ExpiredCandidates("main"); len(got) != 0 {
			t.Fatalf("ExpiredCandidates() after restore = %+v; want none", got)
		}
		reservation, ok := arbiterTestReservation(a, "main", 1, arbiterHostedPool)
		if !ok || reservation.State != arbiterPendingState || !reservation.CreatedAt.Equal(reconcileAt) {
			t.Fatalf("reservation after restore = %+v ok=%v; want pending refreshed at %v", reservation, ok, reconcileAt)
		}
		arbiterTestRequireResource(t, a.ResourceView()[arbiterHostedPool], ResourceSnapshot{Pending: 1, Available: arbiterTestPtr(0), MaxConcurrentJobs: arbiterTestPtr(1), InProgress: arbiterTestPtr(0)})
		if expired := a.ExpirePending(reconcileAt.Add(3*pollInterval), pollInterval); len(expired) != 0 {
			t.Fatalf("ExpirePending(refreshed window) = %+v; want none", expired)
		}
	})

	t.Run("released production-shaped candidate is not rebuilt and re-admits with history", func(t *testing.T) {
		max := arbiterTestPtr(4)
		a := newArbiter([]string{"linux", "gpu"}, max)
		a.UpdateSnapshot(arbiterTestSnapshot(map[string]runnerCapacity{
			"linux": {Online: 3, Busy: 0},
			"gpu":   {Online: 2, Busy: 0},
		}, 0, max))
		a.ObserveJobs("main", 99, 70, []github.Job{
			{ID: 1, Status: "queued", Labels: []string{"ubuntu-latest"}},
			{ID: 2, Status: "in_progress", Labels: []string{"ubuntu-latest"}},
			{ID: 3, Status: "in_progress", Labels: []string{"self-hosted", "linux"}},
			{ID: 4, Status: "in_progress", Labels: []string{"self-hosted", "gpu"}},
		}, now)
		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: now})
		results := a.Admit(now)
		if len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit() = %+v; want granted", results)
		}
		wantPools := map[string]int{arbiterHostedPool: 2, "linux": 1, "gpu": 1}
		if !reflect.DeepEqual(results[0].Pools, wantPools) {
			t.Fatalf("admitted pools = %v; want %v", results[0].Pools, wantPools)
		}
		expired := a.ExpirePending(expiredAt, pollInterval)
		if len(expired) != 1 {
			t.Fatalf("ExpirePending() = %+v; want one candidate", expired)
		}
		if expired[0].Pools != nil {
			t.Fatalf("expired candidate pools = %v; want production-shaped nil pools", expired[0].Pools)
		}
		a.Release("main", 1)
		reconcileAt := expiredAt.Add(time.Second)
		if err := a.ReconcileExpired("main", expired, fixedClock(reconcileAt), alwaysActive); err != nil {
			t.Fatalf("ReconcileExpired() error = %v", err)
		}
		if count := l0ReservationCount(a); count != 0 {
			t.Fatalf("reservation count after released candidate reconcile = %d; want 0", count)
		}
		view := a.ResourceView()
		arbiterTestRequireResource(t, view[arbiterHostedPool], ResourceSnapshot{Pending: 0, Available: arbiterTestPtr(4), MaxConcurrentJobs: arbiterTestPtr(4), InProgress: arbiterTestPtr(0)})
		arbiterTestRequireResource(t, view["linux"], ResourceSnapshot{Online: 3, Busy: 0, Pending: 0, Available: arbiterTestPtr(3)})
		arbiterTestRequireResource(t, view["gpu"], ResourceSnapshot{Online: 2, Busy: 0, Pending: 0, Available: arbiterTestPtr(2)})

		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: now.Add(time.Second)})
		results = a.Admit(reconcileAt)
		if len(results) != 1 || !results[0].Granted || !reflect.DeepEqual(results[0].Pools, wantPools) {
			t.Fatalf("Admit() after released candidate reconcile = %+v; want granted pools %v", results, wantPools)
		}
		for pool, demand := range wantPools {
			reservation, ok := arbiterTestReservation(a, "main", 1, pool)
			if !ok || reservation.State != arbiterPendingState || reservation.Expired || reservation.Demand != demand || !reservation.CreatedAt.Equal(reconcileAt) {
				t.Fatalf("re-admitted reservation %s = %+v ok=%v; want pending unexpired demand %d created at %v", pool, reservation, ok, demand, reconcileAt)
			}
		}
		a.Release("main", 1)
		if count := l0ReservationCount(a); count != 0 {
			t.Fatalf("reservation count after release = %d; want 0", count)
		}
	})

	t.Run("restore skips missing reservation when capacity is occupied", func(t *testing.T) {
		a := newArbiter(nil, arbiterTestPtr(1))
		a.UpdateSnapshot(arbiterTestSnapshot(nil, 0, arbiterTestPtr(1)))
		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: now, Pools: map[string]int{arbiterHostedPool: 1}})
		if results := a.Admit(now); len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit() = %+v; want granted", results)
		}
		expired := a.ExpirePending(expiredAt, pollInterval)
		if len(expired) != 1 {
			t.Fatalf("ExpirePending() = %+v; want one candidate", expired)
		}
		a.Release("main", 1)
		a.Submit(segmentCandidate{Target: "main", SegmentID: 2, Kind: "segment", AcceptedAt: now.Add(time.Second), Pools: map[string]int{arbiterHostedPool: 1}})
		if results := a.Admit(now.Add(time.Second)); len(results) != 1 || !results[0].Granted {
			t.Fatalf("second Admit() = %+v; want granted", results)
		}
		if err := a.ReconcileExpired("main", expired, fixedClock(expiredAt.Add(time.Second)), alwaysActive); err != nil {
			t.Fatalf("ReconcileExpired() error = %v", err)
		}
		if count := l0ReservationCount(a); count != 1 {
			t.Fatalf("reservation count after rejected restore = %d; want 1", count)
		}
		hosted := a.ResourceView()[arbiterHostedPool]
		if hosted.Pending != 1 || hosted.Available == nil || *hosted.Available != 0 {
			t.Fatalf("hosted view after rejected restore = %+v; want pending=1 available=0", hosted)
		}
	})

	t.Run("inactive segment releases retained reservation", func(t *testing.T) {
		a := newArbiter(nil, arbiterTestPtr(1))
		a.UpdateSnapshot(arbiterTestSnapshot(nil, 0, arbiterTestPtr(1)))
		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: now, Pools: map[string]int{arbiterHostedPool: 1}})
		if results := a.Admit(now); len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit() = %+v; want granted", results)
		}
		expired := a.ExpirePending(expiredAt, pollInterval)
		if len(expired) != 1 {
			t.Fatalf("ExpirePending() = %+v; want one candidate", expired)
		}
		if err := a.ReconcileExpired("main", expired, fixedClock(expiredAt.Add(time.Second)), func(int) (bool, error) {
			return false, nil
		}); err != nil {
			t.Fatalf("ReconcileExpired() error = %v", err)
		}
		if count := l0ReservationCount(a); count != 0 {
			t.Fatalf("reservation count after inactive reconcile = %d; want 0", count)
		}
		hosted := a.ResourceView()[arbiterHostedPool]
		if hosted.Pending != 0 || hosted.Available == nil || *hosted.Available != 1 {
			t.Fatalf("hosted view after inactive reconcile = %+v; want pending=0 available=1", hosted)
		}
	})

	t.Run("released candidate is not rebuilt and can be re-admitted", func(t *testing.T) {
		a := newArbiter(nil, arbiterTestPtr(1))
		a.UpdateSnapshot(arbiterTestSnapshot(nil, 0, arbiterTestPtr(1)))
		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: now, Pools: map[string]int{arbiterHostedPool: 1}})
		if results := a.Admit(now); len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit() = %+v; want granted", results)
		}
		if expired := a.ExpirePending(expiredAt, pollInterval); len(expired) != 1 {
			t.Fatalf("ExpirePending() = %+v; want one candidate", expired)
		}
		candidates := a.ExpiredCandidates("main")
		if len(candidates) != 1 || candidates[0].SegmentID != 1 {
			t.Fatalf("ExpiredCandidates() = %+v; want segment 1", candidates)
		}
		a.Release("main", 1)
		reconcileAt := expiredAt.Add(time.Second)
		if err := a.ReconcileExpired("main", candidates, fixedClock(reconcileAt), alwaysActive); err != nil {
			t.Fatalf("ReconcileExpired() error = %v", err)
		}
		if count := l0ReservationCount(a); count != 0 {
			t.Fatalf("reservation count after released candidate reconcile = %d; want 0", count)
		}
		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: now.Add(time.Second), Pools: map[string]int{arbiterHostedPool: 1}})
		results := a.Admit(reconcileAt)
		if len(results) != 1 || !results[0].Granted || results[0].SegmentID != 1 {
			t.Fatalf("Admit() after released candidate reconcile = %+v; want granted for segment 1", results)
		}
		reservation, ok := arbiterTestReservation(a, "main", 1, arbiterHostedPool)
		if !ok || reservation.State != arbiterPendingState || reservation.Expired {
			t.Fatalf("admitted reservation after reconcile = %+v ok=%v; want pending unexpired", reservation, ok)
		}
	})

	t.Run("concurrent release wins over expired restore", func(t *testing.T) {
		a := newArbiter(nil, arbiterTestPtr(1))
		a.UpdateSnapshot(arbiterTestSnapshot(nil, 0, arbiterTestPtr(1)))
		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: now, Pools: map[string]int{arbiterHostedPool: 1}})
		if results := a.Admit(now); len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit() = %+v; want granted", results)
		}
		expired := a.ExpirePending(expiredAt, pollInterval)
		if len(expired) != 1 {
			t.Fatalf("ExpirePending() = %+v; want one candidate", expired)
		}
		callbackStarted := make(chan struct{})
		releaseStarted := make(chan struct{})
		releaseDone := make(chan struct{})
		reconcileDone := make(chan error, 1)
		go func() {
			reconcileDone <- a.ReconcileExpired("main", expired, fixedClock(expiredAt.Add(time.Second)), func(int) (bool, error) {
				close(callbackStarted)
				<-releaseStarted
				return true, nil
			})
		}()
		<-callbackStarted
		go func() {
			close(releaseStarted)
			a.Release("main", 1)
			close(releaseDone)
		}()
		if err := <-reconcileDone; err != nil {
			t.Fatalf("ReconcileExpired() error = %v", err)
		}
		<-releaseDone
		if count := l0ReservationCount(a); count != 0 {
			t.Fatalf("reservation count after concurrent release = %d; want 0", count)
		}
		if candidates := a.ExpiredCandidates("main"); len(candidates) != 0 {
			t.Fatalf("ExpiredCandidates() after concurrent release = %+v; want none", candidates)
		}
	})

	t.Run("restore keeps visible pool and refreshes pending pool", func(t *testing.T) {
		a := newArbiter([]string{"linux"}, arbiterTestPtr(2))
		a.UpdateSnapshot(arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 1}}, 0, arbiterTestPtr(2)))
		a.Submit(segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: now, Pools: map[string]int{"linux": 1, arbiterHostedPool: 1}})
		if results := a.Admit(now); len(results) != 1 || !results[0].Granted {
			t.Fatalf("Admit() = %+v; want granted", results)
		}
		a.ObserveJobs("main", 1, 7, []github.Job{
			{ID: 1, Status: "in_progress", Labels: []string{"self-hosted", "linux"}},
			{ID: 2, Status: "queued", Labels: []string{"ubuntu-latest"}},
		}, now)
		if expired := a.ExpirePending(expiredAt, pollInterval); len(expired) != 1 {
			t.Fatalf("ExpirePending() = %+v; want hosted pending expiry", expired)
		}
		candidates := a.ExpiredCandidates("main")
		if len(candidates) != 1 {
			t.Fatalf("ExpiredCandidates() = %+v; want one candidate", candidates)
		}
		if err := a.ReconcileExpired("main", candidates, fixedClock(expiredAt), alwaysActive); err != nil {
			t.Fatalf("ReconcileExpired() error = %v", err)
		}
		linux, ok := arbiterTestReservation(a, "main", 1, "linux")
		if !ok || linux.State != arbiterVisibleState || linux.Demand != 1 || linux.Expired {
			t.Fatalf("linux reservation = %+v ok=%v; want visible demand 1 not expired", linux, ok)
		}
		hosted, ok := arbiterTestReservation(a, "main", 1, arbiterHostedPool)
		if !ok || hosted.State != arbiterPendingState || hosted.Expired || !hosted.CreatedAt.Equal(expiredAt) {
			t.Fatalf("hosted reservation = %+v ok=%v; want pending refreshed at %v", hosted, ok, expiredAt)
		}
		view := a.ResourceView()
		arbiterTestRequireResource(t, view["linux"], ResourceSnapshot{Online: 2, Busy: 1, Pending: 0, Available: arbiterTestPtr(1)})
		arbiterTestRequireResource(t, view[arbiterHostedPool], ResourceSnapshot{Pending: 1, Available: arbiterTestPtr(1), MaxConcurrentJobs: arbiterTestPtr(2), InProgress: arbiterTestPtr(0)})
	})
}

// TestArbiterRelease checks reservation release on finish, cancel, or void.
func TestArbiterRelease(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	a := newArbiter([]string{"linux"}, arbiterTestPtr(4))
	a.UpdateSnapshot(arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 2, Busy: 0}}, 0, arbiterTestPtr(4)))
	a.Submit(segmentCandidate{Target: "main", SegmentID: 1, AcceptedAt: now, Pools: map[string]int{"linux": 1, "hosted": 1}})
	a.Submit(segmentCandidate{Target: "main", SegmentID: 2, AcceptedAt: now.Add(time.Second), Pools: map[string]int{"linux": 1}})
	if results := a.Admit(now); len(results) != 2 || !results[0].Granted || !results[1].Granted {
		t.Fatalf("Admit() = %+v; want both granted", results)
	}
	a.Submit(segmentCandidate{Target: "main", SegmentID: 3, AcceptedAt: now.Add(2 * time.Second), Pools: map[string]int{"linux": 1}})
	a.Release("main", 3)
	if results := a.Admit(now.Add(3 * time.Second)); len(results) != 0 {
		t.Fatalf("Admit() after releasing queued segment = %+v; want none", results)
	}
	a.Release("main", 1)
	view := a.ResourceView()
	if view["linux"].Pending != 1 || view["hosted"].Pending != 0 {
		t.Fatalf("pending after release = linux %d hosted %d; want linux 1 hosted 0", view["linux"].Pending, view["hosted"].Pending)
	}
	arbiterTestRequireResource(t, view["linux"], ResourceSnapshot{Online: 2, Busy: 0, Pending: 1, Available: arbiterTestPtr(1)})
	arbiterTestRequireResource(t, view["hosted"], ResourceSnapshot{Pending: 0, Available: arbiterTestPtr(4), MaxConcurrentJobs: arbiterTestPtr(4), InProgress: arbiterTestPtr(0)})
	a.Release("main", 1)
	if got := a.ResourceView()["linux"].Pending; got != 1 {
		t.Fatalf("pending after repeated release = %d; want 1", got)
	}
}

// TestArbiterRebuild checks restart reconstruction and snapshot-based visibility.
func TestArbiterRebuild(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	tests := []struct {
		name      string
		labels    []string
		snapshot  capacitySnapshot
		seeds     []reservationSeed
		wantState map[arbiterReservationKey]string
		wantView  map[string]ResourceSnapshot
	}{
		{
			name:   "snapshot included jobs are visible and rest pending",
			labels: []string{"linux"},
			snapshot: arbiterTestSnapshot(map[string]runnerCapacity{
				"linux": {Online: 4, Busy: 2},
			}, 1, arbiterTestPtr(5)),
			seeds: []reservationSeed{
				{Target: "main", SegmentID: 1, Pool: "linux", Demand: 1, State: "pending", RunID: 11, CreatedAt: now, Jobs: []github.Job{{ID: 1, Status: "in_progress", Labels: []string{"self-hosted", "linux"}}}},
				{Target: "main", SegmentID: 2, Pool: "linux", Demand: 1, State: "pending", RunID: 12, CreatedAt: now, Jobs: []github.Job{{ID: 2, Status: "in_progress", Labels: []string{"self-hosted", "linux"}}}},
				{Target: "integ", SegmentID: 1, Pool: "linux", Demand: 1, State: "pending", RunID: 13, CreatedAt: now},
				{Target: "main", SegmentID: 1, Pool: "hosted", Demand: 1, State: "visible", RunID: 14, CreatedAt: now, Jobs: []github.Job{{ID: 3, Status: "queued", Labels: []string{"ubuntu-latest"}}}},
				{Target: "integ", SegmentID: 2, Pool: "hosted", Demand: 1, State: "visible", RunID: 15, CreatedAt: now},
			},
			wantState: map[arbiterReservationKey]string{
				{Target: "main", SegmentID: 1, Pool: "linux"}:   arbiterVisibleState,
				{Target: "main", SegmentID: 2, Pool: "linux"}:   arbiterVisibleState,
				{Target: "integ", SegmentID: 1, Pool: "linux"}:  arbiterPendingState,
				{Target: "main", SegmentID: 1, Pool: "hosted"}:  arbiterVisibleState,
				{Target: "integ", SegmentID: 2, Pool: "hosted"}: arbiterPendingState,
			},
			wantView: map[string]ResourceSnapshot{
				"linux":  {Online: 4, Busy: 2, Pending: 1, Available: arbiterTestPtr(1)},
				"hosted": {Pending: 1, Available: arbiterTestPtr(3), MaxConcurrentJobs: arbiterTestPtr(5), InProgress: arbiterTestPtr(1)},
			},
		},
		{
			name:   "empty snapshot keeps explicit visible pending",
			labels: []string{"linux"},
			snapshot: arbiterTestSnapshot(map[string]runnerCapacity{
				"linux": {Online: 3, Busy: 0},
			}, 0, nil),
			seeds: []reservationSeed{
				{Target: "main", SegmentID: 1, Pool: "linux", Demand: 1, State: "visible", RunID: 21, CreatedAt: now},
				{Target: "main", SegmentID: 2, Pool: "linux", Demand: 2, State: "pending", RunID: 22, CreatedAt: now},
			},
			wantState: map[arbiterReservationKey]string{
				{Target: "main", SegmentID: 1, Pool: "linux"}: arbiterPendingState,
				{Target: "main", SegmentID: 2, Pool: "linux"}: arbiterPendingState,
			},
			wantView: map[string]ResourceSnapshot{
				"linux":  {Online: 3, Busy: 0, Pending: 3, Available: arbiterTestPtr(0)},
				"hosted": {Pending: 0, Available: nil, MaxConcurrentJobs: nil, InProgress: arbiterTestPtr(0)},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := newArbiter(tt.labels, nil)
			a.Rebuild(tt.seeds, tt.snapshot)
			for key, wantState := range tt.wantState {
				reservation, ok := arbiterTestReservation(a, key.Target, key.SegmentID, key.Pool)
				if !ok {
					t.Fatalf("missing rebuilt reservation %+v", key)
				}
				if reservation.State != wantState {
					t.Fatalf("reservation %+v state = %q; want %q", key, reservation.State, wantState)
				}
			}
			view := a.ResourceView()
			if len(view) != len(tt.wantView) {
				t.Fatalf("ResourceView() has %d pools; want %d", len(view), len(tt.wantView))
			}
			for pool, want := range tt.wantView {
				arbiterTestRequireResource(t, view[pool], want)
			}
		})
	}

	t.Run("rebuild replaces existing reservations and restores demand", func(t *testing.T) {
		a := newArbiter([]string{"linux"}, nil)
		a.UpdateSnapshot(arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 4, Busy: 0}}, 0, nil))
		a.Submit(segmentCandidate{Target: "old", SegmentID: 9, AcceptedAt: now, Pools: map[string]int{"linux": 1}})
		if results := a.Admit(now); len(results) != 1 || !results[0].Granted {
			t.Fatalf("pre-rebuild Admit() = %+v; want granted", results)
		}
		a.Rebuild([]reservationSeed{
			{Target: "main", SegmentID: 1, Pool: "linux", Demand: 2, State: "pending", RunID: 30, CreatedAt: now},
		}, arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 4, Busy: 0}}, 0, nil))
		if _, ok := arbiterTestReservation(a, "old", 9, "linux"); ok {
			t.Fatal("pre-rebuild reservation survived Rebuild")
		}
		view := a.ResourceView()["linux"]
		arbiterTestRequireResource(t, view, ResourceSnapshot{Online: 4, Busy: 0, Pending: 2, Available: arbiterTestPtr(2)})
		a.Submit(segmentCandidate{Target: "main", SegmentID: 2, AcceptedAt: now.Add(time.Second)})
		results := a.Admit(now.Add(time.Second))
		if len(results) != 1 || !results[0].Granted {
			t.Fatalf("post-rebuild Admit() = %+v; want granted", results)
		}
		if !reflect.DeepEqual(results[0].Pools, map[string]int{"linux": 2}) {
			t.Fatalf("post-rebuild admission pools = %v; want map[linux:2]", results[0].Pools)
		}
	})
}

type arbiterGitHubStub struct {
	github.Client

	runnersCalls    [][]string
	runnersStatus   github.RunnerStatus
	runnersErr      error
	inProgressCalls int
	inProgress      int
	inProgressErr   error
}

func (s *arbiterGitHubStub) Runners(ctx context.Context, labels []string) (github.RunnerStatus, error) {
	s.runnersCalls = append(s.runnersCalls, append([]string(nil), labels...))
	if s.runnersErr != nil {
		return github.RunnerStatus{}, s.runnersErr
	}
	return s.runnersStatus, nil
}

func (s *arbiterGitHubStub) InProgressJobs(ctx context.Context) (int, error) {
	s.inProgressCalls++
	if s.inProgressErr != nil {
		return 0, s.inProgressErr
	}
	return s.inProgress, nil
}

// TestArbiterFetchCapacitySnapshot checks runner and hosted calls, error propagation, and runner label conflicts.
func TestArbiterFetchCapacitySnapshot(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	runnersErr := errors.New("runners unavailable")
	inProgressErr := errors.New("jobs unavailable")
	tests := []struct {
		name                string
		labels              []string
		max                 *int
		stub                *arbiterGitHubStub
		want                capacitySnapshot
		wantRunnersCalls    int
		wantRunnersLabels   []string
		wantInProgressCalls int
		wantErr             error
	}{
		{
			name:   "reads runners and hosted jobs",
			labels: []string{"linux", "gpu"},
			max:    arbiterTestPtr(3),
			stub: &arbiterGitHubStub{
				runnersStatus: github.RunnerStatus{
					Total: 2,
					ByLabel: map[string]github.LabelCount{
						"linux": {Online: 1, Busy: 1},
						"gpu":   {Online: 1, Busy: 0},
					},
				},
				inProgress: 4,
			},
			want: capacitySnapshot{
				SelfHosted: map[string]runnerCapacity{
					"linux": {Online: 1, Busy: 1},
					"gpu":   {Online: 1, Busy: 0},
				},
				HostedInProgress:  4,
				MaxConcurrentJobs: arbiterTestPtr(3),
				PoolConflicts:     map[string]bool{},
				ObservedAt:        now,
			},
			wantRunnersCalls:    1,
			wantRunnersLabels:   []string{"linux", "gpu"},
			wantInProgressCalls: 1,
		},
		{
			name:   "skips runners when no self-hosted labels",
			labels: nil,
			max:    arbiterTestPtr(2),
			stub: &arbiterGitHubStub{
				inProgress: 2,
			},
			want: capacitySnapshot{
				SelfHosted:        map[string]runnerCapacity{},
				HostedInProgress:  2,
				MaxConcurrentJobs: arbiterTestPtr(2),
				PoolConflicts:     map[string]bool{},
				ObservedAt:        now,
			},
			wantRunnersCalls:    0,
			wantInProgressCalls: 1,
		},
		{
			name:   "unlimited hosted keeps nil max",
			labels: []string{"linux"},
			stub: &arbiterGitHubStub{
				runnersStatus: github.RunnerStatus{
					Total:   1,
					ByLabel: map[string]github.LabelCount{"linux": {Online: 1, Busy: 0}},
				},
			},
			want: capacitySnapshot{
				SelfHosted:        map[string]runnerCapacity{"linux": {Online: 1, Busy: 0}},
				MaxConcurrentJobs: nil,
				PoolConflicts:     map[string]bool{},
				ObservedAt:        now,
			},
			wantRunnersCalls:    1,
			wantRunnersLabels:   []string{"linux"},
			wantInProgressCalls: 1,
		},
		{
			name:   "runner carrying multiple configured labels marks conflicts",
			labels: []string{"linux", "gpu"},
			max:    arbiterTestPtr(2),
			stub: &arbiterGitHubStub{
				runnersStatus: github.RunnerStatus{
					Total: 1,
					ByLabel: map[string]github.LabelCount{
						"linux": {Online: 1, Busy: 0},
						"gpu":   {Online: 1, Busy: 0},
					},
				},
			},
			want: capacitySnapshot{
				SelfHosted: map[string]runnerCapacity{
					"linux": {Online: 1, Busy: 0},
					"gpu":   {Online: 1, Busy: 0},
				},
				MaxConcurrentJobs: arbiterTestPtr(2),
				PoolConflicts:     map[string]bool{"linux": true, "gpu": true},
				ObservedAt:        now,
			},
			wantRunnersCalls:    1,
			wantRunnersLabels:   []string{"linux", "gpu"},
			wantInProgressCalls: 1,
		},
		{
			name:                "runners error is returned without hosted call",
			labels:              []string{"linux"},
			stub:                &arbiterGitHubStub{runnersErr: runnersErr},
			wantErr:             runnersErr,
			wantRunnersCalls:    1,
			wantRunnersLabels:   []string{"linux"},
			wantInProgressCalls: 0,
		},
		{
			name:   "hosted jobs error is returned",
			labels: []string{"linux"},
			stub: &arbiterGitHubStub{
				runnersStatus: github.RunnerStatus{
					Total:   1,
					ByLabel: map[string]github.LabelCount{"linux": {Online: 1, Busy: 0}},
				},
				inProgressErr: inProgressErr,
			},
			wantErr:             inProgressErr,
			wantRunnersCalls:    1,
			wantRunnersLabels:   []string{"linux"},
			wantInProgressCalls: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := fetchCapacitySnapshot(context.Background(), tt.stub, tt.labels, tt.max, now)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("fetchCapacitySnapshot() error = %v; want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil {
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("fetchCapacitySnapshot() = %+v; want %+v", got, tt.want)
			}
			if len(tt.stub.runnersCalls) != tt.wantRunnersCalls {
				t.Fatalf("Runners calls = %d; want %d", len(tt.stub.runnersCalls), tt.wantRunnersCalls)
			}
			if tt.wantRunnersCalls > 0 && !reflect.DeepEqual(tt.stub.runnersCalls[0], tt.wantRunnersLabels) {
				t.Fatalf("Runners labels = %v; want %v", tt.stub.runnersCalls[0], tt.wantRunnersLabels)
			}
			if tt.stub.inProgressCalls != tt.wantInProgressCalls {
				t.Fatalf("InProgressJobs calls = %d; want %d", tt.stub.inProgressCalls, tt.wantInProgressCalls)
			}
		})
	}
}

// TestArbiterConcurrentAccess checks concurrent submission, admission, observation, and release safety.
func TestArbiterConcurrentAccess(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	a := newArbiter([]string{"linux"}, nil)
	a.UpdateSnapshot(arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 0}}, 0, nil))

	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			a.Submit(segmentCandidate{
				Target:     fmt.Sprintf("t%02d", index),
				SegmentID:  1,
				AcceptedAt: now,
				Pools:      map[string]int{"linux": 1},
			})
		}(i)
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_ = a.ResourceView()
				_ = a.ExpirePending(now, time.Second)
			}
		}()
	}
	wg.Wait()

	var admittedMu sync.Mutex
	var admitted []admission
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got := a.Admit(now)
			admittedMu.Lock()
			admitted = append(admitted, got...)
			admittedMu.Unlock()
		}()
	}
	wg.Wait()

	granted := 0
	targets := make(map[string]bool)
	for _, decision := range admitted {
		if decision.Granted {
			granted++
			targets[decision.Target] = true
		}
	}
	if len(admitted) != 24 || granted != 5 || len(targets) != 5 {
		t.Fatalf("concurrent Admit yielded decisions=%d granted=%d distinct targets=%d; want 24, 5, 5", len(admitted), granted, len(targets))
	}
	view := a.ResourceView()["linux"]
	arbiterTestRequireResource(t, view, ResourceSnapshot{Online: 5, Busy: 0, Pending: 5, Available: arbiterTestPtr(0)})
	a.UpdateSnapshot(arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 1}}, 0, nil))

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			a.UpdateSnapshot(arbiterTestSnapshot(map[string]runnerCapacity{"linux": {Online: 5, Busy: 1}}, 0, nil))
			_ = a.ExpirePending(now.Add(time.Duration(index)*time.Second), time.Hour)
			_ = a.ResourceView()
		}(i)
	}
	for _, target := range []string{"t00", "t01", "t02"} {
		wg.Add(1)
		go func(target string) {
			defer wg.Done()
			a.ObserveJobs(target, 1, 90, []github.Job{{ID: 1, Status: "in_progress", Labels: []string{"linux"}}}, now)
		}(target)
	}
	wg.Wait()

	reservation, ok := arbiterTestReservation(a, "t00", 1, "linux")
	if !ok || reservation.State != arbiterVisibleState {
		t.Fatalf("reservation after concurrent observation = %+v, ok=%v; want visible", reservation, ok)
	}
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			a.Release("missing", index)
		}(i)
	}
	wg.Wait()
}

// TestArbiterRebuildUnverifiedSeedStaysPending checks unrelated hosted occupancy keeps a pending seed pending and prevents over-admission.
func TestArbiterRebuildUnverifiedSeedStaysPending(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	a := newArbiter(nil, arbiterTestPtr(3))
	a.Rebuild([]reservationSeed{{
		Target: "main", SegmentID: 1, Pool: arbiterHostedPool, Demand: 1,
		State: arbiterPendingState, RunID: 11, CreatedAt: now,
	}}, arbiterTestSnapshot(nil, 1, arbiterTestPtr(3)))
	reservation, ok := arbiterTestReservation(a, "main", 1, arbiterHostedPool)
	if !ok || reservation.State != arbiterPendingState {
		t.Errorf("rebuilt reservation = %+v ok=%v; want pending", reservation, ok)
	}
	hosted := a.ResourceView()[arbiterHostedPool]
	if hosted.Pending != 1 || hosted.Available == nil || *hosted.Available != 1 {
		t.Errorf("hosted view after rebuild = %+v; want pending=1 available=1", hosted)
	}
	a.Submit(segmentCandidate{Target: "main", SegmentID: 2, Kind: "segment", AcceptedAt: now.Add(time.Second), Pools: map[string]int{arbiterHostedPool: 1}})
	a.Submit(segmentCandidate{Target: "main", SegmentID: 3, Kind: "segment", AcceptedAt: now.Add(2 * time.Second), Pools: map[string]int{arbiterHostedPool: 1}})
	results := a.Admit(now.Add(3 * time.Second))
	if len(results) != 2 {
		t.Fatalf("Admit() returned %d decisions; want 2", len(results))
	}
	if !results[0].Granted || results[1].Granted {
		t.Fatalf("Admit() decisions = %+v; want first granted and second denied", results)
	}
	if results[1].BlockedDetail != "pool=hosted demand=1 available=0" {
		t.Errorf("second decision blocked detail = %q; want pool=hosted demand=1 available=0", results[1].BlockedDetail)
	}
}

// TestArbiterRebuildOwnJobVerifiedVisible checks a seed whose own hosted job appears in the snapshot is visible.
func TestArbiterRebuildOwnJobVerifiedVisible(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	a := newArbiter(nil, arbiterTestPtr(3))
	a.Rebuild([]reservationSeed{{
		Target: "main", SegmentID: 1, Pool: arbiterHostedPool, Demand: 1,
		State: arbiterPendingState, RunID: 11, CreatedAt: now,
		Jobs: []github.Job{{ID: 1, Status: "in_progress", Labels: []string{"ubuntu-latest"}}},
	}}, arbiterTestSnapshot(nil, 1, arbiterTestPtr(3)))
	reservation, ok := arbiterTestReservation(a, "main", 1, arbiterHostedPool)
	if !ok || reservation.State != arbiterVisibleState {
		t.Fatalf("rebuilt reservation = %+v ok=%v; want visible", reservation, ok)
	}
	hosted := a.ResourceView()[arbiterHostedPool]
	if hosted.Pending != 0 || hosted.Available == nil || *hosted.Available != 2 {
		t.Errorf("hosted view after rebuild = %+v; want pending=0 available=2", hosted)
	}
}

// TestArbiterObserveJobsRecreatesReservation checks observing an active job recreates a released or expired pending reservation.
func TestArbiterObserveJobsRecreatesReservation(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	pollInterval := 20 * time.Second
	for _, jobStatus := range []string{"queued", "in_progress"} {
		for _, releaseKind := range []string{"release", "expiry"} {
			t.Run(releaseKind+" "+jobStatus, func(t *testing.T) {
				a := newArbiter(nil, arbiterTestPtr(1))
				a.UpdateSnapshot(arbiterTestSnapshot(nil, 0, arbiterTestPtr(1)))
				a.Submit(segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: now, Pools: map[string]int{arbiterHostedPool: 1}})
				if results := a.Admit(now); len(results) != 1 || !results[0].Granted {
					t.Fatalf("Admit() = %+v; want granted", results)
				}
				observeAt := now
				switch releaseKind {
				case "release":
					a.Release("main", 1)
				case "expiry":
					expired := a.ExpirePending(now.Add(3*pollInterval+time.Second), pollInterval)
					if len(expired) != 1 {
						t.Fatalf("ExpirePending() returned %d candidates; want 1", len(expired))
					}
					observeAt = now.Add(3*pollInterval + 2*time.Second)
				}
				a.ObserveJobs("main", 1, 55, []github.Job{{ID: 7, Status: jobStatus, Labels: []string{"ubuntu-latest"}}}, observeAt)
				reservation, ok := arbiterTestReservation(a, "main", 1, arbiterHostedPool)
				if !ok || reservation.State != arbiterPendingState {
					t.Fatalf("recreated reservation = %+v ok=%v; want pending", reservation, ok)
				}
				hosted := a.ResourceView()[arbiterHostedPool]
				if hosted.Pending != 1 || hosted.Available == nil || *hosted.Available != 0 {
					t.Fatalf("hosted view after observation = %+v; want pending=1 available=0", hosted)
				}
			})
		}
	}
}

// TestArbiterPoolConflictBlockedSegmentOnly checks a job label conflict blocks only its own segment of a target.
func TestArbiterPoolConflictBlockedSegmentOnly(t *testing.T) {
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	a := newArbiter([]string{"linux", "gpu"}, nil)
	a.UpdateSnapshot(arbiterTestSnapshot(map[string]runnerCapacity{
		"linux": {Online: 4, Busy: 0},
		"gpu":   {Online: 4, Busy: 0},
	}, 0, nil))
	a.ObserveJobs("main", 1, 100, []github.Job{{ID: 10, Status: "in_progress", Labels: []string{"self-hosted", "linux", "gpu"}}}, now)
	a.Submit(segmentCandidate{Target: "main", SegmentID: 1, Kind: "segment", AcceptedAt: now, Pools: map[string]int{"linux": 1}})
	a.Submit(segmentCandidate{Target: "main", SegmentID: 2, Kind: "segment", AcceptedAt: now.Add(time.Second), Pools: map[string]int{"linux": 1}})
	results := a.Admit(now.Add(2 * time.Second))
	if len(results) != 2 {
		t.Fatalf("Admit() returned %d decisions; want 2", len(results))
	}
	if results[0].SegmentID != 1 || results[0].Granted || results[0].BlockedDetail != "pool_conflict" {
		t.Fatalf("conflicted segment decision = %+v; want segment 1 denied with pool_conflict", results[0])
	}
	if results[1].SegmentID != 2 || !results[1].Granted {
		t.Fatalf("healthy segment decision = %+v; want segment 2 granted", results[1])
	}
}
