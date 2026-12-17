package train

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/wangzw/merge-train/internal/github"
)

const (
	arbiterHostedPool            = "hosted"
	arbiterPendingState          = "pending"
	arbiterVisibleState          = "visible"
	arbiterPendingExpiryCycles   = 3
	arbiterPoolConflictDetail    = "pool_conflict"
	arbiterSelfHostedLabel       = "self-hosted"
	arbiterJobQueuedStatus       = "queued"
	arbiterJobInProgressStatus   = "in_progress"
	arbiterBlockedResourceFormat = "pool=%s demand=%d available=%d"
)

type runnerCapacity struct {
	Online int
	Busy   int
}

type capacitySnapshot struct {
	SelfHosted        map[string]runnerCapacity
	HostedInProgress  int
	MaxConcurrentJobs *int
	PoolConflicts     map[string]bool
	ObservedAt        time.Time
}

type segmentCandidate struct {
	Target     string
	SegmentID  int
	Kind       string
	AcceptedAt time.Time
	Pools      map[string]int
}

type admission struct {
	Target        string
	SegmentID     int
	Pools         map[string]int
	Granted       bool
	BlockedDetail string
}

type reservationSeed struct {
	Target    string
	SegmentID int
	Pool      string
	Demand    int
	State     string
	RunID     int64
	CreatedAt time.Time
	Jobs      []github.Job
}

// ResourceSnapshot reports one pool's capacity and pending reservations.
type ResourceSnapshot struct {
	// Online is the number of online self-hosted runners; zero for hosted.
	Online int
	// Busy is the number of busy self-hosted runners; zero for hosted.
	Busy int
	// Pending is the demand granted but not yet visible in the GitHub snapshot.
	Pending int
	// Available is the capacity left after pending reservations, or nil when hosted has no limit.
	Available *int
	// MaxConcurrentJobs is the hosted concurrency limit; nil for self-hosted and unlimited hosted.
	MaxConcurrentJobs *int
	// InProgress is the hosted queued or running job count; nil for self-hosted.
	InProgress *int
}

type arbiterReservationKey struct {
	Target    string
	SegmentID int
	Pool      string
}

type arbiterSegmentKey struct {
	Target    string
	SegmentID int
}

type arbiterReservation struct {
	Demand    int
	State     string
	RunID     int64
	CreatedAt time.Time
	Expired   bool
}

type arbiterSegmentMeta struct {
	Kind       string
	AcceptedAt time.Time
	Pools      map[string]int
}

type arbiter struct {
	mu               sync.Mutex
	selfHostedLabels []string
	configuredMax    *int
	snapshot         capacitySnapshot
	reservations     map[arbiterReservationKey]*arbiterReservation
	queue            []segmentCandidate
	demandHistory    map[string]map[string]int
	conflicts        map[arbiterSegmentKey]bool
	segments         map[arbiterSegmentKey]arbiterSegmentMeta
}

func newArbiter(selfHostedLabels []string, maxConcurrentJobs *int) *arbiter {
	labels := make([]string, 0, len(selfHostedLabels))
	labelSet := make(map[string]bool, len(selfHostedLabels))
	for _, label := range selfHostedLabels {
		if label == "" {
			continue
		}
		if _, duplicate := labelSet[label]; duplicate {
			continue
		}
		labelSet[label] = true
		labels = append(labels, label)
	}
	a := &arbiter{
		selfHostedLabels: labels,
		configuredMax:    cloneInt(maxConcurrentJobs),
		reservations:     make(map[arbiterReservationKey]*arbiterReservation),
		demandHistory:    make(map[string]map[string]int),
		conflicts:        make(map[arbiterSegmentKey]bool),
		segments:         make(map[arbiterSegmentKey]arbiterSegmentMeta),
	}
	a.snapshot = a.cloneSnapshot(capacitySnapshot{
		MaxConcurrentJobs: cloneInt(maxConcurrentJobs),
	})
	return a
}

func fetchCapacitySnapshot(ctx context.Context, gh github.Client, selfHostedLabels []string, maxConcurrentJobs *int, now time.Time) (capacitySnapshot, error) {
	if gh == nil {
		return capacitySnapshot{}, errors.New("train: github client is not configured")
	}
	snap := capacitySnapshot{
		SelfHosted:        make(map[string]runnerCapacity, len(selfHostedLabels)),
		MaxConcurrentJobs: cloneInt(maxConcurrentJobs),
		PoolConflicts:     make(map[string]bool),
		ObservedAt:        now,
	}
	labels := make([]string, 0, len(selfHostedLabels))
	seen := make(map[string]bool, len(selfHostedLabels))
	for _, label := range selfHostedLabels {
		if label == "" || seen[label] {
			continue
		}
		seen[label] = true
		labels = append(labels, label)
		snap.SelfHosted[label] = runnerCapacity{}
	}
	if len(labels) > 0 {
		status, err := gh.Runners(ctx, append([]string(nil), labels...))
		if err != nil {
			return capacitySnapshot{}, err
		}
		totalOnline := 0
		for _, label := range labels {
			count := status.ByLabel[label]
			snap.SelfHosted[label] = runnerCapacity{Online: count.Online, Busy: count.Busy}
			totalOnline += count.Online
		}
		if status.Total > 0 && totalOnline > status.Total {
			for _, label := range labels {
				if status.ByLabel[label].Online > 0 {
					snap.PoolConflicts[label] = true
				}
			}
		}
	}
	inProgress, err := gh.InProgressJobs(ctx)
	if err != nil {
		return capacitySnapshot{}, err
	}
	snap.HostedInProgress = inProgress
	return snap, nil
}

func (a *arbiter) UpdateSnapshot(s capacitySnapshot) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.snapshot = a.cloneSnapshot(s)
}

func (a *arbiter) cloneSnapshot(s capacitySnapshot) capacitySnapshot {
	out := capacitySnapshot{
		SelfHosted:        make(map[string]runnerCapacity, len(a.selfHostedLabels)+len(s.SelfHosted)),
		HostedInProgress:  s.HostedInProgress,
		MaxConcurrentJobs: cloneInt(s.MaxConcurrentJobs),
		PoolConflicts:     make(map[string]bool, len(s.PoolConflicts)),
		ObservedAt:        s.ObservedAt,
	}
	for pool, capacity := range s.SelfHosted {
		out.SelfHosted[pool] = capacity
	}
	for _, label := range a.selfHostedLabels {
		if _, ok := out.SelfHosted[label]; !ok {
			out.SelfHosted[label] = runnerCapacity{}
		}
	}
	for pool, conflict := range s.PoolConflicts {
		if conflict {
			out.PoolConflicts[pool] = true
		}
	}
	return out
}

func (a *arbiter) Submit(c segmentCandidate) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	key := arbiterSegmentKey{Target: c.Target, SegmentID: c.SegmentID}
	if a.hasReservationsLocked(key) {
		return
	}
	c.Pools = clonePoolsPreserveNil(c.Pools)
	for i := range a.queue {
		if a.queue[i].Target == c.Target && a.queue[i].SegmentID == c.SegmentID {
			a.queue[i] = c
			return
		}
	}
	a.queue = append(a.queue, c)
}

func (a *arbiter) Admit(now time.Time) []admission {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.queue) == 0 {
		return nil
	}
	candidates := append([]segmentCandidate(nil), a.queue...)
	a.queue = nil
	sort.SliceStable(candidates, func(i, j int) bool {
		left, right := candidates[i], candidates[j]
		leftUrgent := left.Kind == "urgent"
		rightUrgent := right.Kind == "urgent"
		if leftUrgent != rightUrgent {
			return leftUrgent
		}
		if !left.AcceptedAt.Equal(right.AcceptedAt) {
			return left.AcceptedAt.Before(right.AcceptedAt)
		}
		if left.Target != right.Target {
			return left.Target < right.Target
		}
		return left.SegmentID < right.SegmentID
	})

	admissions := make([]admission, 0, len(candidates))
	for _, candidate := range candidates {
		key := arbiterSegmentKey{Target: candidate.Target, SegmentID: candidate.SegmentID}
		if a.hasReservationsLocked(key) {
			continue
		}
		pools := a.resolvePoolsLocked(candidate)
		blocked := ""
		if a.conflicts[key] || a.poolsConflictLocked(pools) {
			blocked = arbiterPoolConflictDetail
		} else if ok, detail := a.fitsLocked(pools); !ok {
			blocked = detail
		}
		result := admission{
			Target:        candidate.Target,
			SegmentID:     candidate.SegmentID,
			Pools:         clonePoolsPreserveNil(pools),
			Granted:       blocked == "",
			BlockedDetail: blocked,
		}
		if result.Granted {
			for _, pool := range arbiterSortedPoolNames(pools) {
				demand := pools[pool]
				if demand <= 0 {
					continue
				}
				a.reservations[arbiterReservationKey{
					Target:    candidate.Target,
					SegmentID: candidate.SegmentID,
					Pool:      pool,
				}] = &arbiterReservation{
					Demand:    demand,
					State:     arbiterPendingState,
					CreatedAt: now,
				}
			}
			a.segments[key] = arbiterSegmentMeta{
				Kind:       candidate.Kind,
				AcceptedAt: candidate.AcceptedAt,
				Pools:      clonePoolsPreserveNil(candidate.Pools),
			}
		}
		admissions = append(admissions, result)
	}
	return admissions
}

func (a *arbiter) ObserveJobs(target string, segmentID, runID int64, jobs []github.Job, now time.Time) {
	if a == nil || len(jobs) == 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	key := arbiterSegmentKey{Target: target, SegmentID: int(segmentID)}
	counts := make(map[string]int)
	occupied := make(map[string]bool)
	for _, job := range jobs {
		pool, ok := a.jobPoolLocked(job)
		if !ok {
			a.conflicts[key] = true
			return
		}
		counts[pool]++
		switch pool {
		case arbiterHostedPool:
			if (job.Status == arbiterJobQueuedStatus || job.Status == arbiterJobInProgressStatus) && a.snapshot.HostedInProgress > 0 {
				occupied[pool] = true
			}
		default:
			if job.Status == arbiterJobInProgressStatus && a.snapshot.SelfHosted[pool].Busy > 0 {
				occupied[pool] = true
			}
		}
	}
	delete(a.conflicts, key)
	a.demandHistory[target] = clonePoolsPreserveNil(counts)

	existing := make(map[string]*arbiterReservation)
	for reservationKey, reservation := range a.reservations {
		if reservationKey.Target == target && reservationKey.SegmentID == int(segmentID) {
			existing[reservationKey.Pool] = reservation
		}
	}
	if len(existing) == 0 {
		if _, admitted := a.segments[key]; !admitted {
			return
		}
	}
	for pool := range existing {
		if counts[pool] == 0 {
			delete(a.reservations, arbiterReservationKey{Target: target, SegmentID: int(segmentID), Pool: pool})
		}
	}
	for _, pool := range arbiterSortedPoolNames(counts) {
		demand := counts[pool]
		if demand <= 0 {
			continue
		}
		if reservation, ok := existing[pool]; ok {
			reservation.Demand = demand
			if runID != 0 {
				reservation.RunID = runID
			}
			if reservation.State != arbiterVisibleState && occupied[pool] {
				reservation.State = arbiterVisibleState
				reservation.Expired = false
			}
			continue
		}
		state := arbiterPendingState
		if occupied[pool] {
			state = arbiterVisibleState
		}
		a.reservations[arbiterReservationKey{Target: target, SegmentID: int(segmentID), Pool: pool}] = &arbiterReservation{
			Demand:    demand,
			State:     state,
			RunID:     runID,
			CreatedAt: now,
		}
	}
}

// RestoreReservation registers pending reservations for a segment from pools,
// falling back to the target's last observed demand when pools is empty.
func (a *arbiter) RestoreReservation(target string, segmentID int, kind string, acceptedAt time.Time, pools map[string]int, now time.Time) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.restoreReservationLocked(target, segmentID, kind, acceptedAt, pools, now)
}

func (a *arbiter) restoreReservationLocked(target string, segmentID int, kind string, acceptedAt time.Time, pools map[string]int, now time.Time) {
	if len(pools) == 0 && target != "" {
		if history, ok := a.demandHistory[target]; ok && len(history) > 0 {
			pools = history
		}
	}
	pools = clonePoolsPreserveNil(pools)
	for reservationKey := range a.reservations {
		if reservationKey.Target == target && reservationKey.SegmentID == segmentID {
			delete(a.reservations, reservationKey)
		}
	}
	for _, pool := range arbiterSortedPoolNames(pools) {
		demand := pools[pool]
		if demand <= 0 {
			continue
		}
		a.reservations[arbiterReservationKey{Target: target, SegmentID: segmentID, Pool: pool}] = &arbiterReservation{
			Demand:    demand,
			State:     arbiterPendingState,
			CreatedAt: now.UTC(),
		}
	}
	a.segments[arbiterSegmentKey{Target: target, SegmentID: segmentID}] = arbiterSegmentMeta{
		Kind:       kind,
		AcceptedAt: acceptedAt.UTC(),
		Pools:      clonePoolsPreserveNil(pools),
	}
}

// ReconcileExpired atomically revalidates expired reservations for target. Active
// segments refresh their pending window at persistence time, while inactive segments
// release their reservation; missing reservations are rebuilt only when capacity fits.
func (a *arbiter) ReconcileExpired(target string, candidates []segmentCandidate, now func() time.Time, active func(segmentID int) (bool, error)) error {
	if a == nil || target == "" || len(candidates) == 0 || active == nil {
		return nil
	}
	if now == nil {
		now = time.Now
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	ordered := append([]segmentCandidate(nil), candidates...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].Target != ordered[j].Target {
			return ordered[i].Target < ordered[j].Target
		}
		return ordered[i].SegmentID < ordered[j].SegmentID
	})
	type decision struct {
		candidate segmentCandidate
		active    bool
	}
	decisions := make([]decision, len(ordered))
	for i, candidate := range ordered {
		isActive, err := active(candidate.SegmentID)
		if err != nil {
			return err
		}
		decisions[i] = decision{candidate: candidate, active: isActive}
	}
	for _, item := range decisions {
		if !item.active {
			a.releaseLocked(target, item.candidate.SegmentID)
			continue
		}
		a.restoreExpiredLocked(item.candidate, now)
	}
	return nil
}

func (a *arbiter) restoreExpiredLocked(candidate segmentCandidate, now func() time.Time) {
	key := arbiterSegmentKey{Target: candidate.Target, SegmentID: candidate.SegmentID}
	found := false
	for reservationKey, reservation := range a.reservations {
		if reservationKey.Target != candidate.Target || reservationKey.SegmentID != candidate.SegmentID {
			continue
		}
		found = true
		reservation.Expired = false
		if reservation.State == arbiterPendingState {
			reservation.CreatedAt = now().UTC()
		}
	}
	if found {
		if _, ok := a.segments[key]; !ok {
			a.segments[key] = arbiterSegmentMeta{
				Kind:       candidate.Kind,
				AcceptedAt: candidate.AcceptedAt,
				Pools:      clonePoolsPreserveNil(candidate.Pools),
			}
		}
		return
	}
	pools := a.resolvePoolsLocked(candidate)
	if a.poolsConflictLocked(pools) {
		return
	}
	if ok, _ := a.fitsLocked(pools); !ok {
		return
	}
	a.restoreReservationLocked(candidate.Target, candidate.SegmentID, candidate.Kind, candidate.AcceptedAt, pools, now())
}

// ExpiredCandidates returns the target's reservations awaiting reconciliation, in deterministic order.
func (a *arbiter) ExpiredCandidates(target string) []segmentCandidate {
	if a == nil || target == "" {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	expired := make(map[arbiterSegmentKey]bool)
	for key, reservation := range a.reservations {
		if key.Target == target && reservation.Expired {
			expired[arbiterSegmentKey{Target: key.Target, SegmentID: key.SegmentID}] = true
		}
	}
	return a.expiredCandidatesLocked(expired)
}

func (a *arbiter) Release(target string, segmentID int) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.releaseLocked(target, segmentID)
}

func (a *arbiter) releaseLocked(target string, segmentID int) {
	for key := range a.reservations {
		if key.Target == target && key.SegmentID == segmentID {
			delete(a.reservations, key)
		}
	}
	segmentKey := arbiterSegmentKey{Target: target, SegmentID: segmentID}
	delete(a.conflicts, segmentKey)
	if len(a.queue) > 0 {
		kept := a.queue[:0]
		for _, candidate := range a.queue {
			if candidate.Target == target && candidate.SegmentID == segmentID {
				continue
			}
			kept = append(kept, candidate)
		}
		a.queue = kept
	}
}

func (a *arbiter) ExpirePending(now time.Time, pollInterval time.Duration) []segmentCandidate {
	if a == nil || pollInterval <= 0 {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	threshold := time.Duration(arbiterPendingExpiryCycles) * pollInterval
	expired := make(map[arbiterSegmentKey]bool)
	for key, reservation := range a.reservations {
		if reservation.State != arbiterPendingState {
			continue
		}
		if now.Sub(reservation.CreatedAt) > threshold {
			reservation.Expired = true
			expired[arbiterSegmentKey{Target: key.Target, SegmentID: key.SegmentID}] = true
		}
	}
	return a.expiredCandidatesLocked(expired)
}

func (a *arbiter) expiredCandidatesLocked(expired map[arbiterSegmentKey]bool) []segmentCandidate {
	if len(expired) == 0 {
		return nil
	}
	keys := make([]arbiterSegmentKey, 0, len(expired))
	for key := range expired {
		keys = append(keys, key)
	}
	sort.SliceStable(keys, func(i, j int) bool {
		if keys[i].Target != keys[j].Target {
			return keys[i].Target < keys[j].Target
		}
		return keys[i].SegmentID < keys[j].SegmentID
	})
	result := make([]segmentCandidate, 0, len(keys))
	for _, key := range keys {
		meta := a.segments[key]
		result = append(result, segmentCandidate{
			Target:     key.Target,
			SegmentID:  key.SegmentID,
			Kind:       meta.Kind,
			AcceptedAt: meta.AcceptedAt,
			Pools:      clonePoolsPreserveNil(meta.Pools),
		})
	}
	return result
}

func (a *arbiter) Rebuild(seeds []reservationSeed, snapshot capacitySnapshot) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.snapshot = a.cloneSnapshot(snapshot)
	a.reservations = make(map[arbiterReservationKey]*arbiterReservation)
	a.conflicts = make(map[arbiterSegmentKey]bool)
	a.segments = make(map[arbiterSegmentKey]arbiterSegmentMeta)
	a.demandHistory = make(map[string]map[string]int)

	type seedState struct {
		seed    reservationSeed
		visible bool
	}
	items := make([]seedState, 0, len(seeds))
	for _, seed := range seeds {
		if seed.Pool == "" || seed.Demand <= 0 {
			continue
		}
		items = append(items, seedState{seed: seed})
	}
	poolGroups := make(map[string][]int)
	poolOrder := make([]string, 0)
	for index, item := range items {
		pool := item.seed.Pool
		if _, ok := poolGroups[pool]; !ok {
			poolOrder = append(poolOrder, pool)
		}
		poolGroups[pool] = append(poolGroups[pool], index)
	}
	for _, pool := range poolOrder {
		occupied := a.snapshotOccupancyLocked(pool)
		visibleDemand := 0
		for _, index := range poolGroups[pool] {
			item := &items[index]
			if !a.seedJobVisibleLocked(item.seed) {
				continue
			}
			if visibleDemand+item.seed.Demand > occupied {
				continue
			}
			item.visible = true
			visibleDemand += item.seed.Demand
		}
	}
	for _, item := range items {
		seed := item.seed
		state := arbiterPendingState
		if item.visible {
			state = arbiterVisibleState
		}
		a.reservations[arbiterReservationKey{Target: seed.Target, SegmentID: seed.SegmentID, Pool: seed.Pool}] = &arbiterReservation{
			Demand:    seed.Demand,
			State:     state,
			RunID:     seed.RunID,
			CreatedAt: seed.CreatedAt,
		}
		if a.demandHistory[seed.Target] == nil {
			a.demandHistory[seed.Target] = make(map[string]int)
		}
		a.demandHistory[seed.Target][seed.Pool] = seed.Demand
		segmentKey := arbiterSegmentKey{Target: seed.Target, SegmentID: seed.SegmentID}
		meta := a.segments[segmentKey]
		if meta.Pools == nil {
			meta.Pools = make(map[string]int)
		}
		if meta.AcceptedAt.IsZero() {
			meta.AcceptedAt = seed.CreatedAt
		}
		meta.Pools[seed.Pool] = seed.Demand
		a.segments[segmentKey] = meta
	}
}

func (a *arbiter) seedJobVisibleLocked(seed reservationSeed) bool {
	for _, job := range seed.Jobs {
		pool, ok := a.jobPoolLocked(job)
		if !ok || pool != seed.Pool {
			continue
		}
		switch pool {
		case arbiterHostedPool:
			if (job.Status == arbiterJobQueuedStatus || job.Status == arbiterJobInProgressStatus) && a.snapshot.HostedInProgress > 0 {
				return true
			}
		default:
			if job.Status == arbiterJobInProgressStatus && a.snapshot.SelfHosted[pool].Busy > 0 {
				return true
			}
		}
	}
	return false
}

func (a *arbiter) ResourceView() map[string]ResourceSnapshot {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	resources := make(map[string]ResourceSnapshot, 1+len(a.selfHostedLabels))
	pendingHosted := a.pendingDemandLocked(arbiterHostedPool)
	maxConcurrent := a.effectiveMaxLocked()
	hosted := ResourceSnapshot{
		Pending:           pendingHosted,
		MaxConcurrentJobs: cloneInt(maxConcurrent),
		InProgress:        arbiterIntPtr(a.snapshot.HostedInProgress),
	}
	if maxConcurrent != nil {
		available := *maxConcurrent - a.snapshot.HostedInProgress - pendingHosted
		hosted.Available = arbiterIntPtr(available)
	}
	resources[arbiterHostedPool] = hosted
	for _, label := range a.selfHostedLabels {
		capacity := a.snapshot.SelfHosted[label]
		pending := a.pendingDemandLocked(label)
		available := capacity.Online - capacity.Busy - pending
		resources[label] = ResourceSnapshot{
			Online:    capacity.Online,
			Busy:      capacity.Busy,
			Pending:   pending,
			Available: arbiterIntPtr(available),
		}
	}
	return resources
}

func (a *arbiter) resolvePoolsLocked(candidate segmentCandidate) map[string]int {
	if candidate.Pools != nil {
		return clonePoolsPreserveNil(candidate.Pools)
	}
	if history, ok := a.demandHistory[candidate.Target]; ok && len(history) > 0 {
		return clonePoolsPreserveNil(history)
	}
	estimate := make(map[string]int)
	if a.effectiveMaxLocked() != nil {
		estimate[arbiterHostedPool] = 1
	}
	for _, label := range a.selfHostedLabels {
		estimate[label] = 1
	}
	return estimate
}

func (a *arbiter) poolsConflictLocked(pools map[string]int) bool {
	for pool, demand := range pools {
		if demand > 0 && a.snapshot.PoolConflicts[pool] {
			return true
		}
	}
	return false
}

func (a *arbiter) fitsLocked(pools map[string]int) (bool, string) {
	for _, pool := range arbiterSortedPoolNames(pools) {
		demand := pools[pool]
		if demand <= 0 {
			continue
		}
		available, limited := a.availableLocked(pool)
		if !limited {
			continue
		}
		if demand > available {
			return false, fmt.Sprintf(arbiterBlockedResourceFormat, pool, demand, available)
		}
	}
	return true, ""
}

func (a *arbiter) effectiveMaxLocked() *int {
	if a.snapshot.MaxConcurrentJobs != nil {
		return a.snapshot.MaxConcurrentJobs
	}
	return a.configuredMax
}

func (a *arbiter) availableLocked(pool string) (int, bool) {
	pending := a.pendingDemandLocked(pool)
	if pool == arbiterHostedPool {
		maxConcurrent := a.effectiveMaxLocked()
		if maxConcurrent == nil {
			return 0, false
		}
		return *maxConcurrent - a.snapshot.HostedInProgress - pending, true
	}
	capacity := a.snapshot.SelfHosted[pool]
	return capacity.Online - capacity.Busy - pending, true
}

func (a *arbiter) pendingDemandLocked(pool string) int {
	pending := 0
	for key, reservation := range a.reservations {
		if key.Pool == pool && reservation.State == arbiterPendingState {
			pending += reservation.Demand
		}
	}
	return pending
}

func (a *arbiter) hasReservationsLocked(key arbiterSegmentKey) bool {
	for reservationKey := range a.reservations {
		if reservationKey.Target == key.Target && reservationKey.SegmentID == key.SegmentID {
			return true
		}
	}
	return false
}

// TracksSegment reports whether the arbiter has a reservation, conflict mark,
// or queued candidate for the segment.
func (a *arbiter) TracksSegment(target string, segmentID int) bool {
	if a == nil {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	key := arbiterSegmentKey{Target: target, SegmentID: segmentID}
	if a.conflicts[key] || a.hasReservationsLocked(key) {
		return true
	}
	for _, candidate := range a.queue {
		if candidate.Target == target && candidate.SegmentID == segmentID {
			return true
		}
	}
	return false
}

func (a *arbiter) jobPoolLocked(job github.Job) (string, bool) {
	labels := make(map[string]bool, len(job.Labels))
	for _, label := range job.Labels {
		labels[label] = true
	}
	matched := make([]string, 0, 1)
	for _, configured := range a.selfHostedLabels {
		if labels[configured] {
			matched = append(matched, configured)
		}
	}
	selfHosted := labels[arbiterSelfHostedLabel] || len(matched) > 0
	if !selfHosted {
		return arbiterHostedPool, true
	}
	if len(matched) != 1 {
		return "", false
	}
	return matched[0], true
}

func (a *arbiter) snapshotOccupancyLocked(pool string) int {
	if pool == arbiterHostedPool {
		if a.snapshot.HostedInProgress < 0 {
			return 0
		}
		return a.snapshot.HostedInProgress
	}
	busy := a.snapshot.SelfHosted[pool].Busy
	if busy < 0 {
		return 0
	}
	return busy
}

func arbiterSortedPoolNames(pools map[string]int) []string {
	names := make([]string, 0, len(pools))
	for pool := range pools {
		names = append(names, pool)
	}
	sort.Strings(names)
	return names
}

func clonePoolsPreserveNil(pools map[string]int) map[string]int {
	if pools == nil {
		return nil
	}
	copied := make(map[string]int, len(pools))
	for pool, demand := range pools {
		copied[pool] = demand
	}
	return copied
}

func arbiterIntPtr(value int) *int {
	copied := value
	return &copied
}
