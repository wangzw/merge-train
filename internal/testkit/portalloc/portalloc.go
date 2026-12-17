// Package portalloc reserves loopback ports for tests, preferring ports
// outside the kernel's ephemeral range, guarded by a per-port cross-process
// file lock. Processes of different users use separate lock directories and
// do not lock each other.
package portalloc

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
)

const (
	ephemeralRangePath    = "/proc/sys/net/ipv4/ip_local_port_range"
	fallbackEphemeralLow  = 32768
	fallbackEphemeralHigh = 60999
	preferredRangeStart   = 10000
	minimumRangeSize      = 1024
	minimumTestPort       = 1024
	maximumTestPort       = 65535
	lockRootDir           = "/tmp"
	lockDirName           = "merge-train-test-ports"
)

// ErrIPv6Unavailable reports that IPv6 loopback cannot listen on this host.
var ErrIPv6Unavailable = errors.New("IPv6 loopback unavailable")

// Reservation holds a test port, its lock and, until released, its listener.
type Reservation struct {
	port     int
	lock     *portLock
	mu       sync.Mutex
	listener net.Listener
	closed   bool
}

type portLock struct {
	port int
	file *os.File
	refs int
}

var heldLocks = struct {
	sync.Mutex
	byPort map[int]*portLock
}{byPort: map[int]*portLock{}}

var (
	rangeOnce       sync.Once
	cachedRangeFrom int
	cachedRangeTo   int
	cachedRangeErr  error
	nextStart       atomic.Uint64
)

// Port returns the reserved port number.
func (r *Reservation) Port() int {
	return r.port
}

// Listener returns the listener bound to the reserved port, or nil after it was released.
func (r *Reservation) Listener() net.Listener {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.listener
}

// Release closes the listener while keeping the port lock held until Close.
func (r *Reservation) Release() error {
	r.mu.Lock()
	listener := r.listener
	r.listener = nil
	r.mu.Unlock()
	if listener == nil {
		return nil
	}
	if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

// Close releases the listener and drops this reservation's reference to the port lock.
func (r *Reservation) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.mu.Unlock()
	return errors.Join(r.Release(), releaseLockRef(r.lock))
}

// ReserveLoopback reserves a free IPv4 loopback port with its listener held open.
func ReserveLoopback() (*Reservation, error) {
	return reserveOnHost("tcp", "127.0.0.1")
}

// ReserveLoopbackIPv6 reserves a free IPv6 loopback port with its listener held open.
func ReserveLoopbackIPv6() (*Reservation, error) {
	return reserveOnHost("tcp6", "::1")
}

// ReserveOn binds a specific IPv4 loopback port, sharing an existing port lock when held.
func ReserveOn(port int) (*Reservation, error) {
	if port < 1 || port > 65535 {
		return nil, fmt.Errorf("test port %d is outside 1-65535", port)
	}
	lock, ok, err := shareOrLockPort(port)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("test port %d is reserved by another test process", port)
	}
	listener, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		_ = releaseLockRef(lock)
		return nil, fmt.Errorf("binding test port %d: %w", port, err)
	}
	return &Reservation{port: port, lock: lock, listener: listener}, nil
}

// ReserveForTest reserves an IPv4 loopback port and registers its cleanup on t.
func ReserveForTest(t testing.TB) *Reservation {
	t.Helper()
	reservation, err := ReserveLoopback()
	if err != nil {
		t.Fatalf("reserving loopback test port: %v", err)
	}
	t.Cleanup(func() { _ = reservation.Close() })
	return reservation
}

// ReserveIPv6ForTest reserves an IPv6 loopback port, skipping t when IPv6 loopback is unavailable.
func ReserveIPv6ForTest(t testing.TB) *Reservation {
	t.Helper()
	reservation, err := ReserveLoopbackIPv6()
	if errors.Is(err, ErrIPv6Unavailable) {
		t.Skipf("IPv6 loopback unavailable: %v", err)
	}
	if err != nil {
		t.Fatalf("reserving IPv6 loopback test port: %v", err)
	}
	t.Cleanup(func() { _ = reservation.Close() })
	return reservation
}

// ReserveOnForTest binds a specific IPv4 loopback port and registers its cleanup on t.
func ReserveOnForTest(t testing.TB, port int) *Reservation {
	t.Helper()
	reservation, err := ReserveOn(port)
	if err != nil {
		t.Fatalf("reserving loopback test port %d: %v", port, err)
	}
	t.Cleanup(func() { _ = reservation.Close() })
	return reservation
}

func reserveOnHost(network, host string) (*Reservation, error) {
	first, last, err := testPortRange()
	if err != nil {
		return nil, err
	}
	size := last - first + 1
	offset := startOffset(size)
	var lastErr error
	for i := 0; i < size; i++ {
		port := first + (offset+i)%size
		lock, ok, lockErr := lockFreePort(port)
		if lockErr != nil {
			return nil, fmt.Errorf("locking test port %d: %w", port, lockErr)
		}
		if !ok {
			continue
		}
		listener, listenErr := net.Listen(network, net.JoinHostPort(host, strconv.Itoa(port)))
		if listenErr != nil {
			if releaseErr := releaseNewLock(lock); releaseErr != nil {
				return nil, fmt.Errorf("unlocking test port %d: %w", port, releaseErr)
			}
			if errors.Is(listenErr, syscall.EADDRNOTAVAIL) || errors.Is(listenErr, syscall.EAFNOSUPPORT) {
				if network == "tcp6" {
					return nil, fmt.Errorf("%w: %v", ErrIPv6Unavailable, listenErr)
				}
				return nil, fmt.Errorf("binding %s port %d: %w", host, port, listenErr)
			}
			lastErr = listenErr
			continue
		}
		return &Reservation{port: port, lock: lock, listener: listener}, nil
	}
	if lastErr != nil {
		return nil, fmt.Errorf("no free test port in %d-%d: %w", first, last, lastErr)
	}
	return nil, fmt.Errorf("no free test port in %d-%d", first, last)
}

func startOffset(size int) int {
	return startOffsetFor(nextStart.Add(1), size)
}

func startOffsetFor(sequence uint64, size int) int {
	seed := uint64(os.Getpid())*0x9e3779b97f4a7c15 + sequence*0xbf58476d1ce4e5b9
	seed ^= seed >> 29
	return int(seed % uint64(size))
}

func testPortRange() (int, int, error) {
	rangeOnce.Do(func() {
		cachedRangeFrom, cachedRangeTo, cachedRangeErr = choosePortRange(readEphemeralRange())
	})
	return cachedRangeFrom, cachedRangeTo, cachedRangeErr
}

func readEphemeralRange() (int, int) {
	data, err := os.ReadFile(ephemeralRangePath)
	if err != nil {
		return fallbackEphemeralLow, fallbackEphemeralHigh
	}
	fields := strings.Fields(string(data))
	if len(fields) != 2 {
		return fallbackEphemeralLow, fallbackEphemeralHigh
	}
	low, lowErr := strconv.Atoi(fields[0])
	high, highErr := strconv.Atoi(fields[1])
	if lowErr != nil || highErr != nil {
		return fallbackEphemeralLow, fallbackEphemeralHigh
	}
	return low, high
}

// choosePortRange returns a range outside the ephemeral range when one side
// has enough ports, and falls back to the unprivileged ephemeral range otherwise.
func choosePortRange(low, high int) (int, int, error) {
	if low < 1 || high > maximumTestPort || low > high {
		low, high = fallbackEphemeralLow, fallbackEphemeralHigh
	}
	belowLast := low - 1
	if belowLast >= minimumTestPort {
		belowFirst := preferredRangeStart
		if belowLast-belowFirst+1 < minimumRangeSize {
			belowFirst = minimumTestPort
		}
		if belowLast-belowFirst+1 >= minimumRangeSize {
			return belowFirst, belowLast, nil
		}
	}
	aboveFirst := high + 1
	if aboveFirst < minimumTestPort {
		aboveFirst = minimumTestPort
	}
	if aboveFirst <= maximumTestPort && maximumTestPort-aboveFirst+1 >= minimumRangeSize {
		return aboveFirst, maximumTestPort, nil
	}
	fallbackFirst := low
	if fallbackFirst < minimumTestPort {
		fallbackFirst = minimumTestPort
	}
	return fallbackFirst, high, nil
}

func lockFreePort(port int) (*portLock, bool, error) {
	heldLocks.Lock()
	if heldLocks.byPort[port] != nil {
		heldLocks.Unlock()
		return nil, false, nil
	}
	heldLocks.Unlock()

	lock, acquired, err := acquirePortLock(port)
	if err != nil || !acquired {
		return nil, false, err
	}
	heldLocks.Lock()
	if heldLocks.byPort[port] != nil {
		heldLocks.Unlock()
		if releaseErr := lock.release(); releaseErr != nil {
			return nil, false, releaseErr
		}
		return nil, false, nil
	}
	heldLocks.byPort[port] = lock
	heldLocks.Unlock()
	return lock, true, nil
}

func shareOrLockPort(port int) (*portLock, bool, error) {
	heldLocks.Lock()
	if lock := heldLocks.byPort[port]; lock != nil {
		lock.refs++
		heldLocks.Unlock()
		return lock, true, nil
	}
	heldLocks.Unlock()
	return lockFreePort(port)
}

func releaseNewLock(lock *portLock) error {
	heldLocks.Lock()
	if heldLocks.byPort[lock.port] == lock {
		delete(heldLocks.byPort, lock.port)
	}
	heldLocks.Unlock()
	return lock.release()
}

func releaseLockRef(lock *portLock) error {
	if lock == nil {
		return nil
	}
	heldLocks.Lock()
	if heldLocks.byPort[lock.port] == lock {
		lock.refs--
		if lock.refs <= 0 {
			delete(heldLocks.byPort, lock.port)
			heldLocks.Unlock()
			return lock.release()
		}
	}
	heldLocks.Unlock()
	return nil
}

func acquirePortLock(port int) (*portLock, bool, error) {
	// The lock directory is fixed rather than under TMPDIR so processes with
	// different TMPDIR values share locks.
	dir := filepath.Join(lockRootDir, fmt.Sprintf("%s-%d", lockDirName, os.Getuid()))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, false, err
	}
	path := filepath.Join(dir, fmt.Sprintf("port-%d.lock", port))
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, false, err
	}
	for {
		err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return &portLock{port: port, file: file, refs: 1}, true, nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		_ = file.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, false, nil
		}
		return nil, false, err
	}
}

func (l *portLock) release() error {
	unlockErr := syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
	closeErr := l.file.Close()
	return errors.Join(unlockErr, closeErr)
}
