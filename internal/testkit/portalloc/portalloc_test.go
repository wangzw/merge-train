package portalloc

import (
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

func netListenPort(port int) (net.Listener, error) {
	return net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
}

// TestChoosePortRange checks the selected candidate range for narrow and wide ephemeral ranges.
func TestChoosePortRange(t *testing.T) {
	tests := []struct {
		name      string
		low       int
		high      int
		wantFirst int
		wantLast  int
	}{
		{name: "default range", low: 32768, high: 60999, wantFirst: 10000, wantLast: 32767},
		{name: "no ports below ephemeral", low: 1024, high: 60999, wantFirst: 61000, wantLast: 65535},
		{name: "no ports outside ephemeral", low: 1024, high: 65535, wantFirst: 1024, wantLast: 65535},
		{name: "too few ports below ephemeral", low: 1100, high: 60999, wantFirst: 61000, wantLast: 65535},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			first, last, err := choosePortRange(tt.low, tt.high)
			if err != nil {
				t.Fatalf("choosePortRange(%d, %d) error = %v", tt.low, tt.high, err)
			}
			if first != tt.wantFirst || last != tt.wantLast {
				t.Fatalf("choosePortRange(%d, %d) = %d-%d, want %d-%d", tt.low, tt.high, first, last, tt.wantFirst, tt.wantLast)
			}
		})
	}
}

func hasEnoughOutsideRange(low, high int) bool {
	if low < 1 || high > 65535 || low > high {
		low, high = fallbackEphemeralLow, fallbackEphemeralHigh
	}
	below := 0
	if low > 1024 {
		below = low - 1024
	}
	aboveFirst := high + 1
	if aboveFirst < 1024 {
		aboveFirst = 1024
	}
	above := 0
	if aboveFirst <= 65535 {
		above = 65535 - aboveFirst + 1
	}
	return below >= minimumRangeSize || above >= minimumRangeSize
}

// TestReserveLoopbackUsesNonEphemeralRange checks reserved ports stay outside the ephemeral range unless too few ports exist outside it.
func TestReserveLoopbackUsesNonEphemeralRange(t *testing.T) {
	low, high := readEphemeralRange()
	if low < 1 || high > 65535 || low > high {
		low, high = fallbackEphemeralLow, fallbackEphemeralHigh
	}
	reservation := ReserveForTest(t)
	port := reservation.Port()
	if port <= 0 || port > 65535 {
		t.Fatalf("reserved port = %d, want within 1-65535", port)
	}
	if !hasEnoughOutsideRange(low, high) {
		return
	}
	if port >= low && port <= high {
		t.Fatalf("reserved port = %d, want outside ephemeral range %d-%d", port, low, high)
	}
}

// TestReserveLoopbackReleaseKeepsLockAndRebinds checks releasing the listener frees the port while keeping its lock.
func TestReserveLoopbackReleaseKeepsLockAndRebinds(t *testing.T) {
	reservation := ReserveForTest(t)
	port := reservation.Port()
	if err := reservation.Release(); err != nil {
		t.Fatalf("Release() error = %v", err)
	}
	external, err := netListenPort(port)
	if err != nil {
		t.Fatalf("listen after Release() on port %d: %v", port, err)
	}
	if err := external.Close(); err != nil {
		t.Fatalf("closing external listener: %v", err)
	}

	rebound := ReserveOnForTest(t, port)
	if rebound.Port() != port {
		t.Fatalf("ReserveOn() port = %d, want %d", rebound.Port(), port)
	}
	if other, err := netListenPort(port); err == nil {
		_ = other.Close()
		t.Fatalf("port %d was bindable while ReserveOn held it", port)
	}
	if err := rebound.Release(); err != nil {
		t.Fatalf("rebound Release() error = %v", err)
	}
	after, err := netListenPort(port)
	if err != nil {
		t.Fatalf("listen after rebound Release() on port %d: %v", port, err)
	}
	_ = after.Close()
}

// TestReserveLoopbackSkipsOccupiedCandidate checks an occupied first candidate is skipped for another port.
func TestReserveLoopbackSkipsOccupiedCandidate(t *testing.T) {
	first, last, err := testPortRange()
	if err != nil {
		t.Fatalf("testPortRange() error = %v", err)
	}
	size := last - first + 1
	var occupiedPort int
	var occupied net.Listener
	for attempt := 0; attempt < 8; attempt++ {
		candidate := first + startOffsetFor(nextStart.Load()+1, size)
		listener, listenErr := netListenPort(candidate)
		if listenErr == nil {
			occupiedPort = candidate
			occupied = listener
			break
		}
		nextStart.Add(1)
	}
	if occupied == nil {
		t.Fatalf("no bindable candidate port in %d-%d after 8 attempts", first, last)
	}
	t.Cleanup(func() { _ = occupied.Close() })

	reservation := ReserveForTest(t)
	if reservation.Port() == occupiedPort {
		t.Fatalf("ReserveForTest() returned occupied port %d", occupiedPort)
	}
}

// TestReserveLoopbackLocksAcrossProcesses checks another test process cannot reserve a locked port.
func TestReserveLoopbackLocksAcrossProcesses(t *testing.T) {
	reservation := ReserveForTest(t)
	port := reservation.Port()
	if err := reservation.Release(); err != nil {
		t.Fatalf("Release() error = %v", err)
	}
	command := exec.Command(os.Args[0], "-test.run=^TestReserveOnHelperProcess$", "--", strconv.Itoa(port))
	command.Env = append(os.Environ(), "PORTALLOC_HELPER_PORT="+strconv.Itoa(port))
	output, err := command.CombinedOutput()
	if err == nil {
		t.Fatalf("helper acquired port %d locked by parent\n%s", port, output)
	}
	if !strings.Contains(string(output), "reserved by another test process") {
		t.Fatalf("helper failure does not report lock contention: %v\n%s", err, output)
	}
}

// TestReserveLoopbackLocksAcrossProcessesWithDifferentTMPDIR checks processes with different TMPDIR share the port lock.
func TestReserveLoopbackLocksAcrossProcessesWithDifferentTMPDIR(t *testing.T) {
	reservation := ReserveForTest(t)
	port := reservation.Port()
	if err := reservation.Release(); err != nil {
		t.Fatalf("Release() error = %v", err)
	}
	parent := ReserveOnForTest(t, port)
	if err := parent.Release(); err != nil {
		t.Fatalf("parent Release() error = %v", err)
	}
	command := exec.Command(os.Args[0], "-test.run=^TestReserveOnHelperProcess$", "--", strconv.Itoa(port))
	command.Env = append(os.Environ(),
		"PORTALLOC_HELPER_PORT="+strconv.Itoa(port),
		"TMPDIR="+t.TempDir(),
	)
	output, err := command.CombinedOutput()
	if err == nil {
		t.Fatalf("helper with different TMPDIR acquired port %d locked by parent\n%s", port, output)
	}
	if !strings.Contains(string(output), "reserved by another test process") {
		t.Fatalf("helper failure does not report lock contention: %v\n%s", err, output)
	}
}

// TestReserveOnHelperProcess attempts to reserve the port held by the parent test process.
func TestReserveOnHelperProcess(t *testing.T) {
	value := os.Getenv("PORTALLOC_HELPER_PORT")
	if value == "" {
		return
	}
	port, err := strconv.Atoi(value)
	if err != nil {
		t.Fatalf("invalid helper port %q: %v", value, err)
	}
	reservation, err := ReserveOn(port)
	if err != nil {
		t.Fatalf("%v", err)
	}
	_ = reservation.Close()
	t.Fatalf("helper unexpectedly reserved port %d", port)
}
