package host

import (
	"errors"
	"fmt"
	"hash/fnv"
	"testing"

	"github.com/wangzw/merge-train/internal/problem"
)

func hostPortTestOffset(t *testing.T, root string, size int) int {
	t.Helper()
	hash := fnv.New64a()
	if _, err := hash.Write([]byte(root)); err != nil {
		t.Fatalf("hashing root: %v", err)
	}
	return int(hash.Sum64() % uint64(size))
}

// TestPortRangeAndAddressParsing checks port range and loopback listen address parsing boundaries.
func TestPortRangeAndAddressParsing(t *testing.T) {
	rangeCases := []struct {
		raw      string
		wantLow  int
		wantHigh int
		wantErr  bool
	}{
		{raw: "41000-41999", wantLow: 41000, wantHigh: 41999},
		{raw: " 1 - 2 ", wantLow: 1, wantHigh: 2},
		{raw: "65535-65535", wantLow: 65535, wantHigh: 65535},
		{raw: "41000", wantErr: true},
		{raw: "0-10", wantErr: true},
		{raw: "10-70000", wantErr: true},
		{raw: "42000-41000", wantErr: true},
		{raw: "a-b", wantErr: true},
	}
	for _, tc := range rangeCases {
		low, high, err := parsePortRange(tc.raw)
		if tc.wantErr {
			if err == nil {
				t.Errorf("parsePortRange(%q) error = nil, want error", tc.raw)
			}
			continue
		}
		if err != nil || low != tc.wantLow || high != tc.wantHigh {
			t.Errorf("parsePortRange(%q) = (%d, %d, %v), want (%d, %d, nil)", tc.raw, low, high, err, tc.wantLow, tc.wantHigh)
		}
	}

	addressCases := []struct {
		address string
		host    string
		port    int
		wantErr bool
	}{
		{address: "127.0.0.1:41731", host: "127.0.0.1", port: 41731},
		{address: "[::1]:41732", host: "::1", port: 41732},
		{address: "127.0.0.2:1234", host: "127.0.0.2", port: 1234},
		{address: "127.0.0.1:0", wantErr: true},
		{address: "127.0.0.1:70000", wantErr: true},
		{address: "0.0.0.0:41731", wantErr: true},
		{address: "192.168.1.2:41731", wantErr: true},
		{address: "localhost:41731", wantErr: true},
		{address: "127.0.0.1", wantErr: true},
		{address: " ", wantErr: true},
	}
	for _, tc := range addressCases {
		host, port, err := parseLoopbackListenAddress(tc.address)
		if tc.wantErr {
			if err == nil {
				t.Errorf("parseLoopbackListenAddress(%q) error = nil, want error", tc.address)
			}
			continue
		}
		if err != nil || host != tc.host || port != tc.port {
			t.Errorf("parseLoopbackListenAddress(%q) = (%q, %d, %v), want (%q, %d, nil)", tc.address, host, port, err, tc.host, tc.port)
		}
	}
}

// TestPortProbeLoopback checks the real loopback probe reports an occupied port unavailable and an idle one available.
func TestPortProbeLoopback(t *testing.T) {
	port, listener := hostCfgTestOccupiedPort(t)
	if err := probeLoopbackPort(port); err == nil {
		t.Errorf("probeLoopbackPort(%d) on occupied port = nil, want error", port)
	}
	if err := listener.Close(); err != nil {
		t.Fatalf("closing occupied listener: %v", err)
	}
	if err := probeLoopbackPort(port); err != nil {
		t.Errorf("probeLoopbackPort(%d) on freed port error = %v", port, err)
	}
}

// TestPortAllocationFNVStartNextAndWrap checks allocation starts at the FNV offset, advances on conflicts and wraps around.
func TestPortAllocationFNVStartNextAndWrap(t *testing.T) {
	const low, high = 41000, 41005
	size := high - low + 1
	root := t.TempDir()
	start := low + hostPortTestOffset(t, root, size)

	t.Run("first free is FNV start", func(t *testing.T) {
		var attempts []int
		probe := func(port int) error {
			attempts = append(attempts, port)
			return nil
		}
		got, err := allocateLoopbackPort(root, fmt.Sprintf("%d-%d", low, high), probe)
		if err != nil {
			t.Fatalf("allocateLoopbackPort() error = %v", err)
		}
		if got != start {
			t.Errorf("allocated port = %d, want FNV start %d", got, start)
		}
		if len(attempts) == 0 || attempts[0] != start {
			t.Errorf("first attempted port = %v, want start %d", attempts, start)
		}
	})

	t.Run("occupied start advances", func(t *testing.T) {
		occupied := map[int]bool{start: true}
		var attempts []int
		probe := func(port int) error {
			attempts = append(attempts, port)
			if occupied[port] {
				return errors.New("address already in use")
			}
			return nil
		}
		next := low + (start-low+1)%size
		got, err := allocateLoopbackPort(root, fmt.Sprintf("%d-%d", low, high), probe)
		if err != nil {
			t.Fatalf("allocateLoopbackPort() error = %v", err)
		}
		if got != next {
			t.Errorf("allocated port = %d, want next %d", got, next)
		}
		if len(attempts) < 2 || attempts[0] != start || attempts[1] != next {
			t.Errorf("attempt order = %v, want [%d %d ...]", attempts, start, next)
		}
	})

	t.Run("wraps around end of range", func(t *testing.T) {
		wrapRoot := root
		wrapStart := start
		for i := 0; i < 64 && wrapStart == low; i++ {
			wrapRoot = fmt.Sprintf("%s-%d", root, i)
			wrapStart = low + hostPortTestOffset(t, wrapRoot, size)
		}
		if wrapStart == low {
			t.Fatalf("could not find a root with a non-zero FNV offset")
		}
		occupied := map[int]bool{}
		for port := wrapStart; port <= high; port++ {
			occupied[port] = true
		}
		var attempts []int
		probe := func(port int) error {
			attempts = append(attempts, port)
			if occupied[port] {
				return errors.New("address already in use")
			}
			return nil
		}
		got, err := allocateLoopbackPort(wrapRoot, fmt.Sprintf("%d-%d", low, high), probe)
		if err != nil {
			t.Fatalf("allocateLoopbackPort() wrap error = %v", err)
		}
		if got != low {
			t.Errorf("wrapped port = %d, want %d", got, low)
		}
		if len(attempts) < 2 || attempts[0] != wrapStart || attempts[len(attempts)-1] != low {
			t.Errorf("wrap attempts = %v, want start %d and last %d", attempts, wrapStart, low)
		}
	})

	t.Run("exhausted range", func(t *testing.T) {
		var attempts []int
		probe := func(port int) error {
			attempts = append(attempts, port)
			return errors.New("address already in use")
		}
		_, err := allocateLoopbackPort(root, fmt.Sprintf("%d-%d", low, high), probe)
		if identifierOfHostTest(err) != "port-exhausted" {
			t.Fatalf("exhausted error = %v, want port-exhausted", err)
		}
		if len(attempts) != size {
			t.Errorf("attempts = %d, want %d", len(attempts), size)
		}
		seen := map[int]bool{}
		for _, port := range attempts {
			seen[port] = true
		}
		if len(seen) != size {
			t.Errorf("attempted distinct ports = %d, want %d", len(seen), size)
		}
	})
}

// TestPortRequestedProbeClassification checks --port validation and occupied port mapping.
func TestPortRequestedProbeClassification(t *testing.T) {
	var validationErr *problem.ConfigError
	if err := probeRequestedPort(0, func(int) error { return nil }); !errors.As(err, &validationErr) {
		t.Errorf("probeRequestedPort(0) error = %v, want *problem.ConfigError", err)
	}
	var attempted int
	if err := probeRequestedPort(41731, func(port int) error {
		attempted = port
		return errors.New("address already in use")
	}); identifierOfHostTest(err) != "port-in-use" {
		t.Errorf("probeRequestedPort occupied error = %v, want port-in-use", err)
	}
	if attempted != 41731 {
		t.Errorf("probed port = %d, want 41731", attempted)
	}
	if err := probeRequestedPort(41731, func(port int) error {
		if port != 41731 {
			t.Errorf("probed port = %d, want 41731", port)
		}
		return nil
	}); err != nil {
		t.Errorf("probeRequestedPort free error = %v", err)
	}
}
