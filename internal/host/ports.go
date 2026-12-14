package host

import (
	"errors"
	"fmt"
	"hash/fnv"
	"net"
	"strconv"
	"strings"

	"github.com/wangzw/merge-train/internal/problem"
)

type hostPortError struct {
	identifierValue string
	message         string
}

func (e *hostPortError) identifier() string { return e.identifierValue }

func (e *hostPortError) Error() string {
	return e.identifierValue + ": " + e.message
}

func parsePortRange(raw string) (int, int, error) {
	text := strings.TrimSpace(raw)
	startText, endText, ok := strings.Cut(text, "-")
	if !ok {
		return 0, 0, errors.New("must be a closed range written start-end, such as 41000-41999")
	}
	start, err := strconv.Atoi(strings.TrimSpace(startText))
	if err != nil || start < 1 || start > 65535 {
		return 0, 0, errors.New("start port must be between 1 and 65535")
	}
	end, err := strconv.Atoi(strings.TrimSpace(endText))
	if err != nil || end < 1 || end > 65535 {
		return 0, 0, errors.New("end port must be between 1 and 65535")
	}
	if start > end {
		return 0, 0, errors.New("start port must not exceed end port")
	}
	return start, end, nil
}

func parseLoopbackListenAddress(address string) (string, int, error) {
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		return "", 0, errors.New("must be a loopback address with a port, such as 127.0.0.1:41731 or [::1]:41731")
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return "", 0, errors.New("must listen on a loopback address")
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return "", 0, errors.New("port must be between 1 and 65535")
	}
	return host, port, nil
}

func fnvPortOffset(root string, size int) int {
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(root))
	return int(hash.Sum64() % uint64(size))
}

type loopbackPortProbe func(port int) error

func probeLoopbackPort(port int) error {
	listener, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		return err
	}
	return listener.Close()
}

func probeRequestedPort(port int, probe loopbackPortProbe) error {
	if port < 1 || port > 65535 {
		return &problem.ConfigError{
			Key:    "http.listeners.loopback.address",
			Value:  strconv.Itoa(port),
			Detail: "port must be between 1 and 65535",
		}
	}
	if probe == nil {
		probe = probeLoopbackPort
	}
	if err := probe(port); err != nil {
		return &hostPortError{
			identifierValue: "port-in-use",
			message:         fmt.Sprintf("127.0.0.1:%d is not available: %v", port, err),
		}
	}
	return nil
}

func allocateLoopbackPort(root, portRange string, probe loopbackPortProbe) (int, error) {
	start, end, err := parsePortRange(portRange)
	if err != nil {
		return 0, &problem.ConfigError{
			Key:    "host.port-range",
			Value:  portRange,
			Detail: err.Error(),
		}
	}
	if probe == nil {
		probe = probeLoopbackPort
	}
	size := end - start + 1
	offset := fnvPortOffset(root, size)
	for i := 0; i < size; i++ {
		port := start + (offset+i)%size
		if probe(port) == nil {
			return port, nil
		}
	}
	return 0, &hostPortError{
		identifierValue: "port-exhausted",
		message:         fmt.Sprintf("no available port in range %s", portRange),
	}
}
