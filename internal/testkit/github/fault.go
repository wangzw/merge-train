package github

import (
	"context"
	"net/http"
	"time"
)

type queuedFault struct {
	fault     Fault
	remaining int
}

func normalizeFault(fault Fault) queuedFault {
	fault = cloneFault(fault)
	times := fault.Times
	if times <= 0 {
		times = 1
	}
	return queuedFault{fault: fault, remaining: times}
}

func (f *FakeGitHub) consumeFault(method, path string) *Fault {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.faults {
		entry := &f.faults[i]
		if entry.remaining <= 0 {
			continue
		}
		if entry.fault.Endpoint != "" && !matchEndpointPattern(entry.fault.Endpoint, method, path) {
			continue
		}
		entry.remaining--
		fault := cloneFault(entry.fault)
		return &fault
	}
	return nil
}

func (f *FakeGitHub) unconsumedFaultsSnapshot() []Fault {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []Fault
	for _, entry := range f.faults {
		if entry.remaining <= 0 {
			continue
		}
		fault := cloneFault(entry.fault)
		fault.Times = entry.remaining
		out = append(out, fault)
	}
	return out
}

func faultResponse(fault Fault) routeResponse {
	status := fault.Status
	if status == 0 {
		status = http.StatusInternalServerError
	}
	headers := make(http.Header)
	for k, v := range fault.Headers {
		headers.Set(k, v)
	}
	bodyText := fault.Body
	if bodyText == "" {
		bodyText = `{"message":"injected fault"}`
	}
	if headers.Get("Content-Type") == "" {
		headers.Set("Content-Type", "application/json; charset=utf-8")
	}
	return routeResponse{
		Status:  status,
		Headers: headers,
		Body:    []byte(bodyText),
	}
}

func waitForDelay(ctx context.Context, delay time.Duration) bool {
	if delay <= 0 {
		return true
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
