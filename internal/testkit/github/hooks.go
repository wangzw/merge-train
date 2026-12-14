package github

type hookEntry struct {
	endpoint string
	point    HookPoint
	hook     func() bool
}

func (f *FakeGitHub) addHook(endpoint string, point HookPoint, hook func()) {
	if hook == nil {
		return
	}
	f.addAbortHook(endpoint, point, func() bool {
		hook()
		return false
	})
}

// AbortAt registers a hook at point that aborts the request when it returns true.
func (f *FakeGitHub) AbortAt(endpoint string, point HookPoint, hook func() bool) {
	if hook == nil {
		return
	}
	f.addAbortHook(endpoint, point, hook)
}

func (f *FakeGitHub) addAbortHook(endpoint string, point HookPoint, hook func() bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hooks = append(f.hooks, hookEntry{endpoint: endpoint, point: point, hook: hook})
}

func (f *FakeGitHub) runHooks(method, path string, point HookPoint) bool {
	f.mu.Lock()
	var matching []func() bool
	for _, entry := range f.hooks {
		if entry.point != point {
			continue
		}
		if entry.endpoint != "" && !matchEndpointPattern(entry.endpoint, method, path) {
			continue
		}
		matching = append(matching, entry.hook)
	}
	f.mu.Unlock()
	aborted := false
	for _, hook := range matching {
		if hook() {
			aborted = true
		}
	}
	return aborted
}
