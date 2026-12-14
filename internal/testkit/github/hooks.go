package github

type hookEntry struct {
	endpoint string
	point    HookPoint
	hook     func()
}

func (f *FakeGitHub) addHook(endpoint string, point HookPoint, hook func()) {
	if hook == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hooks = append(f.hooks, hookEntry{endpoint: endpoint, point: point, hook: hook})
}

func (f *FakeGitHub) runHooks(method, path string, point HookPoint) {
	f.mu.Lock()
	var matching []func()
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
	for _, hook := range matching {
		hook()
	}
}
