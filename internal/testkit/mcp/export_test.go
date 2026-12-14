package mcp

// SetProgressHookForTest installs fn after progress delivery for s in tests.
func SetProgressHookForTest(s *Session, fn func(Progress)) {
	if s == nil || s.state == nil {
		return
	}
	s.state.mu.Lock()
	s.state.afterEnqueue = fn
	s.state.mu.Unlock()
}
