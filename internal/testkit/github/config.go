package github

import "time"

// Clock supplies simulated time for scripted state.
type Clock interface {
	// Now returns the current simulated time.
	Now() time.Time
}

// Remote backs the git ref endpoints with a repository.
type Remote interface {
	// RemoteHead returns the commit SHA of ref and whether the branch exists.
	RemoteHead(ref string) (sha string, ok bool)
	// UpdateRemoteRef fast-forwards ref to sha; it returns a RefUpdateFailure for rejected updates.
	UpdateRemoteRef(ref, sha string) error
	// DeleteRemoteRef deletes ref; it returns a RefUpdateFailure when the branch is missing.
	DeleteRemoteRef(ref string) error
}

// RemoteComparer computes commit ancestry over the fake remote repository.
// It returns the relation of head to base, whether both commits exist, and
// any repository error.
type RemoteComparer interface {
	CompareRemoteCommits(base, head string) (relation string, found bool, err error)
}

// RefUpdateFailure classifies a failed remote ref update.
type RefUpdateFailure interface {
	error
	// IsNotFastForward reports whether the update would discard remote commits.
	IsNotFastForward() bool
	// IsRefNotFound reports whether the branch or commit does not exist.
	IsRefNotFound() bool
}

// Config configures a FakeGitHub instance.
type Config struct {
	// Owner is the repository owner accepted in request paths.
	Owner string
	// Repo is the repository name accepted in request paths.
	Repo string
	// Remote backs the git ref endpoints; nil reports remote-backed branches as missing.
	Remote Remote
	// Clock supplies simulated time; nil uses the system clock.
	Clock Clock
	// AbnormalPaginationAfter keeps emitting a next link from this page onward; zero disables it.
	AbnormalPaginationAfter int
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }
