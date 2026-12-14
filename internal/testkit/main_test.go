package testkit

import (
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	previous, had := os.LookupEnv("MERGE_TRAIN_GITHUB_TOKEN")
	if err := os.Setenv("MERGE_TRAIN_GITHUB_TOKEN", defaultGitHubToken); err != nil {
		panic(err)
	}
	code := m.Run()
	if had {
		_ = os.Setenv("MERGE_TRAIN_GITHUB_TOKEN", previous)
	} else {
		_ = os.Unsetenv("MERGE_TRAIN_GITHUB_TOKEN")
	}
	os.Exit(code)
}
