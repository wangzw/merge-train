package host

import (
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

type githubRepository struct {
	Owner string
	Repo  string
}

var placeholderGitHubRepository = githubRepository{Owner: "example", Repo: "project"}

func resolveGitHubRepository(root string) githubRepository {
	repository, ok := parseGitHubRemoteURL(readOriginRemoteURL(root))
	if !ok {
		return placeholderGitHubRepository
	}
	return repository
}

func readOriginRemoteURL(root string) string {
	cmd := exec.Command("git", "-C", root, "-c", "safe.directory="+root, "remote", "get-url", "origin")
	cmd.Env = gitLocalConfigEnv()
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSuffix(string(out), "\n")
}

func gitLocalConfigEnv() []string {
	env := make([]string, 0, len(os.Environ())+2)
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "GIT_") {
			continue
		}
		env = append(env, entry)
	}
	return append(env, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
}

func parseGitHubRemoteURL(raw string) (githubRepository, bool) {
	if raw == "" || !utf8.ValidString(raw) || strings.ContainsAny(raw, "?#") || hasURLWhitespaceOrControl(raw) {
		return githubRepository{}, false
	}
	if strings.Contains(raw, "://") {
		return parseGitHubURL(raw)
	}
	return parseGitHubSCPLikeURL(raw)
}

func parseGitHubURL(raw string) (githubRepository, bool) {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Opaque != "" || parsed.Host == "" {
		return githubRepository{}, false
	}
	scheme := strings.ToLower(parsed.Scheme)
	switch scheme {
	case "http", "https", "ssh", "git":
	default:
		return githubRepository{}, false
	}
	if !strings.EqualFold(parsed.Hostname(), "github.com") {
		return githubRepository{}, false
	}
	if strings.Contains(strings.ToLower(parsed.RawPath), "%2f") {
		return githubRepository{}, false
	}
	if scheme == "git" && parsed.User != nil {
		return githubRepository{}, false
	}
	if scheme != "ssh" {
		if strings.Contains(parsed.Host, ":") {
			return githubRepository{}, false
		}
		return parseGitHubRepositoryPath(parsed.Path)
	}
	if port := parsed.Port(); port != "" {
		if !validURLPort(port) {
			return githubRepository{}, false
		}
	} else if strings.Contains(parsed.Host, ":") {
		return githubRepository{}, false
	}
	return parseGitHubRepositoryPath(parsed.Path)
}

func parseGitHubSCPLikeURL(raw string) (githubRepository, bool) {
	colon := strings.IndexByte(raw, ':')
	if colon <= 0 {
		return githubRepository{}, false
	}
	hostPart := raw[:colon]
	pathPart := raw[colon+1:]
	if at := strings.LastIndexByte(hostPart, '@'); at >= 0 {
		user := hostPart[:at]
		hostPart = hostPart[at+1:]
		if user == "" || strings.ContainsAny(user, "@/\\") {
			return githubRepository{}, false
		}
	}
	if !strings.EqualFold(hostPart, "github.com") {
		return githubRepository{}, false
	}
	return parseGitHubRepositoryPath(pathPart)
}

func parseGitHubRepositoryPath(rawPath string) (githubRepository, bool) {
	trimmed := strings.Trim(rawPath, "/")
	if trimmed == "" {
		return githubRepository{}, false
	}
	segments := strings.Split(trimmed, "/")
	if len(segments) != 2 {
		return githubRepository{}, false
	}
	owner := segments[0]
	repo := strings.TrimSuffix(segments[1], ".git")
	if !validGitHubPathSegment(owner) || !validGitHubPathSegment(repo) {
		return githubRepository{}, false
	}
	return githubRepository{Owner: owner, Repo: repo}, true
}

func validGitHubPathSegment(value string) bool {
	if value == "" || value == "." || value == ".." || !utf8.ValidString(value) {
		return false
	}
	for _, r := range value {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func validURLPort(port string) bool {
	for _, r := range port {
		if r < '0' || r > '9' {
			return false
		}
	}
	number, err := strconv.Atoi(port)
	return err == nil && number >= 1 && number <= 65535
}

func hasURLWhitespaceOrControl(value string) bool {
	for _, r := range value {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return true
		}
	}
	return false
}
