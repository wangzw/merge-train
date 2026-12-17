package host

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"text/template"
)

type managedConfigOptions struct {
	ProjectRoot string
	ConfigPath  string
	LogsDir     string
	Daemon      string
	LabelPrefix string
	BinaryPath  string
	GOOS        string
	HomeDir     string
	UID         int
}

type managedConfigResult struct {
	Daemon         string
	File           string
	LoadCommands   []string
	UnloadCommands []string
}

type managedConfigError struct {
	detail string
	cause  error
}

func (e *managedConfigError) identifier() string { return "managed-config-failed" }

func (e *managedConfigError) Error() string {
	if e.detail != "" && e.cause != nil {
		return fmt.Sprintf("managed-config-failed: %s: %v", e.detail, e.cause)
	}
	if e.cause != nil {
		return fmt.Sprintf("managed-config-failed: %v", e.cause)
	}
	return "managed-config-failed: " + e.detail
}

func (e *managedConfigError) Unwrap() error { return e.cause }

var managedXMLEscaper = strings.NewReplacer(
	"&", "&amp;",
	"<", "&lt;",
	">", "&gt;",
	`"`, "&quot;",
	"'", "&apos;",
)

func managedXMLEscape(value string) string { return managedXMLEscaper.Replace(value) }

type managedLaunchdData struct {
	Label             string
	ProgramArguments  []string
	WorkingDirectory  string
	StandardOutPath   string
	StandardErrorPath string
}

type managedSystemdData struct {
	WorkingDirectory string
	ExecStart        string
	EnvironmentFile  string
	StandardOutput   string
	StandardError    string
}

var managedLaunchdTemplate = template.Must(template.New("launchd").Funcs(template.FuncMap{
	"xml": managedXMLEscape,
}).Parse(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>{{ xml .Label }}</string>
	<key>ProgramArguments</key>
	<array>{{ range .ProgramArguments }}
		<string>{{ xml . }}</string>{{ end }}
	</array>
	<key>WorkingDirectory</key>
	<string>{{ xml .WorkingDirectory }}</string>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<dict>
		<key>SuccessfulExit</key>
		<false/>
	</dict>
	<key>ThrottleInterval</key>
	<integer>10</integer>
	<key>StandardOutPath</key>
	<string>{{ xml .StandardOutPath }}</string>
	<key>StandardErrorPath</key>
	<string>{{ xml .StandardErrorPath }}</string>
</dict>
</plist>
`))

var managedSystemdTemplate = template.Must(template.New("systemd").Parse(`[Unit]
Description=merge-train

[Service]
Type=simple
WorkingDirectory={{ .WorkingDirectory }}
ExecStart={{ .ExecStart }}
Environment=GOTRACEBACK=crash
EnvironmentFile={{ .EnvironmentFile }}
Restart=on-failure
RestartSec=5
RestartPreventExitStatus=2
LimitCORE=0
StandardOutput=append:{{ .StandardOutput }}
StandardError=append:{{ .StandardError }}

[Install]
WantedBy=default.target
`))

func renderManagedLaunchd(data managedLaunchdData) ([]byte, error) {
	var buf bytes.Buffer
	if err := managedLaunchdTemplate.Execute(&buf, data); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func renderManagedSystemd(data managedSystemdData) ([]byte, error) {
	var buf bytes.Buffer
	if err := managedSystemdTemplate.Execute(&buf, data); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func resolveManagedDaemon(kind, goos string) (string, error) {
	switch kind {
	case "launchd", "systemd", "none":
		return kind, nil
	case "auto":
		switch goos {
		case "darwin":
			return "launchd", nil
		case "linux":
			return "systemd", nil
		default:
			return "none", nil
		}
	default:
		return "", &managedConfigError{detail: fmt.Sprintf("unsupported daemon %q", kind)}
	}
}

func managedSlug(root string) string {
	cleaned := filepath.Clean(root)
	lowered := strings.ToLower(filepath.Base(cleaned))
	var b strings.Builder
	for _, r := range lowered {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	name := strings.Trim(b.String(), "-")
	if name == "" {
		name = "project"
	}
	sum := sha256.Sum256([]byte(cleaned))
	return name + hex.EncodeToString(sum[:])[:8]
}

func managedSystemdValue(value string) string {
	return strings.ReplaceAll(value, "%", "%%")
}

func managedSystemdEnvironmentFile(homeDir string) string {
	return "-" + managedSystemdValue(filepath.Join(homeDir, ".config", "merge-train", "github.env"))
}

func managedExecStart(args []string) string {
	parts := make([]string, len(args))
	for i, arg := range args {
		parts[i] = managedQuoteExecArg(arg)
	}
	return strings.Join(parts, " ")
}

func managedQuoteExecArg(arg string) string {
	escaped := strings.ReplaceAll(arg, "%", "%%")
	escaped = strings.ReplaceAll(escaped, "$", "$$")
	if arg == "" {
		return `""`
	}
	if !strings.ContainsAny(arg, " \t\n\r\"'\\;") {
		return escaped
	}
	escaped = strings.ReplaceAll(escaped, `\`, `\\`)
	escaped = strings.ReplaceAll(escaped, `"`, `\"`)
	return `"` + escaped + `"`
}

func managedQuoteCommandArg(arg string) string {
	if arg == "" {
		return "''"
	}
	if !strings.ContainsAny(arg, " \t\n\r'\"\\$`;&|<>()[]{}*?!#~") {
		return arg
	}
	return "'" + strings.ReplaceAll(arg, "'", `'"'"'`) + "'"
}

func writeManagedConfig(opts managedConfigOptions) (managedConfigResult, error) {
	daemon, err := resolveManagedDaemon(opts.Daemon, opts.GOOS)
	if err != nil {
		return managedConfigResult{}, err
	}
	result := managedConfigResult{Daemon: daemon}
	if daemon == "none" {
		return result, nil
	}

	args := []string{
		opts.BinaryPath,
		"--project", opts.ProjectRoot,
		"--config", opts.ConfigPath,
		"serve",
	}
	outLog := filepath.Join(opts.LogsDir, "daemon.out.log")
	errLog := filepath.Join(opts.LogsDir, "daemon.err.log")
	slug := managedSlug(opts.ProjectRoot)

	switch daemon {
	case "launchd":
		label := opts.LabelPrefix + "." + slug
		file := filepath.Join(opts.HomeDir, "Library", "LaunchAgents", label+".plist")
		content, err := renderManagedLaunchd(managedLaunchdData{
			Label:             label,
			ProgramArguments:  args,
			WorkingDirectory:  opts.ProjectRoot,
			StandardOutPath:   outLog,
			StandardErrorPath: errLog,
		})
		if err != nil {
			return managedConfigResult{}, &managedConfigError{detail: file, cause: err}
		}
		if err := writeManagedAtomic(file, content); err != nil {
			return managedConfigResult{}, &managedConfigError{detail: file, cause: err}
		}
		result.File = file
		quotedFile := managedQuoteCommandArg(file)
		result.LoadCommands = []string{
			fmt.Sprintf("launchctl bootstrap gui/%d %s", opts.UID, quotedFile),
		}
		result.UnloadCommands = []string{
			fmt.Sprintf("launchctl bootout gui/%d %s", opts.UID, quotedFile),
		}
		return result, nil
	case "systemd":
		unit := slug + ".service"
		file := filepath.Join(opts.HomeDir, ".config", "systemd", "user", unit)
		content, err := renderManagedSystemd(managedSystemdData{
			WorkingDirectory: managedSystemdValue(opts.ProjectRoot),
			ExecStart:        managedExecStart(args),
			EnvironmentFile:  managedSystemdEnvironmentFile(opts.HomeDir),
			StandardOutput:   managedSystemdValue(outLog),
			StandardError:    managedSystemdValue(errLog),
		})
		if err != nil {
			return managedConfigResult{}, &managedConfigError{detail: file, cause: err}
		}
		if err := writeManagedAtomic(file, content); err != nil {
			return managedConfigResult{}, &managedConfigError{detail: file, cause: err}
		}
		result.File = file
		result.LoadCommands = []string{
			"systemctl --user daemon-reload",
			"systemctl --user enable --now " + unit,
		}
		result.UnloadCommands = []string{
			"systemctl --user disable --now " + unit,
		}
		return result, nil
	default:
		return managedConfigResult{}, &managedConfigError{detail: "unsupported daemon " + daemon}
	}
}

func writeManagedAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	renamed := false
	defer func() {
		if !renamed {
			_ = os.Remove(tmp)
		}
	}()
	if err := f.Chmod(0o644); err != nil {
		_ = f.Close()
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	renamed = true
	return nil
}
