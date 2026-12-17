package train

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
)

type captureLogRecord struct {
	level slog.Level
	msg   string
	attrs map[string]string
}

type captureLogHandler struct {
	mu      sync.Mutex
	records []captureLogRecord
}

func (h *captureLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *captureLogHandler) Handle(_ context.Context, record slog.Record) error {
	entry := captureLogRecord{
		level: record.Level,
		msg:   record.Message,
		attrs: make(map[string]string),
	}
	record.Attrs(func(attr slog.Attr) bool {
		entry.attrs[attr.Key] = fmt.Sprint(attr.Value.Any())
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, entry)
	h.mu.Unlock()
	return nil
}

func (h *captureLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return h
}

func (h *captureLogHandler) WithGroup(string) slog.Handler {
	return h
}

func (h *captureLogHandler) snapshot() []captureLogRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]captureLogRecord(nil), h.records...)
}

func TestContextProblemCancelLogging(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		wantLevel  slog.Level
		wantMsg    string
		wantDetail string
	}{
		{
			name:       "canceled",
			err:        context.Canceled,
			wantLevel:  slog.LevelInfo,
			wantMsg:    "train request canceled by caller",
			wantDetail: "context canceled",
		},
		{
			name:       "wrapped canceled",
			err:        fmt.Errorf("waiting for target: %w", context.Canceled),
			wantLevel:  slog.LevelInfo,
			wantMsg:    "train request canceled by caller",
			wantDetail: "context canceled",
		},
		{
			name:       "deadline exceeded",
			err:        context.DeadlineExceeded,
			wantLevel:  slog.LevelError,
			wantMsg:    "train request context ended",
			wantDetail: "context deadline exceeded",
		},
		{
			name:       "canceled and deadline exceeded",
			err:        errors.Join(context.Canceled, context.DeadlineExceeded),
			wantLevel:  slog.LevelError,
			wantMsg:    "train request context ended",
			wantDetail: "context canceled",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			capture := &captureLogHandler{}
			svc := &Service{logger: slog.New(capture)}
			got := contextProblem(svc, tc.err)
			if want := baseServerProblem(); !reflect.DeepEqual(got, want) {
				t.Errorf("contextProblem returned %#v, want %#v", got, want)
			}
			records := capture.snapshot()
			if len(records) != 1 {
				t.Fatalf("logged %d records, want 1: %#v", len(records), records)
			}
			record := records[0]
			if record.level != tc.wantLevel {
				t.Errorf("log level = %s, want %s (record %#v)", record.level, tc.wantLevel, record)
			}
			if record.msg != tc.wantMsg {
				t.Errorf("log message = %q, want %q", record.msg, tc.wantMsg)
			}
			if got := record.attrs["error"]; !strings.Contains(got, tc.wantDetail) {
				t.Errorf("error attribute = %q, want it to contain %q", got, tc.wantDetail)
			}
		})
	}
}

func TestGitHubContextProblemCancelLogging(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		wantLevel  slog.Level
		wantMsg    string
		wantDetail string
	}{
		{
			name:       "canceled",
			err:        context.Canceled,
			wantLevel:  slog.LevelInfo,
			wantMsg:    "train request canceled by caller",
			wantDetail: "GitHub request was canceled",
		},
		{
			name:       "wrapped canceled",
			err:        fmt.Errorf("reading branch head: %w", context.Canceled),
			wantLevel:  slog.LevelInfo,
			wantMsg:    "train request canceled by caller",
			wantDetail: "GitHub request was canceled",
		},
		{
			name:       "deadline exceeded",
			err:        context.DeadlineExceeded,
			wantLevel:  slog.LevelError,
			wantMsg:    "train GitHub request failed",
			wantDetail: "GitHub request timed out",
		},
		{
			name:       "canceled and deadline exceeded",
			err:        errors.Join(context.Canceled, context.DeadlineExceeded),
			wantLevel:  slog.LevelError,
			wantMsg:    "train GitHub request failed",
			wantDetail: "GitHub request timed out",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			capture := &captureLogHandler{}
			svc := &Service{logger: slog.New(capture)}
			got := githubContextProblem(svc, tc.err)
			want := newProblemError(http.StatusBadGateway, errorCodeGitHubError, "GitHub request failed", tc.wantDetail, nil, nil)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("githubContextProblem returned %#v, want %#v", got, want)
			}
			records := capture.snapshot()
			if len(records) != 1 {
				t.Fatalf("logged %d records, want 1: %#v", len(records), records)
			}
			record := records[0]
			if record.level != tc.wantLevel {
				t.Errorf("log level = %s, want %s (record %#v)", record.level, tc.wantLevel, record)
			}
			if record.msg != tc.wantMsg {
				t.Errorf("log message = %q, want %q", record.msg, tc.wantMsg)
			}
			if got := record.attrs["error"]; got == "" {
				t.Errorf("error attribute is empty; record = %#v", record)
			}
		})
	}
}
