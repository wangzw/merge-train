package train

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/merge-train/internal/problem"
)

const (
	l0LinearBase = "0123456789abcdef0123456789abcdef01234567"
	l0LinearHead = "fedcba9876543210fedcba9876543210fedcba98"
)

func l0ValidSubmitRequest() SubmitRequest {
	return SubmitRequest{
		Target:      "main",
		Branch:      "train/main/seg",
		Base:        l0LinearBase,
		Head:        l0LinearHead,
		RequestedBy: "dev",
	}
}

// TestL0SubmitSHAValidation checks commit SHA shape validation for length, case, and hex alphabet.
func TestL0SubmitSHAValidation(t *testing.T) {
	cases := []struct {
		name  string
		value string
		want  bool
	}{
		{name: "lowercase hex", value: l0LinearBase, want: true},
		{name: "all zero boundary", value: "0000000000000000000000000000000000000000", want: true},
		{name: "all f boundary", value: "ffffffffffffffffffffffffffffffffffffffff", want: true},
		{name: "uppercase within forty chars", value: "0123456789abcdef0123456789abcdeF01234567", want: false},
		{name: "all letters lowercase", value: "abcdefabcdefabcdefabcdefabcdefabcdefabcd", want: true},
		{name: "short by one", value: "0123456789abcdef0123456789abcdef0123456", want: false},
		{name: "long by one", value: "0123456789abcdef0123456789abcdef012345678", want: false},
		{name: "uppercase letter", value: "0123456789ABCDEF0123456789abcdef01234567", want: false},
		{name: "non hex letter", value: "g123456789abcdef0123456789abcdef01234567", want: false},
		{name: "space inside", value: "0123456789abcdef 123456789abcdef01234567", want: false},
		{name: "empty", value: "", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := submitIsSHA(tc.value); got != tc.want {
				t.Fatalf("submitIsSHA(%q) = %v, want %v", tc.value, got, tc.want)
			}
			if len(tc.value) != 40 && submitIsSHA(tc.value) {
				t.Fatalf("submitIsSHA(%q) accepted length %d", tc.value, len(tc.value))
			}
		})
	}
}

// TestL0SubmitRequestNormalization checks submit field validation, mode defaulting, and mode parsing.
func TestL0SubmitRequestNormalization(t *testing.T) {
	cases := []struct {
		name       string
		mutate     func(*SubmitRequest)
		wantMode   string
		wantDetail string
	}{
		{name: "explicit normal", mutate: func(r *SubmitRequest) { r.Mode = "normal" }, wantMode: submitModeNormal},
		{name: "empty mode defaults normal", mutate: func(r *SubmitRequest) {}, wantMode: submitModeNormal},
		{name: "urgent", mutate: func(r *SubmitRequest) { r.Mode = "urgent" }, wantMode: submitModeUrgent},
		{name: "boundary zero base", mutate: func(r *SubmitRequest) { r.Base = "0000000000000000000000000000000000000000"; r.Mode = "urgent" }, wantMode: submitModeUrgent},
		{name: "padded requested by", mutate: func(r *SubmitRequest) { r.RequestedBy = " dev " }, wantMode: submitModeNormal},
		{name: "missing target", mutate: func(r *SubmitRequest) { r.Target = "" }, wantDetail: "target is required"},
		{name: "missing target precedes branch", mutate: func(r *SubmitRequest) { r.Target = ""; r.Branch = "" }, wantDetail: "target is required"},
		{name: "missing branch", mutate: func(r *SubmitRequest) { r.Branch = "" }, wantDetail: "branch is required"},
		{name: "missing head", mutate: func(r *SubmitRequest) { r.Head = "" }, wantDetail: "head is required"},
		{name: "invalid head case", mutate: func(r *SubmitRequest) { r.Head = "FEDCBA9876543210fedcba9876543210fedcba98" }, wantDetail: "head must be a 40-character lowercase hex commit SHA"},
		{name: "missing base", mutate: func(r *SubmitRequest) { r.Base = "" }, wantDetail: "base is required"},
		{name: "short base", mutate: func(r *SubmitRequest) { r.Base = "abc" }, wantDetail: "base must be a 40-character lowercase hex commit SHA"},
		{name: "whitespace requested by", mutate: func(r *SubmitRequest) { r.RequestedBy = " \t\n" }, wantDetail: "requested_by is required"},
		{name: "unknown mode", mutate: func(r *SubmitRequest) { r.Mode = "fast" }, wantDetail: "mode must be normal or urgent"},
		{name: "uppercase mode", mutate: func(r *SubmitRequest) { r.Mode = "URGENT" }, wantDetail: "mode must be normal or urgent"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := l0ValidSubmitRequest()
			tc.mutate(&req)
			mode, err := submitNormalizeRequest(&req)
			if tc.wantDetail != "" {
				l0RequireProblem(t, err, 400, errorCodeInvalidRequest, "invalid request", tc.wantDetail)
				if mode != "" {
					t.Fatalf("submitNormalizeRequest() mode = %q on error, want empty", mode)
				}
				return
			}
			if err != nil {
				t.Fatalf("submitNormalizeRequest() error = %v, want nil", err)
			}
			if mode != tc.wantMode || req.Mode != tc.wantMode {
				t.Fatalf("submitNormalizeRequest() mode = %q req.Mode = %q, want %q", mode, req.Mode, tc.wantMode)
			}
		})
	}
}

// TestL0NextBaseAndInsertPoints checks next-base selection and urgent insert points across queue shapes.
func TestL0NextBaseAndInsertPoints(t *testing.T) {
	target := targetRow{TargetHead: "T0", LastLandedHead: "T-1"}
	openOutOfOrder := []segmentRow{{ID: 3, Head: "H3"}, {ID: 1, Head: "H1"}}
	nextBaseCases := []struct {
		name   string
		target targetRow
		open   []segmentRow
		want   string
	}{
		{name: "empty queue uses target head", target: target, open: nil, want: "T0"},
		{name: "single open uses its head", target: target, open: []segmentRow{{ID: 1, Head: "H1"}}, want: "H1"},
		{name: "out of order uses max id head", target: target, open: openOutOfOrder, want: "H3"},
		{name: "target head empty boundary", target: targetRow{}, open: nil, want: ""},
		{name: "only highest id wins", target: target, open: []segmentRow{{ID: 2, Head: "H2"}, {ID: 9, Head: "H9"}, {ID: 4, Head: "H4"}}, want: "H9"},
	}
	for _, tc := range nextBaseCases {
		t.Run("next base "+tc.name, func(t *testing.T) {
			if got := nextBaseFor(tc.target, tc.open); got != tc.want {
				t.Fatalf("nextBaseFor() = %q, want %q", got, tc.want)
			}
		})
	}

	insertCases := []struct {
		name   string
		target targetRow
		open   []segmentRow
		want   []string
	}{
		{name: "empty queue only target head", target: target, open: nil, want: []string{"T0"}},
		{name: "queue preserves slice order", target: target, open: openOutOfOrder, want: []string{"T0", "H3", "H1"}},
		{name: "empty target head boundary", target: targetRow{}, open: []segmentRow{{ID: 1, Head: "H1"}}, want: []string{"", "H1"}},
	}
	for _, tc := range insertCases {
		t.Run("insert points "+tc.name, func(t *testing.T) {
			got := submitInsertPoints(tc.target, tc.open)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("submitInsertPoints() = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestL0QueuePositionAndKind checks queue position lookup, kind mapping, and broken-target detection.
func TestL0QueuePositionAndKind(t *testing.T) {
	positionCases := []struct {
		name string
		open []segmentRow
		id   int64
		want int
	}{
		{name: "empty queue", open: nil, id: 1, want: 0},
		{name: "missing id", open: []segmentRow{{ID: 3}, {ID: 1}}, id: 2, want: 0},
		{name: "first by id", open: []segmentRow{{ID: 3}, {ID: 1}}, id: 1, want: 1},
		{name: "second by id", open: []segmentRow{{ID: 3}, {ID: 1}}, id: 3, want: 2},
		{name: "middle in order", open: []segmentRow{{ID: 1}, {ID: 2}, {ID: 3}}, id: 2, want: 2},
		{name: "missing lower id", open: []segmentRow{{ID: 5}, {ID: 7}}, id: 6, want: 0},
	}
	for _, tc := range positionCases {
		t.Run("position "+tc.name, func(t *testing.T) {
			if got := openPosition(tc.open, tc.id); got != tc.want {
				t.Fatalf("openPosition() = %d, want %d", got, tc.want)
			}
		})
	}

	kindCases := []struct {
		mode string
		want string
	}{
		{mode: submitModeNormal, want: "segment"},
		{mode: submitModeUrgent, want: "urgent"},
		{mode: "", want: "segment"},
		{mode: "URGENT", want: "segment"},
		{mode: "other", want: "segment"},
	}
	for _, tc := range kindCases {
		if got := submitKindForMode(tc.mode); got != tc.want {
			t.Errorf("submitKindForMode(%q) = %q, want %q", tc.mode, got, tc.want)
		}
	}

	brokenCases := []struct {
		name   string
		target targetRow
		want   bool
	}{
		{name: "healthy", target: targetRow{}, want: false},
		{name: "timestamp set", target: targetRow{BrokenAt: l0TimePtr(time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC))}, want: true},
		{name: "head set", target: targetRow{BrokenHead: "abc123"}, want: true},
		{name: "both set", target: targetRow{BrokenAt: l0TimePtr(time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)), BrokenHead: "abc123"}, want: true},
		{name: "whitespace head still broken", target: targetRow{BrokenHead: " "}, want: true},
	}
	for _, tc := range brokenCases {
		t.Run("broken "+tc.name, func(t *testing.T) {
			if got := submitTargetBroken(tc.target); got != tc.want {
				t.Fatalf("submitTargetBroken() = %v, want %v", got, tc.want)
			}
		})
	}
}

func l0ExtensionsSnapshot(ext problem.Extensions) problem.Extensions {
	if ext == nil {
		return nil
	}
	copied := make(problem.Extensions, len(ext))
	for key, value := range ext {
		switch typed := value.(type) {
		case []string:
			copied[key] = append([]string(nil), typed...)
		case []any:
			copied[key] = append([]any(nil), typed...)
		case problem.Extensions:
			copied[key] = l0ExtensionsSnapshot(typed)
		default:
			copied[key] = value
		}
	}
	return copied
}

// TestL0SubmitConflictFields checks normal and urgent conflict extension construction without input mutation.
func TestL0SubmitConflictFields(t *testing.T) {
	target := targetRow{TargetHead: "T0"}
	open := []segmentRow{{ID: 1, Head: "H1"}, {ID: 2, Head: "H2"}}
	cases := []struct {
		name   string
		mode   string
		target targetRow
		open   []segmentRow
		fields problem.Extensions
		want   problem.Extensions
	}{
		{name: "normal no fields", mode: submitModeNormal, target: target, open: open, fields: nil, want: nil},
		{
			name:   "normal keeps only supplied fields",
			mode:   submitModeNormal,
			target: target,
			open:   open,
			fields: problem.Extensions{"actual_head": "H9"},
			want:   problem.Extensions{"actual_head": "H9"},
		},
		{
			name:   "urgent adds next base and insert points",
			mode:   submitModeUrgent,
			target: target,
			open:   open,
			fields: nil,
			want:   problem.Extensions{"next_base": "H2", "insert_points": []string{"T0", "H1", "H2"}},
		},
		{
			name:   "urgent merges supplied fields",
			mode:   submitModeUrgent,
			target: target,
			open:   open,
			fields: problem.Extensions{"actual_head": "H9"},
			want:   problem.Extensions{"next_base": "H2", "insert_points": []string{"T0", "H1", "H2"}, "actual_head": "H9"},
		},
		{
			name:   "urgent empty queue",
			mode:   submitModeUrgent,
			target: target,
			open:   nil,
			fields: problem.Extensions{"branch_in_flight": 4},
			want:   problem.Extensions{"next_base": "T0", "insert_points": []string{"T0"}, "branch_in_flight": 4},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := l0ExtensionsSnapshot(tc.fields)
			got := submitConflictFields(tc.mode, tc.target, tc.open, tc.fields)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("submitConflictFields() = %#v, want %#v", got, tc.want)
			}
			if !reflect.DeepEqual(tc.fields, before) {
				t.Fatalf("submitConflictFields() mutated caller fields map: got %#v, want unchanged %#v", tc.fields, before)
			}
		})
	}
}

// TestL0CancelPreviousOpenHead checks next-base fallback selection when voiding an open segment.
func TestL0CancelPreviousOpenHead(t *testing.T) {
	target := targetRow{TargetHead: "T0", LastLandedHead: "L1"}
	cases := []struct {
		name   string
		target targetRow
		open   []segmentRow
		id     int64
		want   string
		wantOK bool
	}{
		{name: "missing in empty queue", target: target, open: nil, id: 1, wantOK: false},
		{name: "missing among open", target: target, open: []segmentRow{{ID: 1, Head: "H1"}}, id: 2, wantOK: false},
		{name: "first open uses last landed", target: target, open: []segmentRow{{ID: 1, Head: "H1"}, {ID: 2, Head: "H2"}}, id: 1, want: "L1", wantOK: true},
		{name: "first open falls back to target head", target: targetRow{TargetHead: "T0"}, open: []segmentRow{{ID: 1, Head: "H1"}}, id: 1, want: "T0", wantOK: true},
		{name: "first open with no base", target: targetRow{}, open: []segmentRow{{ID: 1, Head: "H1"}}, id: 1, want: "", wantOK: true},
		{name: "middle open uses previous lower id", target: target, open: []segmentRow{{ID: 1, Head: "H1"}, {ID: 2, Head: "H2"}, {ID: 3, Head: "H3"}}, id: 2, want: "H1", wantOK: true},
		{name: "previous selection ignores queue order", target: target, open: []segmentRow{{ID: 5, Head: "H5"}, {ID: 2, Head: "H2"}, {ID: 6, Head: "H6"}, {ID: 4, Head: "H4"}}, id: 6, want: "H5", wantOK: true},
		{name: "higher ids are not previous", target: target, open: []segmentRow{{ID: 2, Head: "H2"}, {ID: 5, Head: "H5"}}, id: 2, want: "L1", wantOK: true},
		{name: "middle skips higher id", target: target, open: []segmentRow{{ID: 5, Head: "H5"}, {ID: 2, Head: "H2"}, {ID: 4, Head: "H4"}}, id: 4, want: "H2", wantOK: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := cancelPreviousOpenHead(tc.target, tc.open, tc.id)
			if got != tc.want || ok != tc.wantOK {
				t.Fatalf("cancelPreviousOpenHead() = (%q, %v), want (%q, %v)", got, ok, tc.want, tc.wantOK)
			}
		})
	}
}

// TestL0LinearRejectionSentinels checks the distinct non-descendant and merge-commit rejection sentinels.
func TestL0LinearRejectionSentinels(t *testing.T) {
	cases := []struct {
		name           string
		err            error
		wantMessage    string
		wantMerge      bool
		wantDescendant bool
	}{
		{name: "non descendant", err: errNotDescendant, wantMessage: "train: head is not a linear descendant of base", wantDescendant: true},
		{name: "merge commit", err: errMergeCommit, wantMessage: "train: history between base and head contains a merge commit", wantMerge: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.err == nil {
				t.Fatal("sentinel error is nil")
			}
			if tc.err.Error() != tc.wantMessage {
				t.Fatalf("error message = %q, want %q", tc.err.Error(), tc.wantMessage)
			}
			if errors.Is(tc.err, errMergeCommit) != tc.wantMerge {
				t.Fatalf("errors.Is(%v, errMergeCommit) = %v, want %v", tc.err, errors.Is(tc.err, errMergeCommit), tc.wantMerge)
			}
			if errors.Is(tc.err, errNotDescendant) != tc.wantDescendant {
				t.Fatalf("errors.Is(%v, errNotDescendant) = %v, want %v", tc.err, errors.Is(tc.err, errNotDescendant), tc.wantDescendant)
			}
			wrapped := fmt.Errorf("linear validation: %w", tc.err)
			if !errors.Is(wrapped, tc.err) {
				t.Fatalf("wrapped %v does not match sentinel", wrapped)
			}
		})
	}
	if errors.Is(errMergeCommit, errNotDescendant) || errors.Is(errNotDescendant, errMergeCommit) {
		t.Fatal("merge-commit and non-descendant sentinels are not distinct")
	}
}

type l0LinearSeed struct {
	branch string
	head   string
	base   string
}

// TestL0LinearDecisionPaths drives submit base planning and linear/merge-commit validation for normal and urgent modes.
func TestL0LinearDecisionPaths(t *testing.T) {
	fixture := newSubmitGitFixture(t)
	seg1 := fixture.CommitBranch(fixture.base, "train/main/seg1", "seg1")
	seg2 := fixture.CommitBranch(seg1, "train/main/seg2", "seg2")
	seg3 := fixture.CommitBranch(seg2, "train/main/seg3", "seg3")
	other := fixture.CommitBranch(fixture.base, "train/main/other", "other")
	mergeHead := fixture.MergeBranch(fixture.base, "train/main/merge", "merge")
	project := fixture.CloneProject()

	type linearCase struct {
		name         string
		targetHead   string
		seeds        []l0LinearSeed
		mode         string
		branch       string
		base         string
		head         string
		wantAccepted bool
		wantPosition int
		wantVoided   []int64
		wantNextBase string
		wantTitle    string
		wantDetail   string
		wantExt      problem.Extensions
	}
	seed1 := l0LinearSeed{branch: "train/main/seg1", head: seg1, base: fixture.base}
	seed2 := l0LinearSeed{branch: "train/main/seg2", head: seg2, base: seg1}
	cases := []linearCase{
		{
			name:         "normal accepts base equal to target head",
			targetHead:   fixture.base,
			mode:         submitModeNormal,
			branch:       "train/main/seg1",
			base:         fixture.base,
			head:         seg1,
			wantAccepted: true,
			wantPosition: 1,
			wantVoided:   []int64{},
			wantNextBase: seg1,
		},
		{
			name:         "normal accepts linear descendant at next base",
			targetHead:   fixture.base,
			seeds:        []l0LinearSeed{seed1},
			mode:         submitModeNormal,
			branch:       "train/main/seg2",
			base:         seg1,
			head:         seg2,
			wantAccepted: true,
			wantPosition: 2,
			wantVoided:   []int64{},
			wantNextBase: seg2,
		},
		{
			name:         "normal rejects stale base with next base",
			targetHead:   fixture.base,
			seeds:        []l0LinearSeed{seed1},
			mode:         submitModeNormal,
			branch:       "train/main/seg2",
			base:         fixture.base,
			head:         seg2,
			wantNextBase: seg1,
			wantTitle:    "base is stale",
			wantDetail:   "base must equal next_base",
			wantExt:      problem.Extensions{"next_base": seg1, "current_target_head": fixture.base},
		},
		{
			name:         "normal rejects non descendant",
			targetHead:   fixture.base,
			seeds:        []l0LinearSeed{seed1},
			mode:         submitModeNormal,
			branch:       "train/main/other",
			base:         seg1,
			head:         other,
			wantNextBase: seg1,
			wantTitle:    "head is not a linear descendant of base",
			wantDetail:   "base must be an ancestor of head",
		},
		{
			name:         "normal rejects merge commit",
			targetHead:   fixture.base,
			mode:         submitModeNormal,
			branch:       "train/main/merge",
			base:         fixture.base,
			head:         mergeHead,
			wantNextBase: fixture.base,
			wantTitle:    "history contains a merge commit",
			wantDetail:   "base..head must not contain merge commits",
		},
		{
			name:         "urgent accepts target head insert point with open queue",
			targetHead:   fixture.base,
			seeds:        []l0LinearSeed{seed1},
			mode:         submitModeUrgent,
			branch:       "train/main/seg2",
			base:         fixture.base,
			head:         seg2,
			wantAccepted: true,
			wantPosition: 1,
			wantVoided:   []int64{1},
			wantNextBase: seg2,
		},
		{
			name:         "urgent accepts open segment head insert point",
			targetHead:   fixture.base,
			seeds:        []l0LinearSeed{seed1, seed2},
			mode:         submitModeUrgent,
			branch:       "train/main/seg3",
			base:         seg1,
			head:         seg3,
			wantAccepted: true,
			wantPosition: 2,
			wantVoided:   []int64{2},
			wantNextBase: seg3,
		},
		{
			name:         "urgent rejects non insert point with insert points",
			targetHead:   fixture.base,
			seeds:        []l0LinearSeed{seed1},
			mode:         submitModeUrgent,
			branch:       "train/main/seg2",
			base:         strings.Repeat("8", 40),
			head:         seg2,
			wantNextBase: seg1,
			wantTitle:    "base is not an insert point",
			wantDetail:   "urgent base must be the target head or the head of an open segment",
			wantExt:      problem.Extensions{"next_base": seg1, "insert_points": []string{fixture.base, seg1}},
		},
		{
			name:         "urgent rejects non descendant with insert points",
			targetHead:   fixture.base,
			seeds:        []l0LinearSeed{seed1},
			mode:         submitModeUrgent,
			branch:       "train/main/other",
			base:         seg1,
			head:         other,
			wantNextBase: seg1,
			wantTitle:    "head is not a linear descendant of base",
			wantDetail:   "base must be an ancestor of head",
			wantExt:      problem.Extensions{"next_base": seg1, "insert_points": []string{fixture.base, seg1}},
		},
		{
			name:         "urgent rejects merge commit with insert points",
			targetHead:   fixture.base,
			mode:         submitModeUrgent,
			branch:       "train/main/merge",
			base:         fixture.base,
			head:         mergeHead,
			wantNextBase: fixture.base,
			wantTitle:    "history contains a merge commit",
			wantDetail:   "base..head must not contain merge commits",
			wantExt:      problem.Extensions{"next_base": fixture.base, "insert_points": []string{fixture.base}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gh := newFakeGitHub()
			svc, db, _ := newSubmitTestEnv(t, supportTestConfig(), gh, project)
			submitRegisterTarget(t, svc, gh, "main", tc.targetHead)
			for _, seed := range tc.seeds {
				gh.setBranch(seed.branch, seed.head)
				if _, err := svc.Submit(context.Background(), SubmitRequest{
					Target:      "main",
					Branch:      seed.branch,
					Head:        seed.head,
					Base:        seed.base,
					RequestedBy: "dev",
				}); err != nil {
					t.Fatalf("seeding %s: %v", seed.branch, err)
				}
			}
			gh.setBranch(tc.branch, tc.head)
			req := SubmitRequest{
				Target:      "main",
				Branch:      tc.branch,
				Head:        tc.head,
				Base:        tc.base,
				RequestedBy: "dev",
				Mode:        tc.mode,
			}
			if tc.mode == submitModeUrgent {
				req.Reason = "hotfix"
			}
			resp, err := svc.Submit(context.Background(), req)
			if tc.wantAccepted {
				if err != nil {
					t.Fatalf("Submit() error = %v, want accepted", err)
				}
				if resp.State != "accepted" || resp.Position != tc.wantPosition || !reflect.DeepEqual(resp.VoidedSegments, tc.wantVoided) {
					t.Fatalf("Submit() response = %+v, want state accepted position %d voided %v", resp, tc.wantPosition, tc.wantVoided)
				}
			} else {
				var perr *problem.Error
				if !errors.As(err, &perr) || perr == nil {
					t.Fatalf("Submit() error = %v, want conflict problem", err)
				}
				l0RequireProblem(t, perr, 409, "conflict", tc.wantTitle, tc.wantDetail)
				if !reflect.DeepEqual(perr.Ext, tc.wantExt) {
					t.Fatalf("Submit() extensions = %#v, want %#v", perr.Ext, tc.wantExt)
				}
				if got := submitTestCount(t, db, "segments"); got != int64(len(tc.seeds)) {
					t.Fatalf("segments after rejection = %d, want %d", got, len(tc.seeds))
				}
				if got := len(submitStoredEvents(t, db, "acme/app", "main")); got != len(tc.seeds) {
					t.Fatalf("events after rejection = %d, want %d", got, len(tc.seeds))
				}
			}
			target, found, err := svc.store.targetByKey(db, svc.repoKey(), "main")
			if err != nil || !found {
				t.Fatalf("loading target: found=%v err=%v", found, err)
			}
			if target.TargetHead != tc.targetHead || target.NextBase != tc.wantNextBase {
				t.Fatalf("target head/next_base = %q/%q, want %q/%q", target.TargetHead, target.NextBase, tc.targetHead, tc.wantNextBase)
			}
		})
	}
}
