package inputqueue

import (
	"errors"
	"fmt"
	"net/url"
	"strings"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"google.golang.org/protobuf/proto"
)

// Ops adapts a driver's queued entry type for ordered snapshotting and single
// in-place updates while the caller holds the real dequeue lock or serial loop.
type Ops[T any] struct {
	Snapshot func(T) spi.QueuedInput
	Edit     func(*T, string) error
}

// With snapshots *queue in order, invokes fn, and applies at most one validated
// mutation before returning. An empty change kind is a side-effect-free read.
func With[T any](queue *[]T, ops Ops[T], fn func([]spi.QueuedInput) (spi.QueueChange, error)) error {
	if queue == nil {
		return errors.New("input queue is unavailable")
	}
	if ops.Snapshot == nil {
		return errors.New("input queue snapshot adapter is required")
	}
	if fn == nil {
		return errors.New("input queue callback is required")
	}
	q := *queue
	snapshot := make([]spi.QueuedInput, len(q))
	for i := range q {
		item := ops.Snapshot(q[i])
		item.Sender = proto.CloneOf(item.Sender)
		snapshot[i] = item
	}
	change, err := fn(snapshot)
	if err != nil {
		return err
	}
	if change.Kind == "" {
		return nil
	}
	if change.Index < 0 || change.Index >= len(q) {
		return fmt.Errorf("input queue index %d out of range [0, %d)", change.Index, len(q))
	}
	switch change.Kind {
	case "edit":
		// Re-check editability from the real entry so callback mutations to the
		// snapshot slice cannot bypass attachment protection.
		if !ops.Snapshot(q[change.Index]).Editable {
			return fmt.Errorf("queued input at index %d is not plain-text editable", change.Index)
		}
		if strings.TrimSpace(change.Text) == "" {
			return errors.New("queued input edit requires non-empty text")
		}
		if ops.Edit == nil {
			return errors.New("input queue edit is not supported")
		}
		updated := q[change.Index]
		if err := ops.Edit(&updated, change.Text); err != nil {
			return err
		}
		q[change.Index] = updated
		return nil
	case "withdraw":
		copy(q[change.Index:], q[change.Index+1:])
		var zero T
		q[len(q)-1] = zero
		*queue = q[:len(q)-1]
		return nil
	case "up":
		if change.Index == 0 {
			return errors.New("queued input at index 0 cannot move up")
		}
		q[change.Index-1], q[change.Index] = q[change.Index], q[change.Index-1]
		return nil
	case "down":
		if change.Index >= len(q)-1 {
			return fmt.Errorf("queued input at index %d cannot move down", change.Index)
		}
		q[change.Index], q[change.Index+1] = q[change.Index+1], q[change.Index]
		return nil
	default:
		return fmt.Errorf("unsupported input queue action %q", change.Kind)
	}
}

// Editable reports whether an input contains only plain text and no attachments.
func Editable(parts []*pb.InputPart) bool {
	for _, part := range parts {
		if part.GetKind() != "text" {
			return false
		}
	}
	return true
}

// SnapshotText summarizes a queued input for queue inspection without exposing
// raw attachment payloads such as base64 data, image URIs/paths, or data URIs.
func SnapshotText(content string, parts []*pb.InputPart) string {
	summary := make([]string, 0, len(parts)+1)
	if content != "" {
		summary = append(summary, content)
	}
	for _, part := range parts {
		switch part.GetKind() {
		case "text":
			summary = append(summary, part.GetText())
		case "image":
			summary = append(summary, strings.TrimSpace("[image] "+part.GetLabel()))
		case "file_ref":
			summary = append(summary, fileRefSummary(part))
		default:
			summary = append(summary, "[attachment]")
		}
	}
	return strings.Join(summary, "\n")
}

func fileRefSummary(part *pb.InputPart) string {
	loc := part.GetPath()
	if loc == "" {
		loc = safeURI(part.GetUri())
	}
	start, end := part.GetStartLine(), part.GetEndLine()
	if loc != "" {
		switch {
		case start > 0 && end > 0:
			loc += fmt.Sprintf(":%d-%d", start, end)
		case start > 0:
			loc += fmt.Sprintf(":%d", start)
		case end > 0:
			loc += fmt.Sprintf(":-%d", end)
		}
	}
	return strings.TrimSpace("[file_ref] " + strings.TrimSpace(loc+" "+part.GetLabel()))
}

func safeURI(raw string) string {
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" || strings.EqualFold(u.Scheme, "data") {
		return ""
	}
	u.User, u.RawQuery, u.ForceQuery, u.Fragment, u.RawFragment = nil, "", false, "", ""
	display, err := url.PathUnescape(u.String())
	if err != nil {
		return u.String()
	}
	return display
}
