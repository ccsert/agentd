package local

import (
	"errors"
	"fmt"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"connectrpc.com/connect"
)

var (
	ErrRuntimeRequired    = errors.New("select a runtime before starting a session")
	ErrRuntimeUnavailable = errors.New("runtime is not registered or installed")
	ErrWorkspaceDenied    = errors.New("workspace access denied")
	ErrNotStarted         = errors.New("send the first message before using this operation")
	ErrEnded              = errors.New("session run has ended")
	ErrStreamMismatch     = errors.New("event cursor does not belong to this run and stream")
	ErrAlreadyReading     = errors.New("session already has an event reader")
)

// Failure carries a daemon diagnosis without losing the original Connect error.
// A rejected command can have a receipt even when it has no FailureDetail.
type Failure struct {
	Detail  *pb.FailureDetail
	Receipt *pb.CommandResult
	Cause   error
}

func (f *Failure) Error() string {
	if f.Cause != nil {
		return f.Cause.Error()
	}
	if msg := f.Detail.GetMessage(); msg != "" {
		return msg
	}
	if f.Receipt != nil {
		return fmt.Sprintf("command rejected (%s)", f.Receipt.GetDeliveryStatus())
	}
	return f.Detail.GetCode().String()
}

func (f *Failure) Unwrap() error { return f.Cause }

func (f *Failure) Is(target error) bool {
	switch f.Detail.GetCode() {
	case pb.FailureCode_FAILURE_CODE_WORKSPACE_ACCESS_DENIED:
		return target == ErrWorkspaceDenied
	case pb.FailureCode_FAILURE_CODE_RUNTIME_NOT_INSTALLED:
		return target == ErrRuntimeUnavailable
	}
	return false
}

func diagnose(err error) error {
	var ce *connect.Error
	if errors.As(err, &ce) {
		for _, item := range ce.Details() {
			detail, e := item.Value()
			if d, ok := detail.(*pb.FailureDetail); e == nil && ok {
				return &Failure{Detail: d, Cause: err}
			}
		}
	}
	return err
}

func accepted(result *pb.CommandResult) error {
	if result == nil {
		return errors.New("missing command receipt")
	}
	if !result.GetAccepted() || result.GetFailure() != nil {
		return &Failure{Detail: result.GetFailure(), Receipt: result}
	}
	return nil
}
