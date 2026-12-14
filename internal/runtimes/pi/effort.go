package pi

import (
	"context"
	"errors"
	"slices"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

var _ spi.EffortSession = (*session)(nil)

// Older clients may omit fields. Do not interpret an absent queue count or
// streaming flag as an idle confirmation.
type effortState struct {
	ID         string `json:"sessionId"`
	Level      string `json:"thinkingLevel"`
	Streaming  *bool  `json:"isStreaming"`
	Compacting *bool  `json:"isCompacting"`
	Pending    *int   `json:"pendingMessageCount"`
}

func knownEffort(level string) bool {
	switch level {
	case "off", "minimal", "low", "medium", "high", "xhigh", "max":
		return true
	}
	return false
}

func (s *session) effortBusy() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.busy || s.inAgentCycle || len(s.pending) != 0
}

// Serialize the whole read/set/read transaction with prompt, delivery and
// compaction. Pi may acknowledge a requested level while clamping its value.
func (s *session) SetReasoningEffort(ctx context.Context, level string) (*pb.CommandResult, error) {
	result := &pb.CommandResult{RunId: s.runID}
	reject := func(reason string) (*pb.CommandResult, error) {
		result.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED
		result.Failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: reason}
		return result, nil
	}
	rpcError := func(err error) (*pb.CommandResult, error) {
		var rejected *rejectedCall
		if errors.As(err, &rejected) {
			result.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_FAILED
			result.Failure = rejected.failure
			return result, nil
		}
		return result, err
	}
	if !knownEffort(level) {
		return reject("unsupported Pi thinking level")
	}
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	if err := s.begin(ctx); err != nil {
		return result, err
	}
	defer s.end()
	if s.effortBusy() {
		result.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY
		return result, nil
	}
	var available struct {
		Levels []string `json:"levels"`
	}
	if err := s.call(ctx, request{Type: "get_available_thinking_levels"}, nil, &available); err != nil {
		return rpcError(err)
	}
	if !slices.Contains(available.Levels, level) {
		return reject("Pi model does not offer the requested thinking level")
	}
	var before effortState
	if err := s.call(ctx, request{Type: "get_state"}, nil, &before); err != nil {
		return rpcError(err)
	}
	s.mu.Lock()
	sessionID := s.nativeID
	s.mu.Unlock()
	if before.ID == "" || before.ID != sessionID || before.Streaming == nil || before.Compacting == nil || before.Pending == nil || *before.Pending < 0 {
		return reject("Pi did not confirm the active session and queue state")
	}
	if *before.Streaming || *before.Compacting || *before.Pending != 0 || s.effortBusy() {
		result.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_BUSY
		return result, nil
	}
	if err := s.call(ctx, request{Type: "set_thinking_level", Level: level}, nil, nil); err != nil {
		return rpcError(err)
	}
	var after effortState
	if err := s.call(ctx, request{Type: "get_state"}, nil, &after); err != nil {
		return rpcError(err)
	}
	if after.ID == sessionID && knownEffort(after.Level) {
		result.EffectiveReasoningEffort = after.Level
	}
	if result.EffectiveReasoningEffort != level {
		result.DeliveryStatus = pb.DeliveryStatus_DELIVERY_STATUS_FAILED
		result.Failure = &pb.FailureDetail{Code: pb.FailureCode_FAILURE_CODE_UNSUPPORTED_OPTION, Message: "Pi did not confirm the requested thinking level"}
		return result, nil
	}
	result.Accepted = true
	return result, nil
}
