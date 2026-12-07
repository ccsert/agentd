package codex

import (
	"context"
	"errors"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

var _ spi.CompactingSession = (*session)(nil)

func (s *session) Compact(ctx context.Context, commandID, instructions string) (*pb.CommandResult, error) {
	params := struct {
		ThreadID     string `json:"threadId"`
		Instructions string `json:"instructions,omitempty"`
	}{ThreadID: s.NativeSessionHandle(), Instructions: instructions}
	in := delivery{commandID: commandID}
	if err := s.call(ctx, "thread/compact/start", params, nil); err != nil {
		var rpcErr *rpcError
		if errors.As(err, &rpcErr) {
			if rpcErr.Code == -32601 {
				return s.ack(in, "", pb.DeliveryStatus_DELIVERY_STATUS_REJECTED_UNSUPPORTED,
					errors.New("Codex app-server does not support thread/compact/start")), nil
			}
			// RPC error messages can include details from the request.
			return nil, errors.New("Codex app-server rejected thread/compact/start")
		}
		return nil, err
	}
	return s.ack(in, "", pb.DeliveryStatus_DELIVERY_STATUS_STARTED, nil), nil
}
