package claude

import (
	"context"
	"strings"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

var _ spi.CompactingSession = (*session)(nil)

func (s *session) Compact(ctx context.Context, commandID, instructions string) (*pb.CommandResult, error) {
	content := "/compact"
	if focus := strings.TrimSpace(instructions); focus != "" {
		content += " " + focus
	}
	return s.Deliver(ctx, commandID, nil, &pb.DeliverInputCommand{
		Content: content,
		Mode:    pb.DeliveryMode_DELIVERY_MODE_WHEN_IDLE,
	})
}
