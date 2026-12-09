package spi

import (
	"fmt"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// StartupError preserves the machine-readable reason a runtime could not open.
type StartupError struct {
	Code    pb.FailureCode
	Message string
}

func (e *StartupError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}
