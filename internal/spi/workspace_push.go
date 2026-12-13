package spi

import (
	"context"
	"errors"
	"strings"
)

// WorkspacePush is assembled by the kernel from the durable workspace inventory
// and the operator's requested branch and exact commit. It carries no secrets.
type WorkspacePush struct {
	Workdir           string
	SessionID         string
	RepositoryBinding string
	HeadSHA           string
	TargetRef         string
	CredentialsRef    string
}

// WorkspacePusher publishes an existing commit and returns the SHA observed on
// the remote branch. A transport acknowledgement alone is insufficient.
type WorkspacePusher interface {
	PushWorkspace(context.Context, WorkspacePush) (string, error)
}

var (
	ErrRepoPushSource      = errors.New("managed workspace no longer matches the original repository or commit")
	ErrRepoPushUnconfirmed = errors.New("could not confirm the remote branch at the expected commit; check the remote before retrying")
)

func ValidCommitSHA(value string) bool {
	return (len(value) == 40 || len(value) == 64) && strings.Trim(value, "0") != "" &&
		strings.Trim(value, "0123456789abcdef") == ""
}
