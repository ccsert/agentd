package core

import (
	"context"
	"strings"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

// The kernel owns a cloned RunSpec. Give workspace preparation only the
// referenced entry and consume it before a runtime or plugin can see it.
func prepareRepoContext(ctx context.Context, spec *pb.RunSpec, r *Redactor) context.Context {
	ref := strings.TrimSpace(spec.GetWorkspace().GetRepoCredentialsRef())
	key, ok := strings.CutPrefix(ref, "run_cred:")
	if !ok {
		return ctx
	}
	key = strings.TrimSpace(key)
	payload := spec.GetRunCredentials()[key]
	delete(spec.RunCredentials, key)
	if creds, err := spi.ParseRepoCredentials(payload); err == nil {
		for _, secret := range creds.Secrets() {
			r.registerKnownSecret(secret)
		}
	}
	return spi.WithRunRepoCredentials(ctx, map[string]string{key: payload})
}
