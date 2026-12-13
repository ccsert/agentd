package app

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentd.dev/agentd/internal/credentials"
	"agentd.dev/agentd/internal/spi"
)

type storeRepoCredentialResolver struct {
	store *credentials.Store
}

var _ spi.RepoCredentialResolver = storeRepoCredentialResolver{}

func (r storeRepoCredentialResolver) ResolveRepoCredentials(ctx context.Context, ref string, req spi.RepoCredentialRequest) (spi.RepoCredentials, error) {
	name := strings.TrimSpace(strings.TrimPrefix(ref, "vault:"))
	if name == "" || strings.Contains(name, "..") || strings.ContainsAny(name, "/\\:\x00") {
		return spi.RepoCredentials{}, errors.New("invalid repository credential reference")
	}
	keys := []string{ref}
	if !strings.HasPrefix(ref, "vault:") {
		keys = []string{"repo-" + name}
		if validRepoVaultName(name) {
			keys = append(keys, "vault:"+name)
		}
	} else if !validRepoVaultName(name) || ref != "vault:"+name {
		return spi.RepoCredentials{}, errors.New("invalid repository vault reference")
	}
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return spi.RepoCredentials{}, err
		}
		raw, err := r.store.Get(key)
		if errors.Is(err, credentials.ErrNotFound) {
			continue
		}
		if err != nil {
			return spi.RepoCredentials{}, errors.New("read repository credential failed")
		}
		creds, err := spi.ParseRepoCredentials(raw)
		if err != nil {
			return spi.RepoCredentials{}, err
		}
		if err := creds.Authorize(req, time.Now()); err != nil {
			return spi.RepoCredentials{}, err
		}
		return creds, nil
	}
	return spi.RepoCredentials{}, spi.ErrRepoCredentialNotFound
}

// Match the Profile vault's public name rules and exclude internal keys.
func validRepoVaultName(name string) bool {
	if len(name) == 0 || len(name) > 64 || name[0] < 'a' || name[0] > 'z' {
		return false
	}
	for _, c := range name[1:] {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}
