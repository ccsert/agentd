package spi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// ErrRepoCredentialNotFound indicates no repository credential exists for the
// requested WorkspaceSpec.repo_credentials_ref.
var ErrRepoCredentialNotFound = errors.New("repository credential not found")

// RepoCredentials carries short-lived, prepare-only VCS credentials and custom
// trust material resolved for an opaque WorkspaceSpec.repo_credentials_ref.
type RepoCredentials struct {
	Username      string `json:"username,omitempty"`
	Password      string `json:"password,omitempty"`
	SSHPrivateKey string `json:"ssh_private_key,omitempty"`
	SSHKnownHosts string `json:"ssh_known_hosts,omitempty"`
	CABundlePEM   string `json:"ca_bundle_pem,omitempty"`
}

// IsEmpty reports whether no credential or custom CA material is set.
func (c RepoCredentials) IsEmpty() bool {
	return strings.TrimSpace(c.Username) == "" &&
		strings.TrimSpace(c.Password) == "" &&
		strings.TrimSpace(c.SSHPrivateKey) == "" &&
		strings.TrimSpace(c.SSHKnownHosts) == "" &&
		strings.TrimSpace(c.CABundlePEM) == ""
}

// Secrets returns every sensitive material value suitable for redaction registration.
func (c RepoCredentials) Secrets() []string {
	var out []string
	if v := strings.TrimSpace(c.Password); v != "" {
		out = append(out, v)
	}
	if v := strings.TrimSpace(c.SSHPrivateKey); v != "" {
		out = append(out, v)
	}
	return out
}

// ParseRepoCredentials decodes a stored credential payload into RepoCredentials.
// It accepts structured JSON, an SSH private key PEM block, or a raw HTTP token.
func ParseRepoCredentials(raw string) (RepoCredentials, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return RepoCredentials{}, errors.New("empty repository credential payload")
	}
	if strings.HasPrefix(trimmed, "{") {
		var creds RepoCredentials
		if err := json.Unmarshal([]byte(trimmed), &creds); err != nil {
			return RepoCredentials{}, fmt.Errorf("decode repository credential JSON: %w", err)
		}
		if creds.IsEmpty() {
			return RepoCredentials{}, errors.New("repository credential JSON contains no credentials")
		}
		return creds, nil
	}
	if strings.Contains(trimmed, "-----BEGIN ") && strings.Contains(trimmed, "PRIVATE KEY-----") {
		return RepoCredentials{SSHPrivateKey: raw}, nil
	}
	if strings.Contains(trimmed, "-----BEGIN CERTIFICATE-----") {
		return RepoCredentials{CABundlePEM: raw}, nil
	}
	return RepoCredentials{Username: "git", Password: trimmed}, nil
}

// RepoCredentialResolver resolves opaque WorkspaceSpec.repo_credentials_ref
// identifiers into prepare-only credentials for VCS workspace providers.
type RepoCredentialResolver interface {
	ResolveRepoCredentials(ctx context.Context, ref string, repoURL string) (RepoCredentials, error)
}
