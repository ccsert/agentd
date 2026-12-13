package spi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"time"
	"unicode/utf8"
)

// ErrRepoCredentialNotFound indicates no repository credential exists for the
// requested WorkspaceSpec.repo_credentials_ref.
var ErrRepoCredentialNotFound = errors.New("repository credential not found")

// RepoCredentials carries explicitly scoped VCS credentials and custom
// trust material resolved for an opaque WorkspaceSpec.repo_credentials_ref.
type RepoCredentials struct {
	RemoteURL     string                  `json:"remote_url"`
	Purposes      []RepoCredentialPurpose `json:"purposes"`
	ExpiresAt     time.Time               `json:"expires_at"`
	WriteRefs     []string                `json:"write_refs,omitempty"`
	Username      string                  `json:"username,omitempty"`
	Password      string                  `json:"password,omitempty"`
	SSHPrivateKey string                  `json:"ssh_private_key,omitempty"`
	SSHKnownHosts string                  `json:"ssh_known_hosts,omitempty"`
	CABundlePEM   string                  `json:"ca_bundle_pem,omitempty"`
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
// Legacy raw values remain decodable but have no scope. Resolvers must call
// Authorize before returning any material to the caller.
func ParseRepoCredentials(raw string) (RepoCredentials, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return RepoCredentials{}, ErrRepoCredentialScope
	}
	if strings.HasPrefix(trimmed, "{") {
		var creds RepoCredentials
		decoder := json.NewDecoder(strings.NewReader(trimmed))
		decoder.DisallowUnknownFields()
		// Decoding errors can contain fragments of user-supplied material.
		if !uniqueRepoFields(trimmed) || decoder.Decode(&creds) != nil || decoder.Decode(new(json.RawMessage)) != io.EOF || creds.IsEmpty() {
			return RepoCredentials{}, ErrRepoCredentialScope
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

// The standard JSON decoder accepts duplicate keys and case-insensitive
// aliases. A grant must describe exactly one set of authorization fields.
func uniqueRepoFields(raw string) bool {
	if !utf8.ValidString(raw) {
		return false
	}
	d := json.NewDecoder(strings.NewReader(raw))
	if _, err := d.Token(); err != nil {
		return false
	}
	seen := make(map[string]bool)
	for d.More() {
		token, err := d.Token()
		name, ok := token.(string)
		if err != nil || !ok || name != strings.ToLower(name) || seen[name] {
			return false
		}
		seen[name] = true
		var value json.RawMessage
		if d.Decode(&value) != nil {
			return false
		}
	}
	return true
}

// RepoCredentialResolver resolves opaque WorkspaceSpec.repo_credentials_ref
// identifiers into scoped credentials for VCS workspace providers.
type RepoCredentialResolver interface {
	ResolveRepoCredentials(ctx context.Context, ref string, req RepoCredentialRequest) (RepoCredentials, error)
}

type runRepoCredentialsKey struct{}

// WithRunRepoCredentials attaches ephemeral RunSpec.run_credentials to ctx so
// workspace providers can resolve short-lived credentials referenced by
// WorkspaceSpec.repo_credentials_ref (e.g. "run_cred:<key>").
func WithRunRepoCredentials(ctx context.Context, creds map[string]string) context.Context {
	if len(creds) == 0 {
		return ctx
	}
	copied := make(map[string]string, len(creds))
	for k, v := range creds {
		copied[k] = v
	}
	return context.WithValue(ctx, runRepoCredentialsKey{}, copied)
}

// ResolveRunRepoCredentials resolves a short-lived credential from the run's
// ephemeral run_credentials map when ref uses the "run_cred:<key>" scheme.
func ResolveRunRepoCredentials(ctx context.Context, ref string, req RepoCredentialRequest) (RepoCredentials, bool, error) {
	key, ok := strings.CutPrefix(strings.TrimSpace(ref), "run_cred:")
	if !ok {
		return RepoCredentials{}, false, nil
	}
	if err := ctx.Err(); err != nil {
		return RepoCredentials{}, true, err
	}
	if req.Purpose != RepoRead {
		return RepoCredentials{}, true, ErrRepoCredentialScope
	}
	key = strings.TrimSpace(key)
	if key == "" {
		return RepoCredentials{}, true, ErrRepoCredentialNotFound
	}
	credsMap, _ := ctx.Value(runRepoCredentialsKey{}).(map[string]string)
	raw, exists := credsMap[key]
	if !exists || strings.TrimSpace(raw) == "" {
		return RepoCredentials{}, true, ErrRepoCredentialNotFound
	}
	parsed, err := ParseRepoCredentials(raw)
	if err != nil {
		return RepoCredentials{}, true, err
	}
	if err := parsed.Authorize(req, time.Now()); err != nil {
		return RepoCredentials{}, true, err
	}
	return parsed, true, nil
}
