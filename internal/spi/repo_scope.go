package spi

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// RepoCredentialPurpose separates workspace preparation from explicit writes.
type RepoCredentialPurpose string

const (
	RepoRead  RepoCredentialPurpose = "read"
	RepoWrite RepoCredentialPurpose = "write"
)

var (
	ErrRepoCredentialScope   = errors.New("repository credential does not authorize this operation")
	ErrRepoCredentialExpired = errors.New("repository credential expired")
	errRepoRemote            = fmt.Errorf("%w: invalid remote", ErrRepoCredentialScope)
	errRepoWriteRef          = fmt.Errorf("%w: invalid target branch", ErrRepoCredentialScope)
)

// RepoCredentialRequest describes a single operation. TargetRef is required
// only for writes and must be a complete branch name.
type RepoCredentialRequest struct {
	RemoteURL string
	Purpose   RepoCredentialPurpose
	TargetRef string
}

// Authorize validates a grant without including the URL, ref or material in
// errors. Callers must check the deadline again before network operations.
func (c RepoCredentials) Authorize(req RepoCredentialRequest, now time.Time) error {
	bound, err := NormalizeRepoRemote(c.RemoteURL)
	if err != nil {
		return err
	}
	wanted, err := NormalizeRepoRemote(req.RemoteURL)
	if err != nil {
		return err
	}
	if wanted != bound || c.IsEmpty() || c.ExpiresAt.IsZero() || now.IsZero() {
		return ErrRepoCredentialScope
	}
	if !now.Before(c.ExpiresAt) {
		return ErrRepoCredentialExpired
	}
	for _, purpose := range c.Purposes {
		if purpose != RepoRead && purpose != RepoWrite {
			return ErrRepoCredentialScope
		}
	}
	if !slices.Contains(c.Purposes, req.Purpose) || slices.Contains(c.Purposes, RepoWrite) != (len(c.WriteRefs) > 0) {
		return ErrRepoCredentialScope
	}
	for _, ref := range c.WriteRefs {
		if err := ValidateRepoWriteRef(ref); err != nil {
			return err
		}
	}
	if req.Purpose == RepoRead && req.TargetRef != "" || req.Purpose == RepoWrite && !slices.Contains(c.WriteRefs, req.TargetRef) {
		return ErrRepoCredentialScope
	}
	if strings.HasPrefix(bound, "https://") || strings.HasPrefix(bound, "http://") {
		if strings.ContainsAny(c.Username, ":\r\n\x00") || strings.ContainsAny(c.Password, "\r\n\x00") ||
			(strings.TrimSpace(c.Password) == "" && (req.Purpose == RepoWrite || strings.TrimSpace(c.CABundlePEM) == "")) {
			return ErrRepoCredentialScope
		}
	} else if strings.TrimSpace(c.SSHPrivateKey) == "" {
		return ErrRepoCredentialScope
	}
	return nil
}

// ValidateRepoWriteRef accepts one literal branch, never a refspec or pattern.
func ValidateRepoWriteRef(ref string) error {
	name, ok := strings.CutPrefix(ref, "refs/heads/")
	if !ok || name == "" || name == "HEAD" || strings.HasPrefix(name, "-") || strings.HasSuffix(name, ".") ||
		strings.ContainsAny(name, "~^:?*[\\") || strings.Contains(name, "..") || strings.Contains(name, "@{") || unsafeRepoText(name) {
		return errRepoWriteRef
	}
	for part := range strings.SplitSeq(name, "/") {
		if part == "" || strings.HasPrefix(part, ".") || strings.HasSuffix(part, ".lock") {
			return errRepoWriteRef
		}
	}
	return nil
}

func unsafeRepoText(raw string) bool {
	return !utf8.ValidString(raw) || strings.ContainsFunc(raw, func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) })
}

// NormalizeRepoRemote returns an unambiguous URL usable by Git. Keep the SSH
// account, transport and literal repository path, including any .git suffix.
// An SCP relative path resolves against the login directory and must not
// silently acquire the semantics of an absolute ssh:// URL.
func NormalizeRepoRemote(raw string) (string, error) {
	if raw == "" || unsafeRepoText(raw) || strings.ContainsAny(raw, "\\?#%") {
		return "", errRepoRemote
	}
	if !strings.Contains(raw, "://") {
		return normalizeSCP(raw)
	}
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" || (u.Scheme != "http" && u.Scheme != "https" && u.Scheme != "ssh") {
		return "", errRepoRemote
	}
	host, err := repoAuthority(u)
	if err != nil {
		return "", err
	}
	path, err := repoPath(u.Path)
	if err != nil {
		return "", err
	}
	return u.Scheme + "://" + host + path, nil
}

func normalizeSCP(raw string) (string, error) {
	// Bracketed IPv6 literals can themselves contain several colons.
	i := strings.IndexByte(raw, ':')
	if open := strings.IndexByte(raw, '['); open >= 0 && open < i {
		if end := strings.IndexByte(raw, ']'); end < open || end+1 >= len(raw) || raw[end+1] != ':' {
			return "", errRepoRemote
		} else {
			i = end + 1
		}
	}
	if i <= 1 || strings.Contains(raw[:i], "/") || strings.HasPrefix(raw[i+1:], ":") {
		return "", errRepoRemote
	}
	u, err := url.Parse("ssh://" + raw[:i])
	if err != nil || u.Port() != "" {
		return "", errRepoRemote
	}
	host, err := repoAuthority(u)
	if err != nil {
		return "", err
	}
	path, err := repoPath(raw[i+1:])
	if err != nil {
		return "", err
	}
	return host + ":" + path, nil
}

func repoPath(raw string) (string, error) {
	path := strings.TrimSuffix(raw, "/")
	if strings.Contains(raw, "//") || strings.HasPrefix(path, "-") {
		return "", errRepoRemote
	}
	for segment := range strings.SplitSeq(strings.TrimPrefix(path, "/"), "/") {
		if segment == "" || segment == "." || segment == ".." {
			return "", errRepoRemote
		}
	}
	return path, nil
}

func repoAuthority(u *url.URL) (string, error) {
	host := strings.ToLower(u.Hostname())
	if host == "" || strings.HasSuffix(u.Host, ":") {
		return "", errRepoRemote
	}
	if strings.HasPrefix(u.Host, "[") {
		ip, err := netip.ParseAddr(host)
		if err != nil || !ip.Is6() {
			return "", errRepoRemote
		}
		host = "[" + ip.String() + "]"
	} else {
		for label := range strings.SplitSeq(host, ".") {
			if !validRepoAtom(label) || strings.HasSuffix(label, "-") {
				return "", errRepoRemote
			}
		}
	}
	if u.Scheme == "http" && host != "localhost" && host != "127.0.0.1" && host != "[::1]" {
		return "", errRepoRemote
	}
	if u.User != nil {
		user := u.User.Username()
		if _, pass := u.User.Password(); pass || u.Scheme != "ssh" || !validRepoAtom(user) {
			return "", errRepoRemote
		}
		host = user + "@" + host
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return "", errRepoRemote
		}
		if !(u.Scheme == "ssh" && n == 22 || u.Scheme == "https" && n == 443 || u.Scheme == "http" && n == 80) {
			host += ":" + strconv.FormatUint(n, 10)
		}
	}
	return host, nil
}

func validRepoAtom(s string) bool {
	if s == "" || strings.HasPrefix(s, "-") {
		return false
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("._-", r)) {
			return false
		}
	}
	return true
}
