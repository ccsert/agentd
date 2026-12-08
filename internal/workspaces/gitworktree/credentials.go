package gitworktree

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"agentd.dev/agentd/internal/spi"
)

func (p *Provider) WithRepoCredentialResolver(resolver spi.RepoCredentialResolver) *Provider {
	p.credResolver = resolver
	return p
}

func (p *Provider) WithCABundlePath(path string) *Provider {
	p.caBundlePath = path
	return p
}

type repoAuth struct {
	env     []string
	options []string
	secrets []string
}

func (p *Provider) prepareRepoAuth(ctx context.Context, ref, remote string) (repoAuth, func(), error) {
	var auth repoAuth
	cleanup := func() {}
	if remote == "" {
		return auth, cleanup, nil
	}
	var creds spi.RepoCredentials
	ref = strings.TrimSpace(ref)
	if ref != "" {
		if p.credResolver == nil {
			return auth, cleanup, errors.New("repository credential reference requires a configured resolver")
		}
		var err error
		creds, err = p.credResolver.ResolveRepoCredentials(ctx, ref, remote)
		switch {
		case ctx.Err() != nil:
			return auth, cleanup, ctx.Err()
		case errors.Is(err, spi.ErrRepoCredentialNotFound):
			return auth, cleanup, spi.ErrRepoCredentialNotFound
		case err != nil:
			return auth, cleanup, errors.New("could not resolve repository credentials")
		case creds.IsEmpty():
			return auth, cleanup, errors.New("repository credential resolver returned no credentials")
		}
	}
	if ref == "" && p.caBundlePath == "" {
		return auth, cleanup, nil
	}
	parsed, _ := url.Parse(remote)
	httpRemote := parsed != nil && (parsed.Scheme == "http" || parsed.Scheme == "https") && parsed.Hostname() != ""
	sshRemote := isSSHRemote(parsed, remote)
	if ref != "" {
		switch {
		case httpRemote && parsed.User != nil:
			return auth, cleanup, errors.New("repository credentials require an HTTP URL without user information")
		case httpRemote && creds.Password == "" && creds.CABundlePEM == "":
			return auth, cleanup, errors.New("repository credentials contain no HTTP password or CA bundle")
		case sshRemote && creds.SSHPrivateKey == "":
			return auth, cleanup, errors.New("repository credentials contain no SSH private key")
		case !httpRemote && !sshRemote:
			return auth, cleanup, errors.New("repository credentials require an HTTP or SSH remote")
		}
	}
	if ref == "" {
		if httpRemote && parsed.Scheme == "https" {
			err := auth.useCABundle(p.caBundlePath)
			return auth, cleanup, err
		}
		return auth, cleanup, nil
	}

	root, err := p.stagingDir()
	if err != nil {
		return auth, cleanup, err
	}
	dir, err := os.MkdirTemp(root, "agentd-git-cred-")
	if err != nil {
		return auth, cleanup, err
	}
	cleanup = func() { _ = os.RemoveAll(dir) }
	abs, err := filepath.Abs(dir)
	if err == nil {
		err = auth.configure(abs, p.caBundlePath, parsed, httpRemote, creds)
	}
	if err != nil {
		cleanup()
		return repoAuth{}, nil, err
	}
	return auth, cleanup, nil
}

func isSSHRemote(parsed *url.URL, remote string) bool {
	if parsed != nil && parsed.Scheme == "ssh" && parsed.Hostname() != "" {
		return parsed.User == nil || !hasURLPassword(parsed.User)
	}
	// Git also accepts SCP-style user@host:path URLs.
	host, path, ok := strings.Cut(remote, ":")
	return ok && host != "" && path != "" && !strings.HasPrefix(path, ":") &&
		!filepath.IsAbs(remote) && !strings.ContainsAny(host, "/\\ \t\r\n") && !strings.Contains(remote, "://")
}

func hasURLPassword(user *url.Userinfo) bool {
	_, present := user.Password()
	return present
}

func (a *repoAuth) configure(dir, profileCA string, remote *url.URL, httpRemote bool, creds spi.RepoCredentials) error {
	a.secrets = creds.Secrets()
	a.env = []string{"HOME=" + dir, "USERPROFILE=" + dir, "CURL_HOME=" + dir, "XDG_CONFIG_HOME=" + dir,
		"GIT_ASKPASS=" + os.DevNull, "SSH_ASKPASS=" + os.DevNull}
	if !httpRemote {
		command, err := prepareSSH(dir, creds)
		if err != nil {
			return err
		}
		a.env = append(a.env, "GIT_ALLOW_PROTOCOL=ssh", "GIT_SSH_COMMAND="+command, "GIT_SSH_VARIANT=ssh")
		return nil
	}

	// Refuse redirects for authenticated operations, including same-host
	// redirects that change the scheme or port.
	a.options = []string{"-c", "http.followRedirects=false"}
	a.env = append(a.env, "GIT_ALLOW_PROTOCOL="+remote.Scheme, "GIT_SSL_NO_VERIFY=false")
	if creds.Password != "" {
		user := creds.Username
		if user == "" {
			user = "git"
		}
		origin := remote.Scheme + "://" + remote.Host
		token := base64.StdEncoding.EncodeToString([]byte(user + ":" + creds.Password))
		a.env = append(a.env, "GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=http."+origin+".extraHeader",
			"GIT_CONFIG_VALUE_0=Authorization: Basic "+token)
		a.secrets = append(a.secrets, creds.Password, token, strings.TrimRight(token, "="), url.QueryEscape(creds.Password), url.PathEscape(creds.Password))
	}
	caPath := profileCA
	if creds.CABundlePEM != "" {
		var err error
		caPath, err = writeRepoTrustFile(dir, "ca.pem", creds.CABundlePEM)
		if err != nil {
			return err
		}
	}
	slices.SortFunc(a.secrets, func(left, right string) int { return len(right) - len(left) })
	return a.useCABundle(caPath)
}

func (a *repoAuth) useCABundle(path string) error {
	if path == "" {
		return nil
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return fmt.Errorf("resolve repository CA bundle: %w", err)
	}
	a.env = append(a.env, "GIT_SSL_CAINFO="+abs, "GIT_SSL_NO_VERIFY=false")
	a.options = append(a.options, "-c", "http.schannelUseSSLCAInfo=true")
	return nil
}

func prepareSSH(dir string, creds spi.RepoCredentials) (string, error) {
	key, err := writeRepoTrustFile(dir, "ssh-key", creds.SSHPrivateKey)
	if err != nil {
		return "", err
	}
	knownHosts := "none"
	if creds.SSHKnownHosts != "" {
		knownHosts, err = writeRepoTrustFile(dir, "known-hosts", creds.SSHKnownHosts)
		if err != nil {
			return "", err
		}
	}
	key, knownHosts = filepath.ToSlash(key), filepath.ToSlash(knownHosts)
	for _, path := range []string{key, knownHosts} {
		if strings.ContainsFunc(path, func(c rune) bool {
			return !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("/._:-", c))
		}) {
			return "", errors.New("SSH credential staging path contains unsupported characters")
		}
	}
	command := "ssh -F none -i " + key + " -o IdentitiesOnly=yes -o IdentityAgent=none -o BatchMode=yes" +
		" -o UserKnownHostsFile=" + knownHosts + " -o StrictHostKeyChecking=yes"
	if creds.SSHKnownHosts != "" {
		command += " -o GlobalKnownHostsFile=none"
	}
	return command, nil
}

func writeRepoTrustFile(dir, name, contents string) (string, error) {
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		return "", fmt.Errorf("write temporary repository trust material: %w", err)
	}
	return path, nil
}

func (a repoAuth) run(ctx context.Context, dir string, out io.Writer, args ...string) error {
	err := executeGitWithOptions(ctx, dir, a.env, a.options, nil, out, args...)
	if err == nil || len(a.secrets) == 0 {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	replacements := make([]string, 0, 2*len(a.secrets))
	for _, secret := range a.secrets {
		replacements = append(replacements, secret, "[REDACTED]")
	}
	return errors.New(strings.NewReplacer(replacements...).Replace(err.Error()))
}
