package gitworktree

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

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
	request spi.RepoCredentialRequest
	expires time.Time
	home    string
	env     []string
	options []string
	secrets []string
}

func (p *Provider) prepareRepoAuth(ctx context.Context, ref, remote string) (repoAuth, func(), error) {
	return p.prepareRepoAccess(ctx, ref, spi.RepoCredentialRequest{RemoteURL: remote, Purpose: spi.RepoRead})
}

func (p *Provider) prepareRepoAccess(ctx context.Context, ref string, req spi.RepoCredentialRequest) (repoAuth, func(), error) {
	noop := func() {}
	if err := ctx.Err(); err != nil {
		return repoAuth{}, noop, err
	}
	ref = strings.TrimSpace(ref)
	if req.Purpose != spi.RepoRead && req.Purpose != spi.RepoWrite ||
		req.Purpose == spi.RepoRead && req.TargetRef != "" ||
		req.Purpose == spi.RepoWrite && (ref == "" || spi.ValidateRepoWriteRef(req.TargetRef) != nil) {
		return repoAuth{}, noop, spi.ErrRepoCredentialScope
	}
	if req.RemoteURL == "" {
		if ref != "" {
			return repoAuth{}, noop, spi.ErrRepoCredentialScope
		}
		return repoAuth{}, noop, nil // local_path or shadow worktree
	}
	if ref == "" && (filepath.IsAbs(req.RemoteURL) || strings.HasPrefix(req.RemoteURL, "file://")) {
		// Local transports must not become network transports via Git config.
		path := req.RemoteURL
		if strings.HasPrefix(req.RemoteURL, "file://") {
			u, err := url.Parse(req.RemoteURL)
			if err != nil || (u.Host != "" && u.Host != "localhost") || u.User != nil || !strings.HasPrefix(u.Path, "/") || u.RawQuery != "" || u.Fragment != "" {
				return repoAuth{}, noop, spi.ErrRepoCredentialScope
			}

			path = filepath.FromSlash(u.Path)
			if filepath.Separator == '\\' && len(path) > 2 && path[2] == ':' {
				path = path[1:]
			}
		}
		if spi.HasWorkspaceSourcePolicy(ctx) {
			source, err := canonicalDir(path)
			if err != nil {
				return repoAuth{}, noop, err
			}
			if err := p.checkSource(ctx, source); err != nil {
				return repoAuth{}, noop, err
			}
			req.RemoteURL = source
		}
		return repoAuth{request: req}, noop, nil
	}

	remote, err := spi.NormalizeRepoRemote(req.RemoteURL)
	if err != nil {
		return repoAuth{}, noop, fmt.Errorf("repository transport not allowed: %w", spi.ErrRepoCredentialScope)
	}
	req.RemoteURL = remote
	httpRemote := strings.HasPrefix(remote, "https://") || strings.HasPrefix(remote, "http://")
	if !httpRemote && ref == "" {
		return repoAuth{}, noop, fmt.Errorf("SSH requires explicit repository credentials: %w", spi.ErrRepoCredentialScope)
	}

	var creds spi.RepoCredentials
	if ref != "" {
		creds, err = p.resolveRepoCredentials(ctx, ref, req)
		if err != nil {
			return repoAuth{}, noop, err
		}
	}
	root, err := p.stagingDir()
	if err != nil {
		return repoAuth{}, noop, err
	}
	dir, err := os.MkdirTemp(root, "agentd-git-cred-")
	if err != nil {
		return repoAuth{}, noop, err
	}
	cleanup := func() { _ = os.RemoveAll(dir) }
	home, err := canonicalDir(dir)
	auth := repoAuth{request: req, expires: creds.ExpiresAt, home: home}
	if err == nil {
		parsed, _ := url.Parse(remote)
		err = auth.configure(home, p.caBundlePath, parsed, httpRemote, creds)
	}
	if err != nil {
		cleanup()
		return repoAuth{}, noop, err
	}
	return auth, cleanup, nil
}

func (p *Provider) resolveRepoCredentials(ctx context.Context, ref string, req spi.RepoCredentialRequest) (spi.RepoCredentials, error) {
	creds, fromRun, err := spi.ResolveRunRepoCredentials(ctx, ref, req)
	if !fromRun {
		if p.credResolver == nil {
			return spi.RepoCredentials{}, errors.New("repository credential reference requires a configured resolver")
		}
		creds, err = p.credResolver.ResolveRepoCredentials(ctx, ref, req)
	}
	switch {
	case ctx.Err() != nil:
		return spi.RepoCredentials{}, ctx.Err()
	case errors.Is(err, spi.ErrRepoCredentialNotFound):
		return spi.RepoCredentials{}, spi.ErrRepoCredentialNotFound
	case errors.Is(err, spi.ErrRepoCredentialScope):
		return spi.RepoCredentials{}, spi.ErrRepoCredentialScope
	case errors.Is(err, spi.ErrRepoCredentialExpired):
		return spi.RepoCredentials{}, spi.ErrRepoCredentialExpired
	case err != nil:
		return spi.RepoCredentials{}, errors.New("could not resolve repository credentials")
	case creds.IsEmpty():
		return spi.RepoCredentials{}, errors.New("repository credential resolver returned no credentials")
	}
	// Custom resolvers share the same boundary as the built-in resolver.
	if err := creds.Authorize(req, time.Now()); err != nil {
		return spi.RepoCredentials{}, err
	}
	return creds, nil
}

func (a *repoAuth) configure(dir, profileCA string, remote *url.URL, httpRemote bool, creds spi.RepoCredentials) error {
	a.secrets = creds.Secrets()
	a.env = []string{"HOME=" + dir, "USERPROFILE=" + dir, "CURL_HOME=" + dir, "XDG_CONFIG_HOME=" + dir,
		"GIT_ASKPASS=" + os.DevNull, "SSH_ASKPASS=" + os.DevNull, "GIT_CEILING_DIRECTORIES=" + filepath.Dir(dir)}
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
	a.options = []string{"-c", "http.followRedirects=false", "-c", "http.sslVerify=true"}
	protocol := remote.Scheme
	if creds.IsEmpty() && protocol == "http" {
		protocol = "http:https"
	}
	a.env = append(a.env, "GIT_ALLOW_PROTOCOL="+protocol)
	if creds.Password != "" {
		user := creds.Username
		if user == "" {
			user = "git"
		}
		origin := remote.String()
		token := base64.StdEncoding.EncodeToString([]byte(user + ":" + creds.Password))
		a.env = append(a.env, "GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=http."+origin+".extraHeader",
			"GIT_CONFIG_VALUE_0=Authorization: Basic "+token)
		a.secrets = append(a.secrets, token, strings.TrimRight(token, "="), url.QueryEscape(creds.Password), url.PathEscape(creds.Password))
	}
	caPath := profileCA
	if creds.CABundlePEM != "" {
		var err error
		caPath, err = writeRepoTrustFile(dir, "ca.pem", creds.CABundlePEM)
		if err != nil {
			return err
		}
	}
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
	a.env = append(a.env, "GIT_SSL_CAINFO="+abs)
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
