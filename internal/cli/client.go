package cli

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/localnet"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"connectrpc.com/connect"
	"github.com/spf13/cobra"
)

func (flags *globalFlags) daemonClient() (agentdv1connect.DaemonServiceClient, error) {
	return flags.daemonClientFor(localnet.NewHTTPClient)
}

func (flags *globalFlags) daemonClientFor(newHTTPClient func(string) (*http.Client, string, error)) (agentdv1connect.DaemonServiceClient, error) {
	client, _, err := flags.daemonClientWithConfig(nil, newHTTPClient)
	return client, err
}

func (flags *globalFlags) daemonClientWithConfig(cfg *config.Config, newHTTPClient func(string) (*http.Client, string, error)) (agentdv1connect.DaemonServiceClient, string, error) {
	explicitAddr := strings.TrimSpace(flags.addr)
	envEndpoint := strings.TrimSpace(os.Getenv("AGENTD_ENDPOINT"))
	addr := explicitAddr
	if addr == "" {
		addr = envEndpoint
	}
	resolvedProfile := addr == "" || addr == "auto"
	if resolvedProfile {
		if cfg == nil {
			loaded, err := config.Load(flags.profile, flags.configPath)
			if err != nil {
				return nil, addr, err
			}
			cfg = &loaded
		}
		if addr == "" {
			addr = strings.TrimSpace(cfg.ListenAddr)
		}
		if addr == "auto" {
			addr = cfg.DefaultLocalSocketAddr()
		}
	}
	endpoint, err := localnet.ParseEndpoint(addr)
	if err != nil {
		return nil, addr, err
	}
	httpClient, baseURL, err := newHTTPClient(addr)
	if err != nil {
		return nil, addr, err
	}

	token := flags.token
	if token == "" && endpoint.IsLocal() {
		token = os.Getenv("AGENTD_LOCAL_TOKEN")
	}
	if token == "" && (explicitAddr == "" || (endpoint.IsLocal() && sameEndpoint(endpoint, envEndpoint))) {
		token = os.Getenv("AGENTD_RUN_TOKEN")
	}
	if token == "" && endpoint.IsLocal() {
		useProfileToken := resolvedProfile
		if !resolvedProfile {
			if cfg == nil {
				if loaded, err := config.Load(flags.profile, flags.configPath); err == nil {
					cfg = &loaded
				}
			}
			useProfileToken = cfg != nil && endpointMatchesProfile(endpoint, *cfg)
		}
		if useProfileToken {
			token, err = localnet.ReadLocalToken(cfg.LocalTokenPath())
			if err != nil && (cfg.LocalAuth || !errors.Is(err, os.ErrNotExist)) {
				return nil, addr, fmt.Errorf("read profile daemon token: %w", err)
			}
		}
	}
	if token == "" {
		return agentdv1connect.NewDaemonServiceClient(httpClient, baseURL), addr, nil
	}

	// Keep credentials scoped to the caller's endpoint.
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return agentdv1connect.NewDaemonServiceClient(httpClient, baseURL,
		connect.WithInterceptors(localBearer("Bearer "+token))), addr, nil
}

func sameEndpoint(target localnet.Endpoint, raw string) bool {
	other, err := localnet.ParseEndpoint(raw)
	if err != nil {
		return false
	}
	return target.Network == other.Network && target.Address == other.Address && target.Scheme == other.Scheme
}

func endpointMatchesProfile(target localnet.Endpoint, cfg config.Config) bool {
	if sameEndpoint(target, cfg.DefaultLocalSocketAddr()) {
		return true
	}
	listen := strings.TrimSpace(cfg.ListenAddr)
	if listen != "" && listen != "auto" && sameEndpoint(target, listen) {
		return true
	}
	return false
}

type localBearer string

func (auth localBearer) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		req.Header().Set("Authorization", string(auth))
		return next(ctx, req)
	}
}

func (auth localBearer) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return func(ctx context.Context, spec connect.Spec) connect.StreamingClientConn {
		conn := next(ctx, spec)
		conn.RequestHeader().Set("Authorization", string(auth))
		return conn
	}
}

func (localBearer) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return next
}

func interruptContext(cmd *cobra.Command) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
}
