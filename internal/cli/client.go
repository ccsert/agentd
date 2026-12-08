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
	addr := strings.TrimSpace(flags.addr)
	if addr == "" {
		addr = strings.TrimSpace(os.Getenv("AGENTD_ENDPOINT"))
	}
	var cfg config.Config
	resolvedProfile := addr == "" || addr == "auto"
	if resolvedProfile {
		var err error
		cfg, err = config.Load(flags.profile, flags.configPath)
		if err != nil {
			return nil, err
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
		return nil, err
	}
	httpClient, baseURL, err := localnet.NewHTTPClient(addr)
	if err != nil {
		return nil, err
	}

	token := flags.token
	if token == "" {
		token = os.Getenv("AGENTD_LOCAL_TOKEN")
	}
	if token == "" {
		token = os.Getenv("AGENTD_RUN_TOKEN")
	}
	if token == "" && endpoint.IsLocal() {
		if !resolvedProfile {
			cfg, err = config.Load(flags.profile, flags.configPath)
			if err != nil {
				return nil, err
			}
		}
		token, err = localnet.ReadLocalToken(cfg.LocalTokenPath())
		if err != nil && (cfg.LocalAuth || !errors.Is(err, os.ErrNotExist)) {
			return nil, fmt.Errorf("read profile daemon token: %w", err)
		}
	}
	if token == "" {
		return agentdv1connect.NewDaemonServiceClient(httpClient, baseURL), nil
	}

	// Keep credentials scoped to the caller's endpoint.
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return agentdv1connect.NewDaemonServiceClient(httpClient, baseURL,
		connect.WithInterceptors(localBearer("Bearer "+token))), nil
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
