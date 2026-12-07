package cli

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/sdk/go/agentd/v1/agentdv1connect"
	"github.com/spf13/cobra"
)

var daemonHTTPClient = &http.Client{Transport: &http.Transport{
	// Connect server streaming works over HTTP/1.1 on cleartext daemon
	// listeners (including h2c listeners). TLS also negotiates HTTP/2.
	ForceAttemptHTTP2: true,
}}

func (flags *globalFlags) daemonClient() (agentdv1connect.DaemonServiceClient, error) {
	addr := flags.addr
	if addr == "" {
		cfg, err := config.Load(flags.profile, flags.configPath)
		if err != nil {
			return nil, err
		}
		addr = cfg.ListenAddr
	}
	addr = strings.TrimSpace(addr)
	if !strings.Contains(addr, "://") {
		if strings.HasPrefix(addr, ":") {
			addr = "127.0.0.1" + addr
		}
		addr = "http://" + addr
	}
	endpoint, err := url.Parse(addr)
	if err != nil {
		return nil, fmt.Errorf("invalid daemon address: %w", err)
	}
	if (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.Hostname() == "" ||
		endpoint.User != nil || endpoint.ForceQuery || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return nil, fmt.Errorf("daemon address must be an HTTP(S) base URL or host:port")
	}
	return agentdv1connect.NewDaemonServiceClient(daemonHTTPClient, strings.TrimRight(endpoint.String(), "/")), nil
}

func interruptContext(cmd *cobra.Command) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
}
