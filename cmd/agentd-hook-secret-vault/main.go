// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"os"

	"agentd.dev/agentd/internal/hooks"
	plugin "github.com/hashicorp/go-plugin"
)

func main() {
	opts, err := loadOptions(os.LookupEnv)
	if err != nil {
		fmt.Fprintln(os.Stderr, "agentd-hook-secret-vault:", err)
		os.Exit(1)
	}
	plugin.Serve(&plugin.ServeConfig{
		HandshakeConfig: hooks.HandshakeConfig,
		Plugins: map[string]plugin.Plugin{
			hooks.PluginKey: &hooks.GRPCPlugin{Impl: newVaultServer(opts)},
		},
		GRPCServer: plugin.DefaultGRPCServer,
	})
}
