package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/vault"
	"github.com/spf13/cobra"
)

func newSecretCmd(flags *globalFlags) *cobra.Command {
	cmd := &cobra.Command{Use: "secret", Short: "Manage reusable secrets in the local profile vault"}
	cmd.AddCommand(
		newSecretSetCmd(flags),
		newSecretRotateCmd(flags),
		newSecretListCmd(flags),
		newSecretInspectCmd(flags),
		newSecretRevealCmd(flags),
		newSecretRemoveCmd(flags),
		newSecretTokenizeCmd(flags),
		newSecretExportCmd(flags),
	)
	return cmd
}

func newVaultCommand(flags *globalFlags, use, short string, argc int, run func(*cobra.Command, config.Config, []string) error) *cobra.Command {
	return &cobra.Command{
		Use:   use,
		Short: short,
		Args:  cobra.ExactArgs(argc),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(flags.profile, flags.configPath)
			if err != nil {
				return err
			}
			return run(cmd, cfg, args)
		},
	}
}

func newSecretSetCmd(flags *globalFlags) *cobra.Command {
	var req vault.SetRequest
	var source secretValueSource
	cmd := newVaultCommand(flags, "set <name>", "Store a new secret in the profile vault", 1,
		func(cmd *cobra.Command, cfg config.Config, args []string) error {
			value, err := source.read(cmd)
			if err != nil {
				return err
			}
			request := req
			request.Name, request.Value = args[0], value
			meta, err := vault.Set(cfg, request)
			if err != nil {
				return err
			}
			return writeSecretMetadata(cmd.OutOrStdout(), flags.jsonOut, meta)
		})
	source.bind(cmd)
	f := cmd.Flags()
	f.StringVar(&req.EnvVar, "env", "", "environment variable name (default: derived from secret name)")
	f.StringVar(&req.Description, "description", "", "secret description")
	f.StringArrayVar(&req.AllowedRuntimes, "allow-runtime", nil, "allow a runtime ID (repeatable)")
	f.StringArrayVar(&req.AllowedHosts, "allow-host", nil, "allow a host (repeatable)")
	f.StringArrayVar(&req.Tags, "tag", nil, "secret tag (repeatable)")
	return cmd
}

func newSecretRotateCmd(flags *globalFlags) *cobra.Command {
	var source secretValueSource
	cmd := newVaultCommand(flags, "rotate <name>", "Replace the value of an existing secret", 1,
		func(cmd *cobra.Command, cfg config.Config, args []string) error {
			value, err := source.read(cmd)
			if err != nil {
				return err
			}
			meta, err := vault.Rotate(cfg, args[0], value)
			if err != nil {
				return err
			}
			return writeSecretMetadata(cmd.OutOrStdout(), flags.jsonOut, meta)
		})
	source.bind(cmd)
	return cmd
}

func newSecretListCmd(flags *globalFlags) *cobra.Command {
	var tag string
	cmd := newVaultCommand(flags, "list", "List secret metadata", 0,
		func(cmd *cobra.Command, cfg config.Config, _ []string) error {
			items, err := vault.List(cfg, tag)
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			if flags.jsonOut {
				return json.NewEncoder(out).Encode(items)
			}
			return writeSecretList(out, flags.outputUI(cmd), items)
		})
	cmd.Flags().StringVar(&tag, "tag", "", "filter by tag")
	return cmd
}

func newSecretInspectCmd(flags *globalFlags) *cobra.Command {
	cmd := newVaultCommand(flags, "inspect <name>", "Show metadata for a secret", 1,
		func(cmd *cobra.Command, cfg config.Config, args []string) error {
			meta, err := vault.GetMeta(cfg, args[0])
			if err != nil {
				return err
			}
			return writeSecretMetadata(cmd.OutOrStdout(), flags.jsonOut, meta)
		})
	cmd.Aliases = []string{"policy"}
	return cmd
}

func newSecretRevealCmd(flags *globalFlags) *cobra.Command {
	var raw bool
	cmd := newVaultCommand(flags, "reveal <name>", "Print the secret value to stdout", 1,
		func(cmd *cobra.Command, cfg config.Config, args []string) error {
			_, value, err := vault.Reveal(cfg, args[0])
			if err != nil {
				return err
			}
			if !raw && !strings.HasSuffix(value, "\n") {
				value += "\n"
			}
			_, err = io.WriteString(cmd.OutOrStdout(), value)
			return err
		})
	cmd.Flags().BoolVar(&raw, "raw", false, "write the stored bytes exactly")
	return cmd
}

func newSecretRemoveCmd(flags *globalFlags) *cobra.Command {
	return newVaultCommand(flags, "rm <name>", "Remove a secret from the profile vault", 1,
		func(_ *cobra.Command, cfg config.Config, args []string) error {
			return vault.Delete(cfg, args[0])
		})
}

func newSecretTokenizeCmd(flags *globalFlags) *cobra.Command {
	var inPath string
	var autoStore bool
	cmd := newVaultCommand(flags, "tokenize", "Replace secrets in text with named placeholders", 0,
		func(cmd *cobra.Command, cfg config.Config, _ []string) error {
			var data []byte
			var err error
			if cmd.Flags().Changed("in") {
				data, err = readSecretFile(inPath)
			} else {
				data, err = io.ReadAll(cmd.InOrStdin())
			}
			if err != nil {
				return fmt.Errorf("read text for tokenization: %w", err)
			}
			tokenized, refs, stored, err := vault.TokenizeText(cfg, string(data), autoStore)
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			if flags.jsonOut {
				return json.NewEncoder(out).Encode(struct {
					Tokenized  string   `json:"tokenized"`
					Referenced []string `json:"referenced"`
					AutoStored []string `json:"auto_stored"`
				}{Tokenized: tokenized, Referenced: append([]string{}, refs...), AutoStored: append([]string{}, stored...)})
			}
			_, err = io.WriteString(out, tokenized)
			return err
		})
	cmd.Flags().StringVar(&inPath, "in", "", "text file (default: stdin)")
	cmd.Flags().BoolVar(&autoStore, "auto-store", false, "store recognized credentials and replace them with placeholders")
	return cmd
}

func newSecretExportCmd(flags *globalFlags) *cobra.Command {
	var outPath string
	var opts vault.ExportOptions
	cmd := newVaultCommand(flags, "export-magpie", "Export Magpie secret rules", 0,
		func(cmd *cobra.Command, cfg config.Config, _ []string) error {
			return exportMagpieRules(cmd.OutOrStdout(), flags.jsonOut, cfg, outPath, opts)
		})
	f := cmd.Flags()
	f.StringVar(&outPath, "out", "", "destination file (default: metadata JSON on stdout)")
	f.StringVar(&opts.Tag, "tag", "", "filter by tag")
	f.StringVar(&opts.RuntimeID, "runtime", "", "filter by authorized runtime ID")
	f.BoolVar(&opts.IncludeValues, "include-values", false, "include secret values in the destination file (requires --out)")
	return cmd
}
