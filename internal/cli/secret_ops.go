package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/vault"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/spf13/cobra"
)

type secretValueSource struct {
	stdin bool
	path  string
}

func (source *secretValueSource) bind(cmd *cobra.Command) {
	cmd.Flags().BoolVar(&source.stdin, "value-stdin", false, "read the secret value from stdin")
	cmd.Flags().StringVar(&source.path, "value-file", "", "read the exact secret bytes from a regular file")
}

func (source secretValueSource) read(cmd *cobra.Command) (string, error) {
	if source.stdin == (source.path != "") || (cmd.Flags().Changed("value-file") && source.path == "") {
		return "", fmt.Errorf("provide exactly one of --value-stdin or --value-file <path>")
	}
	if source.stdin {
		data, err := io.ReadAll(cmd.InOrStdin())
		if err != nil {
			return "", fmt.Errorf("read secret from stdin: %w", err)
		}
		value := string(data)
		if trimmed, ok := strings.CutSuffix(value, "\r\n"); ok {
			return trimmed, nil
		}
		return strings.TrimSuffix(value, "\n"), nil
	}
	data, err := readSecretFile(source.path)
	if err != nil {
		return "", fmt.Errorf("read secret file: %w", err)
	}
	return string(data), nil
}

func readSecretFile(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("input path must be a regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err = file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("input path must be a regular file")
	}
	return io.ReadAll(file)
}

func writeSecretMetadata(out io.Writer, jsonOut bool, item vault.SecretSummary) error {
	if jsonOut {
		return json.NewEncoder(out).Encode(item)
	}
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	_, err := fmt.Fprintf(w, "NAME\t%s\nPLACEHOLDER\t%s\nENV_VAR\t%s\nVERSION\t%d\nIS SET\t%t\nFINGERPRINT\t%s\n"+
		"ALLOWED RUNTIMES\t%s\nALLOWED HOSTS\t%s\nTAGS\t%s\nDESCRIPTION\t%s\nCREATED AT\t%s\nUPDATED AT\t%s\n",
		item.Name, item.Placeholder, item.EnvVar, item.Version, item.IsSet, item.Fingerprint,
		strings.Join(item.AllowedRuntimes, ", "), strings.Join(item.AllowedHosts, ", "), strings.Join(item.Tags, ", "),
		item.Description, item.CreatedAt.Format(time.RFC3339Nano), item.UpdatedAt.Format(time.RFC3339Nano))
	if err != nil {
		return err
	}
	return w.Flush()
}

func writeSecretList(out io.Writer, items []vault.SecretSummary) error {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(w, "NAME\tPLACEHOLDER\tENV_VAR\tVERSION\tIS SET\tFINGERPRINT\tALLOWED RUNTIMES\tTAGS"); err != nil {
		return err
	}
	for _, item := range items {
		if _, err := fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%t\t%s\t%s\t%s\n",
			item.Name, item.Placeholder, item.EnvVar, item.Version, item.IsSet, item.Fingerprint,
			strings.Join(item.AllowedRuntimes, ", "), strings.Join(item.Tags, ", ")); err != nil {
			return err
		}
	}
	return w.Flush()
}

func exportMagpieRules(out io.Writer, jsonOut bool, cfg config.Config, path string, opts vault.ExportOptions) error {
	if path == "" {
		if opts.IncludeValues {
			return fmt.Errorf("--include-values requires --out <path>")
		}
		bundle, err := vault.ExportMagpie(cfg, opts)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(bundle)
	}
	bundle, err := vault.WriteMagpieExport(cfg, path, opts)
	if err != nil {
		return err
	}
	if jsonOut {
		return json.NewEncoder(out).Encode(struct {
			Path          string `json:"path"`
			RuleCount     int    `json:"rule_count"`
			IncludeValues bool   `json:"include_values"`
		}{Path: path, RuleCount: len(bundle.Rules), IncludeValues: opts.IncludeValues})
	}
	_, err = fmt.Fprintf(out, "path=%s rule_count=%d include_values=%t\n", path, len(bundle.Rules), opts.IncludeValues)
	return err
}

const vaultSecretsMetadataKey = "vault_secrets"

func mergeRunVaultSecrets(spec *agentdv1.RunSpec, names []string) error {
	existing := spec.GetMetadata()[vaultSecretsMetadataKey]
	if existing == "" && len(names) == 0 {
		return nil
	}
	aliases := slices.Clone(names)
	if existing != "" {
		aliases = append(aliases, strings.Split(existing, ",")...)
	}
	for _, name := range aliases {
		if err := vault.ValidateName(name); err != nil {
			return err
		}
	}
	slices.Sort(aliases)
	if spec.Metadata == nil {
		spec.Metadata = make(map[string]string)
	}
	spec.Metadata[vaultSecretsMetadataKey] = strings.Join(slices.Compact(aliases), ",")
	return nil
}
