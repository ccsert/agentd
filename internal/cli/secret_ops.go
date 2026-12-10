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

func writeSecretList(out io.Writer, ui terminalUI, items []vault.SecretSummary) error {
	t := uiTable{ui: ui}
	t.header(ui.text("NAME", "名称"), ui.text("PLACEHOLDER", "占位符"), ui.text("ENV_VAR", "环境变量"),
		ui.text("VERSION", "版本"), ui.text("IS SET", "已设置"), ui.text("FINGERPRINT", "指纹"),
		ui.text("ALLOWED RUNTIMES", "允许的运行时"), ui.text("TAGS", "标签"))
	for _, item := range items {
		t.row(textCell(item.Name), textCell(item.Placeholder), textCell(item.EnvVar), fmt.Sprintf("%d", item.Version),
			ui.boolean(item.IsSet), ui.paint(dim, textCell(item.Fingerprint)),
			textCell(strings.Join(item.AllowedRuntimes, ", ")), textCell(strings.Join(item.Tags, ", ")))
	}
	return t.writeTo(out)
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

const vaultSecretsMetadataKey = "vault_refs"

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
