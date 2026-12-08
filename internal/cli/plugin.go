package cli

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"text/tabwriter"

	"agentd.dev/agentd/internal/config"
	"github.com/spf13/cobra"
)

type pluginEntry struct {
	Name      string `json:"name"`
	Kind      string `json:"kind"`
	SHA256    string `json:"sha256,omitempty"`
	Allowlist string `json:"allowlist"`
}

func newPluginCmd(flags *globalFlags) *cobra.Command {
	parent := &cobra.Command{Use: "plugin", Short: "Inspect local plugins and manifests"}
	for _, action := range []string{"list", "verify"} {
		parent.AddCommand(&cobra.Command{
			Use: action, Args: cobra.NoArgs, SilenceUsage: true,
			RunE: func(cmd *cobra.Command, _ []string) error {
				cfg, err := config.Load(flags.profile, flags.configPath)
				if err != nil {
					return err
				}
				entries, readErr, verifyErr := inspectPlugins(cfg)
				if flags.jsonOut {
					err = json.NewEncoder(cmd.OutOrStdout()).Encode(entries)
				} else {
					w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
					fmt.Fprintln(w, "NAME\tKIND\tSHA256\tALLOWLIST")
					for _, entry := range entries {
						fmt.Fprintf(w, "%s\t%s\t%.12s\t%s\n", entry.Name, entry.Kind, entry.SHA256, entry.Allowlist)
					}
					err = w.Flush()
				}
				if action == "verify" {
					return errors.Join(err, readErr, verifyErr)
				}
				return errors.Join(err, readErr)
			},
		})
	}
	return parent
}

func inspectPlugins(cfg config.Config) ([]pluginEntry, error, error) {
	entries := make([]pluginEntry, 0)
	files, readErr := pluginDirEntries(cfg.PluginsDir)
	var verifyErr error
	seen := make(map[string]bool)
	for _, file := range files {
		name := file.Name()
		kind := pluginKind(name)
		if kind == "" || file.IsDir() {
			continue
		}
		seen[name] = true
		digest, err := pluginDigest(cfg.PluginsDir, file)
		if err != nil {
			readErr = errors.Join(readErr, fmt.Errorf("hash plugin %q: %w", name, err))
		}
		expected, listed := cfg.PluginAllowlist[name]
		status := "unrestricted"
		switch {
		case listed && expected == "":
			status = "empty-hash"
		case listed && !strings.EqualFold(expected, digest):
			status = "mismatch"
		case listed:
			status = "allowed"
		case len(cfg.PluginAllowlist) > 0:
			status = "unlisted"
		}
		entries = append(entries, pluginEntry{Name: name, Kind: kind, SHA256: digest, Allowlist: status})
		if status == "empty-hash" || status == "mismatch" {
			verifyErr = errors.Join(verifyErr, fmt.Errorf("plugin %q: %s", name, status))
		}
	}
	var missing []string
	for name := range cfg.PluginAllowlist {
		if !seen[name] {
			missing = append(missing, name)
		}
	}
	slices.Sort(missing)
	for _, name := range missing {
		verifyErr = errors.Join(verifyErr, fmt.Errorf("allowlisted plugin %q is missing", name))
	}

	hooks, err := loadPluginManifests(cfg.HooksDir, false, config.LoadHookManifests)
	readErr = errors.Join(readErr, err)
	for _, manifest := range hooks {
		entries = append(entries, pluginEntry{Name: manifest.Metadata.ID, Kind: "hook-manifest", Allowlist: "unrestricted"})
	}
	runtimes, err := loadPluginManifests(cfg.RuntimesDir, true, config.LoadRuntimeManifests)
	readErr = errors.Join(readErr, err)
	for _, manifest := range runtimes {
		if manifest.Spec.ProtocolFamily == "acp" {
			entries = append(entries, pluginEntry{Name: manifest.Metadata.ID, Kind: "acp-manifest", Allowlist: "unrestricted"})
		}
	}
	return entries, readErr, verifyErr
}

func pluginKind(name string) string {
	for _, kind := range []string{"driver", "workspace", "hook"} {
		if strings.HasPrefix(name, "agentd-"+kind+"-") {
			return kind
		}
	}
	return ""
}

func pluginDirEntries(dir string) ([]os.DirEntry, error) {
	if dir == "" {
		return nil, nil
	}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return entries, err
}

func pluginDigest(dir string, entry os.DirEntry) (string, error) {
	if !entry.Type().IsRegular() {
		return "", errors.New("expected a regular file")
	}
	file, err := os.Open(filepath.Join(dir, entry.Name()))
	if err != nil {
		return "", err
	}
	defer file.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func loadPluginManifests[T any](dir string, foldExtension bool, load func(string) ([]T, error)) ([]T, error) {
	files, err := pluginDirEntries(dir)
	if err != nil || len(files) == 0 {
		return nil, err
	}
	for _, file := range files {
		ext := filepath.Ext(file.Name())
		if foldExtension {
			ext = strings.ToLower(ext)
		}
		if !file.IsDir() && (ext == ".yaml" || ext == ".yml") && !file.Type().IsRegular() {
			return nil, fmt.Errorf("manifest %q must be a regular file", filepath.Join(dir, file.Name()))
		}
	}
	return load(dir)
}
