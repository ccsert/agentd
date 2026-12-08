package cli

import (
	"encoding/json"
	"fmt"
	"strings"
	"text/tabwriter"

	"agentd.dev/agentd/internal/pluginmgr"
	"github.com/spf13/cobra"
)

type pluginInspection struct {
	Name             string `json:"name"`
	Kind             string `json:"kind"`
	Path             string `json:"path,omitempty"`
	Source           string `json:"source,omitempty"`
	InstalledVersion string `json:"installed_version,omitempty"`
	PreviousVersion  string `json:"previous_version,omitempty"`
	PreviousSHA256   string `json:"previous_sha256,omitempty"`
	Platform         string `json:"platform,omitempty"`
	SHA256           string `json:"sha256,omitempty"`
	Enabled          bool   `json:"enabled"`
	Allowlist        string `json:"allowlist"`
	pluginGeneration
	Live         []pluginGeneration `json:"live,omitempty"`
	VerifyErrors []string           `json:"verify_errors,omitempty"`
	Options      []pluginOptionView `json:"options"`
}

func writePluginInspection(cmd *cobra.Command, view pluginmgr.Inspection, live []pluginGeneration, jsonOut bool) error {
	p := view.Status
	detail := pluginInspection{
		Name: p.GetName(), Kind: pluginKindLabel(p.GetKind()), Path: view.Path, Source: p.GetSource(),
		InstalledVersion: p.GetInstalledVersion(), SHA256: p.GetSha256(), Enabled: p.GetEnabled(),
		Allowlist: p.GetAllowlistStatus(),
		pluginGeneration: pluginGeneration{
			State: pluginStateLabel(p.GetState()), Generation: p.GetGeneration(), ActiveUses: p.GetActiveUses(),
			APIVersion: p.GetApiVersion(), PluginVersion: p.GetPluginVersion(),
			Capabilities: p.GetCapabilities(), LastError: p.GetLastError(),
		},
		Live: live, VerifyErrors: view.VerifyErrors, Options: pluginOptionViews(p),
	}
	if view.Installed != nil {
		detail.Platform = view.Installed.Platform
		if previous := view.Installed.Previous; previous != nil {
			detail.PreviousVersion, detail.PreviousSHA256 = previous.Version, previous.SHA256
		}
	}
	if jsonOut {
		return json.NewEncoder(cmd.OutOrStdout()).Encode(detail)
	}
	w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
	fmt.Fprintf(w, "NAME\t%s\nKIND\t%s\nPATH\t%s\nSOURCE\t%s\nINSTALLED VERSION\t%s\n",
		detail.Name, detail.Kind, quotePluginField(detail.Path), quotePluginField(detail.Source), detail.InstalledVersion)
	fmt.Fprintf(w, "PREVIOUS VERSION\t%s\nPREVIOUS SHA256\t%s\nPLATFORM\t%s\nSHA256\t%s\nENABLED\t%t\nALLOWLIST\t%s\n",
		detail.PreviousVersion, detail.PreviousSHA256, detail.Platform, detail.SHA256, detail.Enabled, detail.Allowlist)
	writePluginGeneration(w, detail.pluginGeneration)
	for _, generation := range detail.Live {
		fmt.Fprintln(w, "\nLIVE")
		fmt.Fprintf(w, "SHA256\t%s\n", generation.SHA256)
		writePluginGeneration(w, generation)
	}
	for _, failure := range detail.VerifyErrors {
		fmt.Fprintf(w, "VERIFICATION ERROR\t%q\n", failure)
	}
	fmt.Fprintln(w)
	writePluginOptionTable(w, detail.Options)
	return w.Flush()
}

func writePluginGeneration(w *tabwriter.Writer, generation pluginGeneration) {
	fmt.Fprintf(w, "STATE\t%s\nGENERATION\t%d\nACTIVE USES\t%d\nAPI VERSION\t%s\nPLUGIN VERSION\t%s\n",
		generation.State, generation.Generation, generation.ActiveUses,
		quotePluginField(generation.APIVersion), quotePluginField(generation.PluginVersion))
	fmt.Fprintf(w, "CAPABILITIES\t%s\nLAST ERROR\t%s\n",
		quotePluginField(strings.Join(generation.Capabilities, ", ")), quotePluginField(generation.LastError))
}
