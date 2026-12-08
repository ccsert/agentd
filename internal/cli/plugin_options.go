package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/pluginmgr"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/spf13/cobra"
)

type pluginOptionView struct {
	Key           string   `json:"key"`
	Type          string   `json:"type"`
	Required      bool     `json:"required"`
	Secret        bool     `json:"secret"`
	Source        string   `json:"source"`
	Value         string   `json:"value"`
	IsSet         bool     `json:"is_set"`
	Description   string   `json:"description,omitempty"`
	DefaultValue  string   `json:"default_value,omitempty"`
	AllowedValues []string `json:"allowed_values,omitempty"`
}

func newPluginOptionsCmd(flags *globalFlags) *cobra.Command {
	cmd := &cobra.Command{Use: "options", Short: "Manage profile plugin options"}
	cmd.AddCommand(
		&cobra.Command{
			Use: "list <name>", Short: "List option schemas and effective states",
			Args: cobra.ExactArgs(1), SilenceUsage: true,
			RunE: func(cmd *cobra.Command, args []string) error {
				cfg, err := config.Load(flags.profile, flags.configPath)
				if err != nil {
					return err
				}
				view, readErr, _ := pluginmgr.InspectOne(cfg, args[0])
				if readErr != nil {
					return readErr
				}
				options := pluginOptionViews(view.Status)
				if flags.jsonOut {
					return json.NewEncoder(cmd.OutOrStdout()).Encode(options)
				}
				w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
				writePluginOptionTable(w, options)
				for _, failure := range view.VerifyErrors {
					fmt.Fprintf(w, "VERIFICATION ERROR\t%q\n", failure)
				}
				return w.Flush()
			},
		},
		newPluginOptionSetCmd(flags),
		&cobra.Command{
			Use: "unset <name> <key>", Short: "Remove a profile option override",
			Args: cobra.ExactArgs(2), SilenceUsage: true,
			RunE: func(cmd *cobra.Command, args []string) error {
				cfg, err := config.Load(flags.profile, flags.configPath)
				if err != nil {
					return err
				}
				return pluginmgr.UnsetOption(cfg, args[0], args[1])
			},
		},
	)
	return cmd
}

func newPluginOptionSetCmd(flags *globalFlags) *cobra.Command {
	var key string
	var fromStdin bool
	cmd := &cobra.Command{
		Use:   "set <name> <key>=<value> | set <name> --key <key> --value-stdin",
		Short: "Set a profile option (use stdin for secrets)", Args: cobra.RangeArgs(1, 2), SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			var value string
			if fromStdin {
				if len(args) != 1 || key == "" {
					return errors.New("--value-stdin requires --key and a plugin name")
				}
				if err := pluginmgr.ValidateOptionKey(key); err != nil {
					return err
				}
				raw, err := io.ReadAll(cmd.InOrStdin())
				if err != nil {
					return errors.New("could not read plugin option from stdin")
				}
				value = strings.TrimRight(string(raw), "\r\n")
			} else {
				if len(args) != 2 || cmd.Flags().Changed("key") {
					return errors.New("specify KEY=VALUE or use --key with --value-stdin")
				}
				var ok bool
				key, value, ok = strings.Cut(args[1], "=")
				if !ok {
					return errors.New("plugin option must be in KEY=VALUE form")
				}
			}
			cfg, err := config.Load(flags.profile, flags.configPath)
			if err != nil {
				return err
			}
			return pluginmgr.SetOption(cfg, args[0], key, value)
		},
	}
	cmd.Flags().StringVar(&key, "key", "", "option key for stdin input")
	cmd.Flags().BoolVar(&fromStdin, "value-stdin", false, "read the option value from stdin")
	cmd.SetFlagErrorFunc(func(*cobra.Command, error) error {
		// Flag parsing errors may quote an argument supplied in the wrong form.
		return errors.New("invalid plugin option flags, use KEY=VALUE or --key KEY --value-stdin")
	})
	return cmd
}

func pluginOptionViews(status *pb.PluginRuntimeStatus) []pluginOptionView {
	schemas := status.GetOptionSchemas()
	options := make([]pluginOptionView, 0, len(status.GetOptions())+len(schemas))
	positions := make(map[string]int)
	for _, schema := range schemas {
		option := pluginOptionView{
			Key: schema.GetKey(), Type: pluginEnumLabel(schema.GetType().String(), "PLUGIN_OPTION_TYPE_"),
			Required: schema.GetRequired(), Secret: schema.GetSecret(), Description: schema.GetDescription(), Source: "unset",
		}
		if !option.Secret {
			option.DefaultValue, option.AllowedValues = schema.GetDefaultValue(), schema.GetAllowedValues()
		}
		positions[option.Key] = len(options)
		options = append(options, option)
	}
	for _, state := range status.GetOptions() {
		i, exists := positions[state.GetKey()]
		if !exists {
			i = len(options)
			options = append(options, pluginOptionView{Key: state.GetKey(),
				Type: pluginEnumLabel(state.GetType().String(), "PLUGIN_OPTION_TYPE_")})
		}
		option := &options[i]
		option.Secret = option.Secret || state.GetSecret()
		option.Source, option.IsSet = state.GetSource(), state.GetIsSet()
		if option.Secret {
			option.DefaultValue, option.AllowedValues = "", nil
		} else {
			option.Value = state.GetValue()
		}
	}
	return options
}

func writePluginOptionTable(w *tabwriter.Writer, options []pluginOptionView) {
	fmt.Fprintln(w, "KEY\tTYPE\tREQUIRED\tSECRET\tSOURCE\tVALUE\tDEFAULT\tALLOWED VALUES\tDESCRIPTION")
	for _, option := range options {
		value := ""
		switch {
		case option.Secret && option.IsSet:
			value = "<secret:set>"
		case option.Secret:
			value = "<secret:unset>"
		case option.IsSet:
			value = fmt.Sprintf("%q", option.Value)
		}
		fmt.Fprintf(w, "%s\t%s\t%t\t%t\t%s\t%s\t%s\t%s\t%s\n", option.Key, option.Type,
			option.Required, option.Secret, option.Source, value, quotePluginField(option.DefaultValue),
			quotePluginField(strings.Join(option.AllowedValues, ", ")), quotePluginField(option.Description))
	}
}
