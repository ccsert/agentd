// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"path/filepath"
	"strings"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/pluginmgr"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	optionPrefix    = "AGENTD_PLUGIN_OPT_"
	annotateEnv     = "annotate_env"
	keepPlaceholder = "keep_placeholder"
)

type options struct {
	vaultConfig       config.Config
	strictMode        bool
	rewritePromptMode string
	autoInjectTags    []string
	magpieExportPath  string
}

func optionSchemas() []*pb.PluginOptionSchema {
	return []*pb.PluginOptionSchema{
		{Key: "profile", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, DefaultValue: "default", Description: "Profile name owning the secret vault"},
		{Key: "data_dir", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, Description: "Explicit profile data directory (overrides ~/.agentd/profiles/<profile>)"},
		{Key: "strict_mode", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_BOOL, DefaultValue: "true", Description: "Reject runs referencing missing or unauthorized secrets"},
		{Key: "rewrite_prompt_mode", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_ENUM, AllowedValues: []string{annotateEnv, keepPlaceholder}, DefaultValue: annotateEnv, Description: "How to present referenced secrets in prompt"},
		{Key: "auto_inject_tags", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, Description: "Comma-separated vault tags to auto-inject into authorized runs"},
		{Key: "magpie_export_path", Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING, Description: "Optional file path to sync non-secret placeholder catalog for Magpie"},
	}
}

func loadOptions(lookupEnv func(string) (string, bool)) (options, error) {
	values := make(map[string]string)
	for _, schema := range optionSchemas() {
		key := schema.GetKey()
		value, ok := lookupEnv(optionPrefix + strings.ToUpper(key))
		if !ok {
			value = schema.GetDefaultValue()
		}
		if err := pluginmgr.ValidateOptionValue(schema, value); err != nil {
			return options{}, err
		}
		values[key] = value
	}
	profile := strings.TrimSpace(values["profile"])
	if profile == "." || !filepath.IsLocal(profile) || strings.ContainsAny(profile, `/\:`) {
		return options{}, errors.New("profile must be a single directory name")
	}
	cfg := config.Config{Profile: profile, DataDir: values["data_dir"]}
	if cfg.DataDir == "" {
		var err error
		cfg, err = config.DefaultConfig(profile)
		if err != nil {
			return options{}, errors.New("cannot resolve the default vault data directory")
		}
	}
	return options{
		vaultConfig:       cfg,
		strictMode:        values["strict_mode"] == "true",
		rewritePromptMode: values["rewrite_prompt_mode"],
		autoInjectTags:    splitList(values["auto_inject_tags"]),
		magpieExportPath:  values["magpie_export_path"],
	}, nil
}

func splitList(value string) []string {
	var items []string
	for item := range strings.SplitSeq(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			items = append(items, item)
		}
	}
	return items
}
