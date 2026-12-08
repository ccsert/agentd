package pluginmgr

import (
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/credentials"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

var optionKey = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

func ValidateOptionKey(key string) error {
	if len(key) > 128 || !optionKey.MatchString(key) {
		return errors.New("plugin option key must match [a-z][a-z0-9_]* and be at most 128 bytes")
	}
	return nil
}

func ValidateOptionValue(schema *pb.PluginOptionSchema, value string) error {
	key := schema.GetKey()
	if strings.ContainsRune(value, 0) {
		return fmt.Errorf("option %q cannot contain NUL", key)
	}
	switch schema.GetType() {
	case pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING:
	case pb.PluginOptionType_PLUGIN_OPTION_TYPE_BOOL:
		if value != "true" && value != "false" {
			return fmt.Errorf("option %q requires true or false", key)
		}
	case pb.PluginOptionType_PLUGIN_OPTION_TYPE_INT:
		if _, err := strconv.ParseInt(value, 10, 64); err != nil {
			return fmt.Errorf("option %q requires a signed 64-bit integer", key)
		}
	case pb.PluginOptionType_PLUGIN_OPTION_TYPE_ENUM:
		if len(schema.GetAllowedValues()) == 0 {
			return fmt.Errorf("option %q requires allowed values", key)
		}
	default:
		return fmt.Errorf("option %q has an invalid type", key)
	}
	if allowed := schema.GetAllowedValues(); len(allowed) > 0 && !slices.Contains(allowed, value) {
		return fmt.Errorf("option %q is outside its allowed values", key)
	}
	return nil
}

func validateSchemas(schemas []*pb.PluginOptionSchema) error {
	seen := make(map[string]bool)
	for _, schema := range schemas {
		key := schema.GetKey()
		if err := ValidateOptionKey(key); err != nil {
			return err
		}
		if seen[key] {
			return fmt.Errorf("duplicate option schema for %q", key)
		}
		seen[key] = true
		if kind := schema.GetType(); kind < pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING || kind > pb.PluginOptionType_PLUGIN_OPTION_TYPE_ENUM {
			return fmt.Errorf("option %q has an invalid type", key)
		}
		if schema.GetType() == pb.PluginOptionType_PLUGIN_OPTION_TYPE_ENUM && len(schema.GetAllowedValues()) == 0 {
			return fmt.Errorf("option %q requires allowed values", key)
		}
		if value := schema.GetDefaultValue(); value != "" {
			if schema.GetSecret() {
				return fmt.Errorf("secret option %q cannot declare a default", key)
			}
			if err := ValidateOptionValue(schema, value); err != nil {
				return err
			}
		}
		for _, value := range schema.GetAllowedValues() {
			if err := ValidateOptionValue(schema, value); err != nil {
				return err
			}
		}
	}
	return nil
}

// MergeSchemas applies later declarations for the same key. A key declared
// secret by either source remains secret across an install or reload.
func MergeSchemas(sources ...[]*pb.PluginOptionSchema) []*pb.PluginOptionSchema {
	byKey := make(map[string]*pb.PluginOptionSchema)
	for _, schemas := range sources {
		for _, schema := range schemas {
			if schema == nil {
				continue
			}
			key := schema.GetKey()
			secret := schema.GetSecret() || byKey[key].GetSecret()
			byKey[key] = &pb.PluginOptionSchema{
				Key: key, Type: schema.GetType(), Description: schema.GetDescription(),
				DefaultValue: schema.GetDefaultValue(), AllowedValues: slices.Clone(schema.GetAllowedValues()),
				Required: schema.GetRequired(), Secret: secret,
			}
			if secret {
				byKey[key].DefaultValue = ""
			}
		}
	}
	var result []*pb.PluginOptionSchema
	for _, key := range slices.Sorted(maps.Keys(byKey)) {
		result = append(result, byKey[key])
	}
	return result
}

// LoadOptionSchemas reads the effective schemas for option validation and
// subprocess configuration. Operator-facing inspection uses masked copies.
func LoadOptionSchemas(cfg config.Config, name string) ([]*pb.PluginOptionSchema, error) {
	if err := validateName(name); err != nil {
		return nil, err
	}
	reg, err := LoadRegistry(cfg)
	if err != nil {
		return nil, err
	}
	state, err := LoadState(cfg)
	if err != nil {
		return nil, err
	}
	return knownSchemas(cfg, name, reg.Plugins[name], state.LastLoaded[name])
}

func knownSchemas(cfg config.Config, name string, installed InstalledPlugin, cached CachedLoadRecord) ([]*pb.PluginOptionSchema, error) {
	schemas := installed.OptionSchemas
	if err := errors.Join(validateSchemas(schemas), validateSchemas(cached.OptionSchemas)); err != nil {
		return nil, err
	}
	if cfg.PluginsDir != "" {
		sidecar, err := readPackageManifest(filepath.Join(cfg.PluginsDir, name+".manifest.yaml"))
		if err == nil {
			if sidecar.Metadata.Name != name {
				return nil, errors.New("sidecar name does not match plugin")
			}
			schemas = MergeSchemas(schemas, sidecar.schemas())
		} else if !errors.Is(err, errManifestNotFound) {
			return nil, err
		}
	}
	if installed.SHA256 != "" && cached.SHA256 != "" && installed.SHA256 != cached.SHA256 {
		// Old generation schemas may only preserve the secret classification.
		// They must not supply defaults or required options for a new package.
		var previousSecrets []*pb.PluginOptionSchema
		for _, current := range schemas {
			if slices.ContainsFunc(cached.OptionSchemas, func(old *pb.PluginOptionSchema) bool {
				return old.GetKey() == current.GetKey() && old.GetSecret()
			}) {
				previousSecrets = append(previousSecrets, &pb.PluginOptionSchema{Key: current.GetKey(), Secret: true})
			}
		}
		return MergeSchemas(previousSecrets, schemas), nil
	}
	return MergeSchemas(schemas, cached.OptionSchemas), nil
}

func SetOption(cfg config.Config, name, key, value string) error {
	if err := ValidateOptionKey(key); err != nil {
		return err
	}
	return withProfileState(cfg, name, func(state ProfileState) error {
		reg, err := LoadRegistry(cfg)
		if err != nil {
			return err
		}
		schemas, err := knownSchemas(cfg, name, reg.Plugins[name], state.LastLoaded[name])
		if err != nil {
			return err
		}
		idx := slices.IndexFunc(schemas, func(s *pb.PluginOptionSchema) bool { return s.GetKey() == key })
		schema := stringOption(key)
		if idx >= 0 {
			schema = schemas[idx]
		} else if len(schemas) > 0 {
			return fmt.Errorf("unknown plugin option %q", key)
		}
		if err := ValidateOptionValue(schema, value); err != nil {
			return err
		}
		store := credentials.NewStore(cfg.Profile, cfg.DataDir)
		id := credentialKey(name, key)
		if schema.GetSecret() {
			// Remove any legacy plaintext before persisting a newly secret value.
			if _, plain := state.Options[name][key]; plain {
				delete(state.Options[name], key)
				if err := writeJSON(statePath(cfg), 0o600, state); err != nil {
					return err
				}
			}
			return store.Set(id, value)
		}
		if _, err := store.Get(id); !errors.Is(err, credentials.ErrNotFound) {
			if err != nil {
				return err
			}
			return fmt.Errorf("unset existing secret option %q before storing it as plaintext", key)
		}
		if state.Options[name] == nil {
			state.Options[name] = make(map[string]string)
		}
		state.Options[name][key] = value
		return writeJSON(statePath(cfg), 0o600, state)
	})
}

func UnsetOption(cfg config.Config, name, key string) error {
	if err := ValidateOptionKey(key); err != nil {
		return err
	}
	return updateState(cfg, name, func(state *ProfileState) error {
		if err := credentials.NewStore(cfg.Profile, cfg.DataDir).Delete(credentialKey(name, key)); err != nil {
			return err
		}
		delete(state.Options[name], key)
		if len(state.Options[name]) == 0 {
			delete(state.Options, name)
		}
		return nil
	})
}

func credentialKey(name, key string) string { return "plugin:" + name + ":" + key }

func stringOption(key string) *pb.PluginOptionSchema {
	return &pb.PluginOptionSchema{Key: key, Type: pb.PluginOptionType_PLUGIN_OPTION_TYPE_STRING}
}

type resolvedOption struct {
	state *pb.PluginOptionState
	value string
}

func ResolveOptionStates(cfg config.Config, name string, schemas []*pb.PluginOptionSchema) ([]*pb.PluginOptionState, []error) {
	state, err := LoadState(cfg)
	if err != nil {
		return nil, []error{err}
	}
	return resolveOptionStates(cfg, state, name, schemas)
}

func resolveOptionStates(cfg config.Config, state ProfileState, name string, schemas []*pb.PluginOptionSchema) ([]*pb.PluginOptionState, []error) {
	resolved, errs := resolveOptions(cfg, state, name, schemas)
	out := make([]*pb.PluginOptionState, 0, len(resolved))
	for _, option := range resolved {
		out = append(out, option.state)
	}
	return out, errs
}

func ResolveSubprocessEnv(cfg config.Config, name string, schemas []*pb.PluginOptionSchema) (env, secrets []string, err error) {
	state, err := LoadState(cfg)
	if err != nil {
		return nil, nil, err
	}
	resolved, errs := resolveOptions(cfg, state, name, schemas)
	if len(errs) > 0 {
		return nil, nil, errors.Join(errs...)
	}
	for _, option := range resolved {
		if option.state.IsSet {
			env = append(env, "AGENTD_PLUGIN_OPT_"+strings.ToUpper(option.state.Key)+"="+option.value)
			if option.state.Secret {
				secrets = append(secrets, option.value)
			}
		}
	}
	return env, secrets, nil
}

func resolveOptions(cfg config.Config, state ProfileState, name string, schemas []*pb.PluginOptionSchema) ([]resolvedOption, []error) {
	if err := validateName(name); err != nil {
		return nil, []error{err}
	}
	options := state.Options[name]
	if len(schemas) == 0 {
		for _, key := range slices.Sorted(maps.Keys(options)) {
			schemas = append(schemas, stringOption(key))
		}
	}
	if err := validateSchemas(schemas); err != nil {
		return nil, []error{err}
	}
	store := credentials.NewStore(cfg.Profile, cfg.DataDir)
	var resolved []resolvedOption
	var errs []error
	for _, schema := range MergeSchemas(schemas) {
		key := schema.GetKey()
		status := &pb.PluginOptionState{Key: key, Type: schema.GetType(), Secret: schema.GetSecret(), Source: "unset"}
		var value string
		if status.Secret {
			var err error
			value, err = store.Get(credentialKey(name, key))
			if err == nil {
				status.IsSet, status.Source = true, "secret-store"
			} else if !errors.Is(err, credentials.ErrNotFound) {
				errs = append(errs, fmt.Errorf("read secret option %q: %w", key, err))
			}
		} else {
			if v, ok := options[key]; ok {
				value, status.IsSet, status.Source = v, true, "profile"
			} else if v := schema.GetDefaultValue(); v != "" {
				value, status.IsSet, status.Source = v, true, "default"
			}
			status.Value = value
		}
		if schema.GetRequired() && (!status.IsSet || value == "") {
			errs = append(errs, fmt.Errorf("required option %q is missing", key))
		} else if status.IsSet {
			if err := ValidateOptionValue(schema, value); err != nil {
				errs = append(errs, err)
			}
		}
		resolved = append(resolved, resolvedOption{state: status, value: value})
	}
	return resolved, errs
}
