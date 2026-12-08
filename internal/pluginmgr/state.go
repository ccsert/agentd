package pluginmgr

import (
	"errors"
	"path/filepath"
	"slices"
	"strings"

	"agentd.dev/agentd/internal/config"
	"agentd.dev/agentd/internal/credentials"
)

func LoadState(cfg config.Config) (ProfileState, error) {
	var state ProfileState
	if err := readJSON(statePath(cfg), &state); err != nil {
		return ProfileState{}, err
	}
	if state.Enabled == nil {
		state.Enabled = make(map[string]bool)
	}
	if state.Options == nil {
		state.Options = make(map[string]map[string]string)
	}
	if state.LastLoaded == nil {
		state.LastLoaded = make(map[string]CachedLoadRecord)
	}
	return state, nil
}

func statePath(cfg config.Config) string {
	if cfg.DataDir == "" {
		return ""
	}
	return filepath.Join(cfg.DataDir, "plugins-state.json")
}

func IsEnabled(state ProfileState, name string) bool {
	enabled, exists := state.Enabled[name]
	return !exists || enabled
}

func SetEnabled(cfg config.Config, name string, enabled bool) error {
	return updateState(cfg, name, func(state *ProfileState) error {
		state.Enabled[name] = enabled
		return nil
	})
}

func RecordLastLoaded(cfg config.Config, name string, rec CachedLoadRecord) error {
	if err := validateSchemas(rec.OptionSchemas); err != nil {
		return err
	}
	return updateState(cfg, name, func(state *ProfileState) error {
		// The load error may originate in a subprocess configured with secrets.
		if rec.LastError != "" {
			store := credentials.NewStore(cfg.Profile, cfg.DataDir)
			var secrets []string
			for _, schema := range MergeSchemas(state.LastLoaded[name].OptionSchemas, rec.OptionSchemas) {
				if !schema.GetSecret() {
					continue
				}
				value, err := store.Get(credentialKey(name, schema.GetKey()))
				if err != nil && !errors.Is(err, credentials.ErrNotFound) {
					return err
				}
				if value != "" {
					secrets = append(secrets, value)
				}
			}
			slices.SortFunc(secrets, func(a, b string) int { return len(b) - len(a) })
			for _, secret := range secrets {
				rec.LastError = strings.ReplaceAll(rec.LastError, secret, "[REDACTED]")
			}
		}
		state.LastLoaded[name] = rec
		return nil
	})
}

func updateState(cfg config.Config, name string, update func(*ProfileState) error) error {
	return withProfileState(cfg, name, func(state ProfileState) error {
		if err := update(&state); err != nil {
			return err
		}
		return writeJSON(statePath(cfg), 0o600, state)
	})
}

func withProfileState(cfg config.Config, name string, use func(ProfileState) error) error {
	if err := validateName(name); err != nil {
		return err
	}
	unlock, err := lockDirectory(cfg.DataDir, "plugins-state")
	if err != nil {
		return err
	}
	defer unlock()
	state, err := LoadState(cfg)
	if err != nil {
		return err
	}
	return use(state)
}

func validateName(name string) error {
	if !pluginName.MatchString(name) {
		return errors.New("expected an agentd-driver, agentd-workspace, or agentd-hook name with a valid slug")
	}
	return nil
}
