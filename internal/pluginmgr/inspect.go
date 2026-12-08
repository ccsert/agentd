package pluginmgr

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"agentd.dev/agentd/internal/config"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

var ErrPluginNotFound = errors.New("plugin not found")

// InspectAll reports filesystem and parsing failures separately from verification
// failures. It never runs a binary or treats cached metadata as a live instance.
func InspectAll(cfg config.Config) ([]Inspection, error, error) {
	reg, regErr := LoadRegistry(cfg)
	state, stateErr := LoadState(cfg)
	files, filesErr := readDir(cfg.PluginsDir)
	readErr := errors.Join(regErr, stateErr, filesErr)
	names := make(map[string]bool)
	for _, file := range files {
		if PluginKindFromName(file.Name()) != pb.PluginKind_PLUGIN_KIND_UNSPECIFIED {
			names[file.Name()] = true
		}
	}
	for name := range reg.Plugins {
		names[name] = true
	}
	for name := range cfg.PluginAllowlist {
		names[name] = true
	}
	for name := range state.LastLoaded {
		names[name] = true
	}
	var inspections []Inspection
	var verifyErr error
	for _, name := range slices.Sorted(maps.Keys(names)) {
		view, ioErr := inspectBinary(cfg, name, reg, state)
		inspections = append(inspections, view)
		readErr = errors.Join(readErr, ioErr)
		verifyErr = errors.Join(verifyErr, verificationError(view))
	}
	manifests, err := inspectManifests(cfg)
	return append(inspections, manifests...), errors.Join(readErr, err), verifyErr
}

func InspectOne(cfg config.Config, name string) (Inspection, error, error) {
	// Use per-plugin verification so a failed check on another binary never
	// becomes the requested plugin's verification status.
	if validateName(name) == nil {
		reg, regErr := LoadRegistry(cfg)
		state, stateErr := LoadState(cfg)
		if err := errors.Join(regErr, stateErr); err != nil {
			return Inspection{}, err, nil
		}
		_, installed := reg.Plugins[name]
		_, allowlisted := cfg.PluginAllowlist[name]
		_, cached := state.LastLoaded[name]
		var exists bool
		if cfg.PluginsDir != "" {
			_, err := os.Lstat(filepath.Join(cfg.PluginsDir, name))
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return Inspection{}, err, nil
			}
			exists = err == nil
		}
		if exists || installed || allowlisted || cached {
			view, err := inspectBinary(cfg, name, reg, state)
			return view, err, verificationError(view)
		}
	}
	manifests, err := inspectManifests(cfg)
	for _, manifest := range manifests {
		if manifest.Status.Name == name {
			return manifest, err, nil
		}
	}
	return Inspection{}, errors.Join(err, fmt.Errorf("%w: %q", ErrPluginNotFound, name)), nil
}

func inspectBinary(cfg config.Config, name string, reg Registry, state ProfileState) (Inspection, error) {
	status := &pb.PluginRuntimeStatus{
		Name: name, Kind: PluginKindFromName(name), Enabled: IsEnabled(state, name), Source: "manual",
	}
	view := Inspection{Status: status}
	if err := validateName(name); err != nil {
		view.VerifyErrors = append(view.VerifyErrors, err.Error())
		status.State = pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_FAILED
		return view, nil
	}
	var hashErr error
	if cfg.PluginsDir != "" {
		view.Path = filepath.Join(cfg.PluginsDir, name)
		status.Sha256, hashErr = hashBinary(view.Path)
	} else {
		hashErr = os.ErrNotExist
	}
	expected, listed := cfg.PluginAllowlist[name]
	status.AllowlistStatus = allowlistStatus(len(cfg.PluginAllowlist), expected, status.Sha256, listed)
	if errors.Is(hashErr, os.ErrNotExist) {
		view.VerifyErrors = append(view.VerifyErrors, "plugin binary is missing")
		hashErr = nil
	} else if hashErr != nil {
		hashErr = fmt.Errorf("hash plugin %q: %w", name, hashErr)
	}
	switch status.AllowlistStatus {
	case "empty-hash", "mismatch":
		view.VerifyErrors = append(view.VerifyErrors, status.AllowlistStatus)
	}

	installed, hasInstall := reg.Plugins[name]
	if hasInstall {
		status.InstalledVersion, status.Source = installed.Version, installed.Source
		installed.OptionSchemas = publicSchemas(installed.OptionSchemas)
		if installed.Previous != nil {
			previous := *installed.Previous
			previous.OptionSchemas = publicSchemas(previous.OptionSchemas)
			installed.Previous = &previous
		}
		view.Installed = &installed
		if status.Sha256 != "" && installed.SHA256 != status.Sha256 {
			view.VerifyErrors = append(view.VerifyErrors, "active binary differs from installed SHA-256")
		}
	}
	cached, hasCache := state.LastLoaded[name]
	if hasCache {
		status.ApiVersion, status.PluginVersion = cached.APIVersion, cached.PluginVersion
		status.Capabilities, status.LastError = cached.Capabilities, cached.LastError
		cached.OptionSchemas = publicSchemas(cached.OptionSchemas)
		view.LastLoaded = &cached
	}
	schemas, schemaErr := knownSchemas(cfg, name, reg.Plugins[name], state.LastLoaded[name])
	status.OptionSchemas = publicSchemas(schemas)
	if schemaErr == nil {
		var optionErrs []error
		status.Options, optionErrs = resolveOptionStates(cfg, state, name, schemas)
		for _, err := range optionErrs {
			view.VerifyErrors = append(view.VerifyErrors, err.Error())
		}
	} else {
		view.VerifyErrors = append(view.VerifyErrors, schemaErr.Error())
	}
	switch {
	case !status.Enabled:
		status.State = pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_DISABLED
	case hashErr != nil || len(view.VerifyErrors) > 0 || status.LastError != "":
		status.State = pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_FAILED
	case status.AllowlistStatus == "unlisted":
		status.State = pb.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_UNLISTED
	}
	return view, hashErr
}

func publicSchemas(schemas []*pb.PluginOptionSchema) []*pb.PluginOptionSchema {
	out := MergeSchemas(schemas)
	for _, schema := range out {
		if schema.Secret {
			schema.AllowedValues = nil
		}
	}
	return out
}

func allowlistStatus(entries int, expected, actual string, listed bool) string {
	switch {
	case listed && expected == "":
		return "empty-hash"
	case listed && !strings.EqualFold(expected, actual):
		return "mismatch"
	case listed:
		return "allowed"
	case entries > 0:
		return "unlisted"
	default:
		return "unrestricted"
	}
}

func verificationError(view Inspection) error {
	var errs []error
	for _, message := range view.VerifyErrors {
		errs = append(errs, fmt.Errorf("plugin %q: %s", view.Status.GetName(), message))
	}
	return errors.Join(errs...)
}

func inspectManifests(cfg config.Config) ([]Inspection, error) {
	hooks, hookErr := loadManifestDir(cfg.HooksDir, false, config.LoadHookManifests)
	runtimes, runtimeErr := loadManifestDir(cfg.RuntimesDir, true, config.LoadRuntimeManifests)
	var out []Inspection
	add := func(name, version string, kind pb.PluginKind) {
		out = append(out, Inspection{Status: &pb.PluginRuntimeStatus{
			Name: name, Kind: kind, ApiVersion: version, Source: "manifest", Enabled: true, AllowlistStatus: "unrestricted",
		}})
	}
	for _, hook := range hooks {
		add(hook.Metadata.ID, hook.APIVersion, pb.PluginKind_PLUGIN_KIND_HOOK_MANIFEST)
	}
	for _, runtime := range runtimes {
		if runtime.Spec.ProtocolFamily == "acp" {
			add(runtime.Metadata.ID, runtime.APIVersion, pb.PluginKind_PLUGIN_KIND_ACP_MANIFEST)
		}
	}
	return out, errors.Join(hookErr, runtimeErr)
}

func loadManifestDir[T any](dir string, foldExt bool, load func(string) ([]T, error)) ([]T, error) {
	files, err := readDir(dir)
	if err != nil || len(files) == 0 {
		return nil, err
	}
	for _, file := range files {
		ext := filepath.Ext(file.Name())
		if foldExt {
			ext = strings.ToLower(ext)
		}
		if !file.IsDir() && (ext == ".yaml" || ext == ".yml") && !file.Type().IsRegular() {
			return nil, fmt.Errorf("manifest %q must be a regular file", filepath.Join(dir, file.Name()))
		}
	}
	return load(dir)
}

func readDir(dir string) ([]os.DirEntry, error) {
	if dir == "" {
		return nil, nil
	}
	files, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return files, err
}
