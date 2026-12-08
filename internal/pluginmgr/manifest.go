package pluginmgr

import (
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"runtime"
	"strings"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
	"go.yaml.in/yaml/v3"
)

const packageManifestName = "plugin-manifest.yaml"

var (
	errManifestNotFound = errors.New("plugin package manifest not found")
	versionTag          = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._+-]{0,95}$`)
)

func readPackageManifest(filename string) (PackageManifest, error) {
	var manifest PackageManifest
	file, err := openRegular(filename)
	if errors.Is(err, os.ErrNotExist) {
		return manifest, fmt.Errorf("%w: %s", errManifestNotFound, filename)
	}
	if err != nil {
		return manifest, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return manifest, err
	}
	if info.Size() > 1<<20 {
		return manifest, errors.New("plugin manifest exceeds size limit")
	}
	decoder := yaml.NewDecoder(io.LimitReader(file, (1<<20)+1))
	decoder.KnownFields(true)
	if err := decoder.Decode(&manifest); err != nil {
		// YAML errors may contain user-provided scalar values.
		return manifest, errors.New("invalid plugin package manifest YAML")
	}
	var trailing yaml.Node
	if err := decoder.Decode(&trailing); err != io.EOF {
		return manifest, errors.New("expected exactly one plugin package manifest")
	}
	return manifest, manifest.validate()
}

func (m PackageManifest) validate() error {
	if m.APIVersion != "agentd.dev/v1" || m.Kind != "PluginPackage" {
		return errors.New("expected apiVersion agentd.dev/v1 and kind PluginPackage")
	}
	if err := validateName(m.Metadata.Name); err != nil {
		return err
	}
	if m.Metadata.Version != "" && !validVersion(m.Metadata.Version) {
		return errors.New("invalid plugin version tag")
	}
	want := strings.TrimPrefix(PluginKindFromName(m.Metadata.Name).String(), "PLUGIN_KIND_")
	if m.Metadata.Kind != "" && !strings.EqualFold(m.Metadata.Kind, want) {
		return errors.New("plugin manifest kind does not match its name")
	}
	if m.Metadata.Platform != "" && m.Metadata.Platform != hostPlatform() {
		return fmt.Errorf("plugin package platform does not match %s", hostPlatform())
	}
	return validateSchemas(m.schemas())
}

func (m PackageManifest) schemas() []*pb.PluginOptionSchema {
	var schemas []*pb.PluginOptionSchema
	for _, option := range m.Spec.OptionSchemas {
		kind := strings.ToUpper(option.Type)
		if !strings.HasPrefix(kind, "PLUGIN_OPTION_TYPE_") {
			kind = "PLUGIN_OPTION_TYPE_" + kind
		}
		schemas = append(schemas, &pb.PluginOptionSchema{
			Key: option.Key, Type: pb.PluginOptionType(pb.PluginOptionType_value[kind]),
			Description: option.Description, DefaultValue: option.DefaultValue,
			Required: option.Required, Secret: option.Secret, AllowedValues: option.AllowedValues,
		})
	}
	return schemas
}

func hostPlatform() string { return runtime.GOOS + "/" + runtime.GOARCH }

func validVersion(version string) bool {
	return versionTag.MatchString(version) && !strings.Contains(version, "..") && !strings.HasSuffix(version, ".")
}
