package cli

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"unicode"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/proto"
)

type runReliabilityOptions struct {
	idleTimeout, toolIdleTimeout, interactionTimeout int32
	outputSchema                                     string
	strictOutputSchema                               bool
	skillBundles                                     []string
}

func (opts *runReliabilityOptions) bindRunReliability(cmd *cobra.Command) {
	f := cmd.Flags()
	f.Int32Var(&opts.idleTimeout, "idle-timeout", 0, "idle timeout in seconds (0 uses daemon policy)")
	f.Int32Var(&opts.toolIdleTimeout, "tool-idle-timeout", 0, "tool activity idle timeout in seconds (0 uses daemon policy)")
	f.Int32Var(&opts.interactionTimeout, "interaction-timeout", 0, "host interaction timeout in seconds (0 uses daemon policy)")
	f.StringVar(&opts.outputSchema, "output-schema", "", "output schema as inline JSON or @file")
	f.BoolVar(&opts.strictOutputSchema, "strict-output-schema", false, "fail the run if output schema validation fails")
	f.StringArrayVar(&opts.skillBundles, "skill-bundle", nil, "remote skill as name[@version]=url#sha256 (repeatable)")
}

func (opts runReliabilityOptions) applyRunReliability(cmd *cobra.Command, spec *agentdv1.RunSpec) error {
	for _, timeout := range []struct {
		flag    string
		seconds int32
	}{
		{"idle-timeout", opts.idleTimeout},
		{"tool-idle-timeout", opts.toolIdleTimeout},
		{"interaction-timeout", opts.interactionTimeout},
	} {
		if timeout.seconds < 0 {
			return fmt.Errorf("--%s must be non-negative", timeout.flag)
		}
	}
	spec.IdleTimeoutSeconds = opts.idleTimeout
	spec.ToolIdleTimeoutSeconds = opts.toolIdleTimeout
	spec.InteractionTimeoutSeconds = opts.interactionTimeout
	spec.StrictOutputSchema = opts.strictOutputSchema
	if cmd.Flags().Changed("output-schema") {
		schema, err := loadOutputSchema(opts.outputSchema)
		if err != nil {
			return err
		}
		spec.OutputSchemaJson = schema
	}
	if len(opts.skillBundles) == 0 {
		return nil
	}
	seen := make(map[string]*agentdv1.SkillSpec, len(spec.Skills)+len(opts.skillBundles))
	for _, skill := range spec.Skills {
		seen[skill.GetName()] = skill
	}
	for _, value := range opts.skillBundles {
		bundle, err := parseSkillBundle(value)
		if err != nil {
			return err
		}
		if previous, ok := seen[bundle.Name]; ok {
			if !proto.Equal(previous, bundle) {
				return fmt.Errorf("--skill-bundle: conflicting sources for skill %q", bundle.Name)
			}
			continue
		}
		seen[bundle.Name] = bundle
		spec.Skills = append(spec.Skills, bundle)
	}
	return nil
}

func loadOutputSchema(value string) (string, error) {
	if path, fromFile := strings.CutPrefix(value, "@"); fromFile {
		if path == "" {
			return "", errors.New("--output-schema: provide a file path after @")
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("read --output-schema: %w", err)
		}
		value = string(data)
	}
	if !json.Valid([]byte(value)) {
		return "", errors.New("--output-schema requires non-empty valid JSON")
	}
	return value, nil
}

func parseSkillBundle(value string) (*agentdv1.SkillSpec, error) {
	ref, transfer, ok := strings.Cut(value, "=")
	downloadURL, digest, hasDigest := strings.Cut(transfer, "#")
	if !ok || !hasDigest {
		return nil, errors.New("--skill-bundle requires name[@version]=url#sha256")
	}
	name, version, hasVersion := strings.Cut(ref, "@")
	if err := spi.ValidateSkillName(name); err != nil {
		return nil, fmt.Errorf("--skill-bundle: %w", err)
	}
	if hasVersion && (version == "" || strings.ContainsRune(version, '@') || strings.IndexFunc(version, unicode.IsSpace) >= 0) {
		return nil, errors.New("--skill-bundle requires a non-empty version without whitespace or @")
	}
	endpoint, err := url.Parse(downloadURL)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") {
		return nil, errors.New("--skill-bundle requires a valid HTTP(S) URL without user information")
	}
	decoded, err := hex.DecodeString(digest)
	if err != nil || len(decoded) != sha256.Size {
		return nil, errors.New("--skill-bundle requires a SHA-256 digest with 64 hexadecimal digits")
	}
	return &agentdv1.SkillSpec{
		Name: name, Version: version,
		BundleTransfer: &agentdv1.ArtifactTransferTarget{DownloadUrl: downloadURL, ExpectedSha256: strings.ToLower(digest)},
	}, nil
}
