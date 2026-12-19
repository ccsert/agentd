package acp

import (
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestDSHListingPatchOnlyTargetsUnconfiguredBuiltins(t *testing.T) {
	const builtin = "- id: llm-deepseek\n  name: '@deepseek-ai/dsh-llm-deepseek-api-key'\n"
	const account = "- id: llm-deepseek-account\n  name: '@deepseek-ai/dsh-llm-deepseek-account'\n"
	for _, profile := range []string{
		"broken: [", "[]", builtin + builtin, builtin + "  disabled: true\n", builtin + "  config: {}\n",
		builtin + "  config: {modelsTimeoutMs: 1500}\n", builtin + "  config: {apiKeyEnv: PRIVATE}\n",
		builtin + "- name: cordis:group\n", "- id: llm-deepseek\n  name: local\n",
	} {
		if len(listingOverrides(dshProfileEntries([]byte(profile)))) != 0 {
			t.Fatalf("unsafe patch for %q", profile)
		}
	}
	for _, tt := range []struct {
		profile string
		want    int
	}{
		{account + builtin, 2},
		{account + builtin + "  config: {baseURL: custom}\n", 1},
	} {
		var patches []listingPatch
		if err := yaml.Unmarshal(listingOverrides(dshProfileEntries([]byte(tt.profile))), &patches); err != nil || len(patches) != tt.want {
			t.Fatalf("patch count %d, err %v", len(patches), err)
		}
		for i, p := range patches {
			if p.ID != []string{"llm-deepseek-account", "llm-deepseek"}[i] || p.Config.Timeout != 600 {
				t.Fatal(p)
			}
		}
	}
}
