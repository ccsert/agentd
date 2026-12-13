package releaseupgrade

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"

	"golang.org/x/mod/semver"
)

type buildIdentity struct {
	Version string `json:"version"`
	Commit  string `json:"commit"`
}

var commitID = regexp.MustCompile("^[a-f0-9]{7,40}$")

func (b buildIdentity) validate(expected buildIdentity) error {
	v := "v" + b.Version
	if !semver.IsValid(v) || semver.Major(v) != "v0" || semver.Canonical(v) != strings.TrimSuffix(v, semver.Build(v)) {
		return fmt.Errorf("invalid version %q", b.Version)
	}
	if expected.Version != "" && b.Version != expected.Version {
		return fmt.Errorf("version %q, expected %q", b.Version, expected.Version)
	}
	if !commitID.MatchString(b.Commit) || (expected.Commit != "" && (len(expected.Commit) != 40 || !commitID.MatchString(expected.Commit) || !strings.HasPrefix(expected.Commit, b.Commit))) {
		return fmt.Errorf("unexpected build commit %q (expected %q)", b.Commit, expected.Commit)
	}
	return nil
}

func validateUpgrade(old, new buildIdentity) error {
	from, to := "v"+old.Version, "v"+new.Version
	if semver.Prerelease(from) != "" || semver.Compare(from, to) >= 0 {
		return fmt.Errorf("expected upgrade from a previous stable release, got %s to %s", from, to)
	}
	return nil
}

func (p releaseProfile) verifyBuilds(t *testing.T, baseline, candidate string) (string, string) {
	t.Helper()
	inspect := func(binary, role string) buildIdentity {
		data := p.mustCall(t, binary, "--json", "version")
		var actual buildIdentity
		if err := json.Unmarshal(data, &actual); err != nil {
			t.Fatal(err)
		}
		expected := buildIdentity{Version: os.Getenv("AGENTD_" + role + "_VERSION"), Commit: os.Getenv("AGENTD_" + role + "_COMMIT")}
		if err := actual.validate(expected); err != nil {
			t.Fatalf("%s: %v", role, err)
		}
		t.Logf("%s: %s @ %s", role, actual.Version, actual.Commit)
		return actual
	}
	old, new := inspect(baseline, "BASELINE"), inspect(candidate, "CANDIDATE")
	if err := validateUpgrade(old, new); err != nil {
		t.Fatal(err)
	}
	return old.Version, new.Version
}

func TestBinaryIdentity(t *testing.T) {
	ref := buildIdentity{"0.19.0", strings.Repeat("a", 40)}
	short := buildIdentity{"0.19.0", "aaaaaaa"}
	if err := short.validate(ref); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []buildIdentity{{"0.19.0", "none"}, {"0.19.0", "aaa"}, {"0.19.0", "aaaaaab"}, {"0.18.2", "aaaaaaa"}} {
		if bad.validate(ref) == nil {
			t.Errorf("accepted wrong archive: %v", bad)
		}
	}
	for _, bad := range []string{"0.1", "1.0.0", "dev", "0.19.0-01"} {
		if (buildIdentity{bad, ref.Commit}).validate(buildIdentity{}) == nil {
			t.Errorf("accepted bad version %s", bad)
		}
	}
	next := buildIdentity{"0.20.0-dev", strings.Repeat("b", 40)}
	if err := validateUpgrade(ref, next); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{{"0.19.0", "0.19.0"}, {"0.19.0", "0.9.0"}, {"0.19.0", "0.19.0-rc.1"}, {"0.18.0-dev", "0.19.0"}} {
		if validateUpgrade(buildIdentity{Version: pair[0]}, buildIdentity{Version: pair[1]}) == nil {
			t.Errorf("accepted %v", pair)
		}
	}
}
