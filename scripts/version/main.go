package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

var semverRe = regexp.MustCompile(`^(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?$`)

type semver struct {
	Major int
	Minor int
	Patch int
	Pre   string
}

func parsePreOneSemver(raw string) (semver, error) {
	v := strings.TrimSpace(raw)
	m := semverRe.FindStringSubmatch(v)
	if m == nil {
		return semver{}, fmt.Errorf("invalid semantic version %q (expected 0.MINOR.PATCH[-prerelease])", raw)
	}
	major, _ := strconv.Atoi(m[1])
	minor, _ := strconv.Atoi(m[2])
	patch, _ := strconv.Atoi(m[3])
	if major != 0 {
		return semver{}, fmt.Errorf("refusing version %q: pre-1.0 freeze active (major must remain 0 until explicit human confirmation)", v)
	}
	return semver{Major: major, Minor: minor, Patch: patch, Pre: m[4]}, nil
}

func (s semver) String() string {
	base := fmt.Sprintf("%d.%d.%d", s.Major, s.Minor, s.Patch)
	if s.Pre != "" {
		return base + "-" + s.Pre
	}
	return base
}

func bumpVersion(current semver, part string) (semver, error) {
	switch strings.ToLower(strings.TrimSpace(part)) {
	case "patch":
		if current.Pre != "" {
			return semver{Major: 0, Minor: current.Minor, Patch: current.Patch}, nil
		}
		return semver{Major: 0, Minor: current.Minor, Patch: current.Patch + 1}, nil
	case "minor":
		return semver{Major: 0, Minor: current.Minor + 1, Patch: 0}, nil
	case "dev":
		nextMinor := current.Minor
		if current.Pre == "" {
			nextMinor++
		}
		return semver{Major: 0, Minor: nextMinor, Patch: 0, Pre: "dev"}, nil
	case "release":
		if current.Pre == "" {
			return current, nil
		}
		return semver{Major: 0, Minor: current.Minor, Patch: current.Patch}, nil
	case "major":
		return semver{}, errors.New("refusing major bump to 1.0.0: pre-1.0 freeze is enforced until explicit human confirmation")
	default:
		return semver{}, fmt.Errorf("unsupported bump part %q (use patch | minor | dev | release)", part)
	}
}

type manifestTarget struct {
	relPath string
	pattern *regexp.Regexp
	replace func(version string) string
}

var managedTargets = []manifestTarget{
	{
		relPath: "internal/version/version.go",
		pattern: regexp.MustCompile(`(?m)^(\s*Version\s*=\s*")([^"]+)(")$`),
		replace: func(v string) string { return "${1}" + v + "${3}" },
	},
	{
		relPath: "sdk/ts/package.json",
		pattern: regexp.MustCompile(`(?m)^(\s*"version":\s*")([^"]+)(",?)$`),
		replace: func(v string) string { return "${1}" + v + "${3}" },
	},
	{
		relPath: "sdk/java/pom.xml",
		pattern: regexp.MustCompile(`(<artifactId>agentd-sdk-java</artifactId>\s*<version>)([^<]+)(</version>)`),
		replace: func(v string) string { return "${1}" + v + "${3}" },
	},
	{
		relPath: "examples/java-direct-client/pom.xml",
		pattern: regexp.MustCompile(`(<artifactId>agentd-java-direct-client</artifactId>\s*<version>)([^<]+)(</version>)`),
		replace: func(v string) string { return "${1}" + v + "${3}" },
	},
	{
		relPath: "examples/java-direct-client/pom.xml",
		pattern: regexp.MustCompile(`(<artifactId>agentd-sdk-java</artifactId>\s*<version>)([^<]+)(</version>)`),
		replace: func(v string) string { return "${1}" + v + "${3}" },
	},
}

func readVersionFile(repoRoot string) (semver, error) {
	raw, err := os.ReadFile(filepath.Join(repoRoot, "VERSION"))
	if err != nil {
		return semver{}, fmt.Errorf("read VERSION: %w", err)
	}
	return parsePreOneSemver(string(raw))
}

func writeVersionFile(repoRoot string, v semver) error {
	return os.WriteFile(filepath.Join(repoRoot, "VERSION"), []byte(v.String()+"\n"), 0o644)
}

func checkManifests(repoRoot string, expected semver) error {
	want := expected.String()
	var errs []string
	for _, target := range managedTargets {
		full := filepath.Join(repoRoot, filepath.FromSlash(target.relPath))
		raw, err := os.ReadFile(full)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", target.relPath, err))
			continue
		}
		m := target.pattern.FindStringSubmatch(string(raw))
		if m == nil {
			errs = append(errs, fmt.Sprintf("%s: version marker not found", target.relPath))
			continue
		}
		if m[2] != want {
			errs = append(errs, fmt.Sprintf("%s: version %q does not match VERSION %q", target.relPath, m[2], want))
		}
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "\n"))
	}
	return nil
}

func syncManifests(repoRoot string, v semver) error {
	targetVer := v.String()
	for _, target := range managedTargets {
		full := filepath.Join(repoRoot, filepath.FromSlash(target.relPath))
		raw, err := os.ReadFile(full)
		if err != nil {
			return fmt.Errorf("read %s: %w", target.relPath, err)
		}
		text := string(raw)
		if !target.pattern.MatchString(text) {
			return fmt.Errorf("version marker not found in %s", target.relPath)
		}
		updated := target.pattern.ReplaceAllString(text, target.replace(targetVer))
		if updated != text {
			if err := os.WriteFile(full, []byte(updated), 0o644); err != nil {
				return fmt.Errorf("write %s: %w", target.relPath, err)
			}
		}
	}
	return nil
}

func run(repoRoot string, args []string) (string, error) {
	if len(args) == 0 {
		return "", errors.New("usage: version <check|sync|bump <patch|minor|dev|release>|set <0.x.y>>")
	}
	switch args[0] {
	case "check":
		v, err := readVersionFile(repoRoot)
		if err != nil {
			return "", err
		}
		if err := checkManifests(repoRoot, v); err != nil {
			return "", err
		}
		return fmt.Sprintf("version check ok: %s (pre-1.0 guard active)", v), nil
	case "sync":
		v, err := readVersionFile(repoRoot)
		if err != nil {
			return "", err
		}
		if err := syncManifests(repoRoot, v); err != nil {
			return "", err
		}
		return fmt.Sprintf("synced manifests to %s", v), nil
	case "bump":
		if len(args) < 2 {
			return "", errors.New("usage: version bump <patch|minor|dev|release>")
		}
		current, err := readVersionFile(repoRoot)
		if err != nil {
			return "", err
		}
		next, err := bumpVersion(current, args[1])
		if err != nil {
			return "", err
		}
		if err := writeVersionFile(repoRoot, next); err != nil {
			return "", err
		}
		if err := syncManifests(repoRoot, next); err != nil {
			return "", err
		}
		return fmt.Sprintf("bumped version: %s -> %s", current, next), nil
	case "set":
		if len(args) < 2 {
			return "", errors.New("usage: version set <0.x.y>")
		}
		next, err := parsePreOneSemver(args[1])
		if err != nil {
			return "", err
		}
		if err := writeVersionFile(repoRoot, next); err != nil {
			return "", err
		}
		if err := syncManifests(repoRoot, next); err != nil {
			return "", err
		}
		return fmt.Sprintf("set version to %s", next), nil
	default:
		return "", fmt.Errorf("unknown subcommand %q", args[0])
	}
}

func main() {
	cwd, err := os.Getwd()
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
	msg, err := run(cwd, os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(msg)
}
