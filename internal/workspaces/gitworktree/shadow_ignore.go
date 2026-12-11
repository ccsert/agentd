package gitworktree

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
)

// Generic names such as build, dist and target can contain project sources.
const shadowExcludes = "node_modules/\n.venv/\nvenv/\n__pycache__/\n.pytest_cache/\n.mypy_cache/\n.next/\n.nuxt/\n.cache/\n.DS_Store\n"

var shadowDefaultRules = parseShadowIgnore(shadowExcludes)

func writeShadowExcludes(ctx context.Context, repo string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir := filepath.Join(repo, "info")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "exclude"), []byte(shadowExcludes), 0600)
}

type shadowIgnoreRule struct {
	basename string
	segments []string
	negate   bool
	dirOnly  bool
}

type shadowIgnoreScope struct {
	prefix string
	rules  []shadowIgnoreRule
}

type shadowIgnores struct {
	scopes        []shadowIgnoreScope
	ignoredPrefix string
}

func (s *shadowIgnores) enterIgnored(dir string) {
	if s.ignoredPrefix == "" {
		s.ignoredPrefix = dir + "/"
	}
}

func (s *shadowIgnores) matches(name string, entry fs.DirEntry) bool {
	if s.ignoredPrefix != "" {
		if strings.HasPrefix(name, s.ignoredPrefix) {
			return true
		}
		s.ignoredPrefix = ""
	}
	for len(s.scopes) != 0 {
		last := &s.scopes[len(s.scopes)-1]
		if strings.HasPrefix(name, last.prefix) {
			break
		}
		s.scopes = s.scopes[:len(s.scopes)-1]
	}
	for i := len(s.scopes) - 1; i >= 0; i-- {
		scope := s.scopes[i]
		if ignored, matched := matchShadowRules(scope.rules, name[len(scope.prefix):], entry); matched {
			return ignored
		}
	}
	ignored, _ := matchShadowRules(shadowDefaultRules, name, entry)
	return ignored
}

func (s *shadowIgnores) load(ctx context.Context, root *os.Root, dir string) error {
	name := path.Join(dir, ".gitignore")
	info, err := root.Lstat(filepath.FromSlash(name))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return nil
	}
	data, opened, err := readShadowFile(ctx, root, name)
	if err != nil {
		return err
	}
	if !os.SameFile(info, opened) {
		return fmt.Errorf("shadow ignore file changed while opening %q", name)
	}
	prefix := ""
	if dir != "." {
		prefix = dir + "/"
	}
	if rules := parseShadowIgnore(string(data)); len(rules) != 0 {
		s.scopes = append(s.scopes, shadowIgnoreScope{prefix: prefix, rules: rules})
	}
	return nil
}

func parseShadowIgnore(text string) []shadowIgnoreRule {
	var rules []shadowIgnoreRule
	for line := range strings.SplitSeq(strings.TrimPrefix(text, "\ufeff"), "\n") {
		line = trimShadowIgnoreSpaces(strings.TrimSuffix(line, "\r"))
		if line == "" || line[0] == '#' {
			continue
		}
		pattern, negate := strings.CutPrefix(line, "!")
		dirOnly := strings.HasSuffix(pattern, "/")
		pattern = strings.TrimSuffix(pattern, "/")
		if pattern == "" {
			continue
		}
		rule := shadowIgnoreRule{negate: negate, dirOnly: dirOnly}
		if strings.Contains(pattern, "/") {
			rule.segments = strings.Split(strings.TrimPrefix(pattern, "/"), "/")
		} else {
			rule.basename = pattern
		}
		rules = append(rules, rule)
	}
	return rules
}

func trimShadowIgnoreSpaces(line string) string {
	for strings.HasSuffix(line, " ") {
		end := len(line) - 1
		start := end
		for start > 0 && line[start-1] == '\\' {
			start--
		}
		if (end-start)%2 != 0 {
			break
		}
		line = line[:end]
	}
	return line
}

func matchShadowRules(rules []shadowIgnoreRule, relative string, entry fs.DirEntry) (ignored, matched bool) {
	for i := len(rules) - 1; i >= 0; i-- {
		rule := rules[i]
		if rule.dirOnly && !entry.IsDir() {
			continue
		}
		if rule.basename != "" {
			if ok, _ := path.Match(rule.basename, entry.Name()); ok {
				return !rule.negate, true
			}
		} else if matchShadowGlob(rule.segments, relative) {
			return !rule.negate, true
		}
	}
	return false, false
}

// Match a directory-relative path. Only a whole "**" segment can cross
// slashes. Remember the latest such segment to retry it with one more
// directory when a later segment fails.
func matchShadowGlob(pattern []string, name string) bool {
	var retryPattern []string
	var retryName string
	for name != "" {
		if len(pattern) != 0 {
			if pattern[0] == "**" {
				if len(pattern) == 1 {
					return true
				}
				pattern = pattern[1:]
				retryPattern, retryName = pattern, name
				continue
			}
			segment, rest, _ := strings.Cut(name, "/")
			if ok, _ := path.Match(pattern[0], segment); ok {
				pattern, name = pattern[1:], rest
				if name != "" || len(pattern) == 0 {
					continue
				}
			}
		}
		if retryName == "" {
			return false
		}
		_, retryName, _ = strings.Cut(retryName, "/")
		if retryName == "" {
			return false
		}
		pattern, name = retryPattern, retryName
	}
	return len(pattern) == 0
}
