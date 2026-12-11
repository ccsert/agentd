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
			if wildmatchSegment(rule.basename, entry.Name()) {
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
			if wildmatchSegment(pattern[0], segment) {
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

// wildmatchSegment matches a single path segment using Git's byte-oriented
// wildmatch rules: '*', '?', backslash escapes, character classes with both
// '[!...]' and '[^...]' negation, leading literal ']', ranges, and POSIX classes.
func wildmatchSegment(pattern, text string) bool {
	pi, ti := 0, 0
	starP, starT := -1, -1
	for ti < len(text) {
		if pi < len(pattern) {
			switch pattern[pi] {
			case '*':
				for pi < len(pattern) && pattern[pi] == '*' {
					pi++
				}
				starP, starT = pi, ti
				continue
			case '?':
				pi++
				ti++
				continue
			case '\\':
				if pi+1 >= len(pattern) {
					return false
				}
				if pattern[pi+1] == text[ti] {
					pi += 2
					ti++
					continue
				}
			case '[':
				nextP, matched, ok := matchShadowCharClass(pattern, pi, text[ti])
				if !ok {
					return false
				}
				if matched {
					pi = nextP
					ti++
					continue
				}
			default:
				if pattern[pi] == text[ti] {
					pi++
					ti++
					continue
				}
			}
		}
		if starP < 0 {
			return false
		}
		starT++
		ti = starT
		pi = starP
	}
	for pi < len(pattern) && pattern[pi] == '*' {
		pi++
	}
	return pi == len(pattern)
}

func matchShadowCharClass(pattern string, start int, target byte) (next int, matched bool, ok bool) {
	i := start + 1
	if i >= len(pattern) {
		return 0, false, false
	}
	negate := false
	if pattern[i] == '!' || pattern[i] == '^' {
		negate = true
		i++
	}
	first := true
	hit := false
	for i < len(pattern) {
		if pattern[i] == ']' && !first {
			return i + 1, hit != negate, true
		}
		first = false
		if strings.HasPrefix(pattern[i:], "[:") {
			if end := strings.Index(pattern[i+2:], ":]"); end >= 0 {
				className := pattern[i+2 : i+2+end]
				if classMatched, valid := matchPOSIXClass(className, target); valid {
					hit = hit || classMatched
					i += end + 4
					continue
				}
				return 0, false, false
			}
		}
		lo, nextI, valid := readShadowClassByte(pattern, i)
		if !valid {
			return 0, false, false
		}
		i = nextI
		if i+1 < len(pattern) && pattern[i] == '-' && pattern[i+1] != ']' {
			hi, afterHi, valid := readShadowClassByte(pattern, i+1)
			if !valid {
				return 0, false, false
			}
			i = afterHi
			if lo <= target && target <= hi {
				hit = true
			}
			continue
		}
		if lo == target {
			hit = true
		}
	}
	return 0, false, false
}

func readShadowClassByte(pattern string, i int) (byte, int, bool) {
	if i >= len(pattern) {
		return 0, i, false
	}
	if pattern[i] == '\\' {
		if i+1 >= len(pattern) {
			return 0, i, false
		}
		return pattern[i+1], i + 2, true
	}
	return pattern[i], i + 1, true
}

func matchPOSIXClass(name string, b byte) (bool, bool) {
	switch name {
	case "alnum":
		return (b >= '0' && b <= '9') || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z'), true
	case "alpha":
		return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z'), true
	case "blank":
		return b == ' ' || b == '\t', true
	case "cntrl":
		return b <= 0x1f || b == 0x7f, true
	case "digit":
		return b >= '0' && b <= '9', true
	case "graph":
		return b > 0x20 && b <= 0x7e, true
	case "lower":
		return b >= 'a' && b <= 'z', true
	case "print":
		return b >= 0x20 && b <= 0x7e, true
	case "punct":
		return (b >= 0x21 && b <= 0x2f) || (b >= 0x3a && b <= 0x40) || (b >= 0x5b && b <= 0x60) || (b >= 0x7b && b <= 0x7e), true
	case "space":
		return b == ' ' || b == '\t' || b == '\n' || b == '\v' || b == '\f' || b == '\r', true
	case "upper":
		return b >= 'A' && b <= 'Z', true
	case "xdigit":
		return (b >= '0' && b <= '9') || (b >= 'A' && b <= 'F') || (b >= 'a' && b <= 'f'), true
	default:
		return false, false
	}
}
