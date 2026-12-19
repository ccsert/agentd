package codex

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	"agentd.dev/agentd/internal/runtimes"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	modelsCacheFileName     = "models_cache.json"
	maxModelsCacheBytes     = 4 << 20
	maxModelsCacheAge       = 5 * time.Minute
	maxPreviewModels        = 128
	maxPreviewIDLen         = 128
	maxPreviewDisplayLen    = 160
	maxPreviewEfforts       = 16
	maxPreviewEffortLen     = 32
	modelsCacheVisibilityOK = "list"
)

var codexVersionPattern = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(?:[-+][0-9A-Za-z.-]+)?$`)

type nativeModelsCache struct {
	ClientVersion string            `json:"client_version"`
	FetchedAt     string            `json:"fetched_at"`
	Models        []json.RawMessage `json:"models"`
}

type nativeModelEntry struct {
	Slug                     string          `json:"slug"`
	DisplayName              string          `json:"display_name"`
	Visibility               string          `json:"visibility"`
	ContextWindow            json.RawMessage `json:"context_window"`
	SupportedReasoningLevels []struct {
		Effort string `json:"effort"`
	} `json:"supported_reasoning_levels"`
}

// applyLocalModelPreview attaches a strictly read-only, bounded preview of
// publicly listable models from the current user's native Codex models_cache.json.
// Any missing, symlinked, stale, future, mismatched, or malformed cache is
// ignored silently so the descriptor remains MODEL_CATALOG_STATE_NOT_PROBED.
// It never claims authentication, default selection, or catalog completeness.
func applyLocalModelPreview(desc *pb.RuntimeDescriptor, now time.Time) {
	if desc == nil || !desc.GetInstalled() || desc.GetModelCatalogState() != pb.ModelCatalogState_MODEL_CATALOG_STATE_NOT_PROBED {
		return
	}
	cliVersion, ok := parseCodexCLIVersion(desc.GetVersion())
	if !ok {
		return
	}
	home, ok := resolveCodexPreviewHome()
	if !ok {
		return
	}
	raw, ok := readNativeModelsCache(home)
	if !ok {
		return
	}
	models := parseNativeModelPreview(raw, cliVersion, now)
	if len(models) == 0 {
		return
	}
	desc.Models = models
	runtimes.SetCatalog(desc, pb.ModelCatalogState_MODEL_CATALOG_STATE_PARTIAL, pb.ModelCatalogIssue_MODEL_CATALOG_ISSUE_UNSPECIFIED)
}

func parseCodexCLIVersion(raw string) (string, bool) {
	fields := strings.Fields(raw)
	var candidate string
	switch len(fields) {
	case 1:
		candidate = fields[0]
	case 2:
		if fields[0] != "codex-cli" && fields[0] != "codex" {
			return "", false
		}
		candidate = fields[1]
	default:
		return "", false
	}
	if !codexVersionPattern.MatchString(candidate) {
		return "", false
	}
	return candidate, true
}

func resolveCodexPreviewHome() (string, bool) {
	home, set := os.LookupEnv("CODEX_HOME")
	if !set || home == "" {
		userHome, err := os.UserHomeDir()
		if err != nil || userHome == "" || strings.ContainsRune(userHome, 0) || !filepath.IsAbs(userHome) {
			return "", false
		}
		home = filepath.Join(userHome, ".codex")
	} else if strings.ContainsRune(home, 0) || !filepath.IsAbs(home) {
		return "", false
	}
	return filepath.Clean(home), true
}

func readNativeModelsCache(codexHome string) ([]byte, bool) {
	homeInfo, err := os.Lstat(codexHome)
	if err != nil || homeInfo.Mode()&os.ModeSymlink != 0 || !homeInfo.IsDir() {
		return nil, false
	}
	root, err := os.OpenRoot(codexHome)
	if err != nil {
		return nil, false
	}
	defer func() { _ = root.Close() }()

	linfo, err := root.Lstat(modelsCacheFileName)
	if err != nil || linfo.Mode()&os.ModeSymlink != 0 || !linfo.Mode().IsRegular() {
		return nil, false
	}
	if linfo.Size() <= 0 || linfo.Size() > maxModelsCacheBytes {
		return nil, false
	}

	f, err := root.Open(modelsCacheFileName)
	if err != nil {
		return nil, false
	}
	defer func() { _ = f.Close() }()

	finfo, err := f.Stat()
	if err != nil || !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		return nil, false
	}
	if finfo.Size() <= 0 || finfo.Size() > maxModelsCacheBytes {
		return nil, false
	}

	raw, err := io.ReadAll(io.LimitReader(f, maxModelsCacheBytes+1))
	if err != nil || len(raw) == 0 || int64(len(raw)) > maxModelsCacheBytes {
		return nil, false
	}
	return raw, true
}

func parseNativeModelPreview(raw []byte, cliVersion string, now time.Time) []*pb.ModelDescriptor {
	var cache nativeModelsCache
	if err := json.Unmarshal(raw, &cache); err != nil {
		return nil
	}
	if cache.ClientVersion == "" || cache.ClientVersion != cliVersion || cache.Models == nil {
		return nil
	}
	fetchedAt, err := time.Parse(time.RFC3339Nano, cache.FetchedAt)
	if err != nil {
		return nil
	}
	age := now.Sub(fetchedAt)
	if age < 0 || age > maxModelsCacheAge {
		return nil
	}

	seen := make(map[string]bool)
	var models []*pb.ModelDescriptor
	for _, item := range cache.Models {
		if len(models) >= maxPreviewModels {
			break
		}
		model, ok := projectNativeModel(item)
		if !ok || seen[model.Id] {
			continue
		}
		seen[model.Id] = true
		models = append(models, model)
	}
	return models
}

func projectNativeModel(raw json.RawMessage) (*pb.ModelDescriptor, bool) {
	var entry nativeModelEntry
	if err := json.Unmarshal(raw, &entry); err != nil {
		return nil, false
	}
	if entry.Visibility != modelsCacheVisibilityOK {
		return nil, false
	}
	id := strings.TrimSpace(entry.Slug)
	if !validPreviewToken(id, maxPreviewIDLen) {
		return nil, false
	}
	displayName := strings.TrimSpace(entry.DisplayName)
	if len(displayName) > maxPreviewDisplayLen || strings.IndexFunc(displayName, unicode.IsControl) >= 0 {
		displayName = ""
	}
	var contextWindow int64
	if len(entry.ContextWindow) > 0 {
		var parsed int64
		if json.Unmarshal(entry.ContextWindow, &parsed) == nil && parsed > 0 {
			contextWindow = parsed
		}
	}
	var efforts []string
	for _, level := range entry.SupportedReasoningLevels {
		if len(efforts) >= maxPreviewEfforts {
			break
		}
		effort := strings.TrimSpace(level.Effort)
		if !validPreviewToken(effort, maxPreviewEffortLen) || slices.Contains(efforts, effort) {
			continue
		}
		efforts = append(efforts, effort)
	}
	return &pb.ModelDescriptor{
		Id:               id,
		DisplayName:      displayName,
		ReasoningEfforts: efforts,
		ContextWindow:    contextWindow,
	}, true
}

func validPreviewToken(value string, maxLen int) bool {
	if value == "" || len(value) > maxLen {
		return false
	}
	for _, r := range value {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return false
		}
	}
	return true
}
