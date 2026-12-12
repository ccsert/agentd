package core

import (
	"io/fs"
	"regexp"
	"strings"
	"unicode/utf8"

	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

const (
	maxWorkspacePatchPreview = 32 << 10
	// Allow room for complete credentials across the preview boundary. Never
	// redact a partial provider response, even if it fits the output budget.
	maxWorkspacePatchInput = 8 * maxWorkspacePatchPreview
)

var patchCredentialAssignment = regexp.MustCompile(`(?i)(?:password|passwd|secret|token|api[_-]?key|access[_-]?key|authorization)["']?[ \t]*[:=].*`)

func workspacePatchPreview(diff *pb.GetRunDiffResponse, r *Redactor) (string, bool) {
	raw := diff.GetPatch()
	if diff.GetPatchTruncated() || len(raw) > maxWorkspacePatchInput || !utf8.ValidString(raw) || strings.ContainsRune(raw, 0) {
		return "", true
	}
	if raw == "" {
		return "", false
	}
	// Check both sides of additions/deletions, including paths omitted from
	// diff_stats. Dropping the whole patch also covers renames and context lines.
	if len(diff.GetFiles()) == 0 {
		return "", true
	}
	for _, file := range diff.GetFiles() {
		if sensitivePatchPath(file.GetPath()) {
			return "", true
		}
	}
	clean := scrub(r, raw)
	if strings.Contains(clean, "PRIVATE KEY-----") {
		return "", true
	}
	clean = patchCredentialAssignment.ReplaceAllString(clean, redactedMarker)
	preview := payloadPrefix(clean, maxWorkspacePatchPreview, false)
	return preview, len(preview) < len(clean)
}

func sensitivePatchPath(path string) bool {
	path = strings.ToLower(strings.ReplaceAll(path, "\\", "/"))
	if !fs.ValidPath(path) || path == "." || strings.ContainsAny(path, ":\r\n\t") {
		return true
	}
	for part := range strings.SplitSeq(path, "/") {
		switch part {
		case ".ssh", ".aws", ".kube", ".gnupg", ".docker", ".netrc", ".npmrc", ".pypirc", ".git-credentials", "kubeconfig":
			return true
		}
		for _, prefix := range []string{".env", "id_rsa", "id_dsa", "id_ed25519", "id_ecdsa", "credential", "secret", ".secret", "service-account", "service_account"} {
			if strings.HasPrefix(part, prefix) {
				return true
			}
		}
	}
	for _, suffix := range []string{".pem", ".key", ".p12", ".pfx", ".jks", ".keystore", ".env", ".tfstate", ".kdbx", ".ppk"} {
		if strings.HasSuffix(path, suffix) {
			return true
		}
	}
	return false
}
