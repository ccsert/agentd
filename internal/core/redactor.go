package core

import (
	"context"
	"regexp"
	"strings"
	"sync"

	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

const redactedMarker = "[REDACTED]"

var secretPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\bBearer\s+[A-Za-z0-9\-._~+/]+=*`),
	regexp.MustCompile(`\bdfg_[0-9a-fA-F]+_[A-Za-z0-9\-._~]+`),
	regexp.MustCompile(`\bsk-[A-Za-z0-9\-_]{16,}\b`),
	regexp.MustCompile(`\bgh[pousr]_[A-Za-z0-9]{20,}\b`),
	regexp.MustCompile(`\beyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\b`),
	regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----`),
}

// Redactor is the mandatory kernel-level RecordHook that scrubs dynamic run
// secrets and well-known token patterns before any event touches WAL or network.
type Redactor struct {
	mu      sync.RWMutex
	secrets []string
}

func NewRedactor(dynamicSecrets ...string) *Redactor {
	r := &Redactor{}
	for _, s := range dynamicSecrets {
		r.RegisterSecret(s)
	}
	return r
}

func (r *Redactor) Name() string { return "kernel.redactor" }

// RegisterSecret registers an exact runtime secret value to be scrubbed.
func (r *Redactor) RegisterSecret(secret string) {
	trimmed := strings.TrimSpace(secret)
	if len(trimmed) < 8 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.secrets = append(r.secrets, trimmed)
}

// Scrub replaces exact secrets and pattern matches in plain strings.
func (r *Redactor) Scrub(input string) (string, bool) {
	if input == "" {
		return "", false
	}
	out := input
	changed := false

	r.mu.RLock()
	secrets := append([]string(nil), r.secrets...)
	r.mu.RUnlock()

	for _, sec := range secrets {
		if strings.Contains(out, sec) {
			out = strings.ReplaceAll(out, sec, redactedMarker)
			changed = true
		}
	}
	for _, pat := range secretPatterns {
		if pat.MatchString(out) {
			out = pat.ReplaceAllString(out, redactedMarker)
			changed = true
		}
	}
	return out, changed
}

// Process implements spi.RecordHook, scrubbing all text/JSON fields of a RecordEnvelope.
func (r *Redactor) Process(_ context.Context, env *agentdv1.RecordEnvelope) error {
	if env == nil {
		return nil
	}
	changed := env.GetRedacted()
	if ce := env.GetControlEvent(); ce != nil {
		changed = r.scrubFailure(ce.GetFailure()) || changed
		if msg, c := r.Scrub(ce.GetMessage()); c {
			ce.Message = msg
			changed = true
		}
	}
	if se := env.GetSemanticEvent(); se != nil {
		if t, c := r.Scrub(se.GetText()); c {
			se.Text = t
			changed = true
		}
		if args, c := r.Scrub(se.GetArgumentsJson()); c {
			se.ArgumentsJson = args
			changed = true
		}
		if res, c := r.Scrub(se.GetResultJson()); c {
			se.ResultJson = res
			changed = true
		}
	}
	if nf := env.GetNativeFrame(); nf != nil {
		if raw, c := r.Scrub(nf.GetRawJson()); c {
			nf.RawJson = raw
			changed = true
		}
	}
	env.Redacted = changed
	return nil
}

func (r *Redactor) scrubFailure(failure *agentdv1.FailureDetail) bool {
	if failure == nil {
		return false
	}
	message, msgChanged := r.Scrub(failure.GetMessage())
	evidence, evidenceChanged := r.Scrub(failure.GetEvidence())
	failure.Message, failure.Evidence = message, evidence
	changed := msgChanged || evidenceChanged
	for key, value := range failure.GetDetails() {
		if scrubbed, redacted := r.Scrub(value); redacted {
			failure.Details[key] = scrubbed
			changed = true
		}
	}
	return changed
}
