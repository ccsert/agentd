package core

import (
	"context"
	"regexp"
	"slices"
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
	r.registerKnownSecret(trimmed)
}

func (r *Redactor) registerKnownSecret(secret string) {
	if secret == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Contains(r.secrets, secret) {
		r.secrets = append(r.secrets, secret)
		slices.SortStableFunc(r.secrets, func(a, b string) int { return len(b) - len(a) })
	}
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
	for _, value := range []*string{&env.ParentStreamId, &env.TurnId, &env.NativeSessionId, &env.SpanId} {
		changed = r.scrubText(value) || changed
	}
	for i := range env.AgentPath {
		changed = r.scrubText(&env.AgentPath[i]) || changed
	}
	if ce := env.GetControlEvent(); ce != nil {
		changed = r.scrubFailure(ce.GetFailure()) || changed
		changed = r.scrubText(&ce.InputId) || changed
		changed = r.scrubText(&ce.CommandId) || changed
		if caps := ce.GetCapabilities(); caps != nil {
			changed = r.scrubRecordLabels(&caps.RefusedOptions) || changed
		}
		changed = r.scrubActor(ce.GetSender()) || changed
		if req := ce.GetInteraction(); req != nil {
			changed = r.scrubText(&req.Prompt) || changed
			changed = r.scrubText(&req.RequestId) || changed
			for i := range req.Options {
				changed = r.scrubText(&req.Options[i]) || changed
			}
		}
		if msg, c := r.Scrub(ce.GetMessage()); c {
			ce.Message = msg
			changed = true
		}
	}
	if se := env.GetSemanticEvent(); se != nil {
		changed = r.scrubActor(se.GetSender()) || changed
		changed = r.scrubRecordLabels(&se.Attributes) || changed
		for _, value := range []*string{&se.ToolCallId, &se.ToolName, &se.ChildSessionId, &se.FilePath} {
			changed = r.scrubText(value) || changed
		}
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
		changed = r.scrubText(&nf.FrameType) || changed
		if raw, c := r.Scrub(nf.GetRawJson()); c {
			nf.RawJson = raw
			changed = true
		}
	}
	env.Redacted = changed
	return nil
}

func (r *Redactor) scrubRecordLabels(labels *map[string]string) bool {
	for key, value := range *labels {
		if _, changed := r.Scrub(key); changed {
			*labels = scrubLabels(r, *labels, false)
			return true
		}
		if _, changed := r.Scrub(value); changed {
			*labels = scrubLabels(r, *labels, false)
			return true
		}
	}
	return false
}

func (r *Redactor) scrubText(value *string) bool {
	out, changed := r.Scrub(*value)
	*value = out
	return changed
}

func (r *Redactor) scrubActor(actor *agentdv1.ActorRef) bool {
	if actor == nil {
		return false
	}
	changed := r.scrubText(&actor.DisplayName)
	changed = r.scrubText(&actor.ActorId) || changed
	changed = r.scrubText(&actor.Kind) || changed
	for key, value := range actor.Metadata {
		_, keyChanged := r.Scrub(key)
		_, valueChanged := r.Scrub(value)
		if keyChanged || valueChanged {
			actor.Metadata = scrubLabels(r, actor.Metadata, false)
			return true
		}
	}
	return changed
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

// ReplaceGlobalSecrets seeds future redactors with the new set. Existing runs
// keep every secret they have seen so a draining process can still emit output.
func (k *Kernel) ReplaceGlobalSecrets(secrets ...string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.globalSecrets = nil
	k.registerGlobalSecrets(secrets)
}

func (k *Kernel) RegisterGlobalSecrets(secrets ...string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.registerGlobalSecrets(secrets)
}

func (k *Kernel) registerGlobalSecrets(secrets []string) {
	for _, secret := range secrets {
		if _, exists := k.globalSecrets[secret]; exists || secret == "" {
			continue
		}
		if k.globalSecrets == nil {
			k.globalSecrets = make(map[string]struct{})
		}
		k.globalSecrets[secret] = struct{}{}
		for r := range k.startupRedactors {
			r.registerKnownSecret(secret)
		}
		for run := range k.pumps {
			run.redactor.registerKnownSecret(secret)
		}
	}
}

func (k *Kernel) seedRedactor() *Redactor {
	r := NewRedactor()
	k.addGlobalSecrets(r)
	return r
}

func (k *Kernel) addGlobalSecrets(r *Redactor) {
	for secret := range k.globalSecrets {
		// Configured secrets are known values, including short values or whitespace.
		r.registerKnownSecret(secret)
	}
}

func (k *Kernel) seedGlobalSecrets(r *Redactor) {
	k.mu.RLock()
	defer k.mu.RUnlock()
	k.addGlobalSecrets(r)
}

func (k *Kernel) newRedactor() *Redactor {
	k.mu.RLock()
	defer k.mu.RUnlock()
	return k.seedRedactor()
}

func (k *Kernel) trackStartupRedactor() *Redactor {
	k.mu.Lock()
	defer k.mu.Unlock()
	r := k.seedRedactor()
	if k.startupRedactors == nil {
		k.startupRedactors = make(map[*Redactor]struct{})
	}
	k.startupRedactors[r] = struct{}{}
	return r
}

func (k *Kernel) untrackStartupRedactor(r *Redactor) {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.startupRedactors, r)
}
