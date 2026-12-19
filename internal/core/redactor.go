package core

import (
	"context"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"agentd.dev/agentd/internal/spi"
	agentdv1 "agentd.dev/agentd/sdk/go/agentd/v1"
)

const redactedMarker = "[REDACTED]"

// Redactor is the mandatory kernel-level RecordHook that scrubs dynamic run
// secrets and well-known token patterns before any event touches WAL or network.
type Redactor struct {
	mu   sync.Mutex
	snap atomic.Pointer[redactorSnapshot]
}

// Published snapshots and their contents are immutable.
type redactorSnapshot struct {
	secrets    []redactionEntry
	named      map[string]struct{}
	patterns   []*regexp.Regexp
	hasNamed   bool
	hasSecrets bool
}

var emptyRedactorSnapshot redactorSnapshot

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

type redactionEntry struct {
	secret      string
	replacement string
	shortAnswer bool
}

const placeholderPattern = `\{\{[a-zA-Z0-9:._-]{1,128}\}\}`

var (
	redactionPlaceholder = regexp.MustCompile(`^` + placeholderPattern + `$`)
	placeholderInText    = regexp.MustCompile(placeholderPattern)
)

// RegisterNamedSecret registers a value with its safe replacement.
func (r *Redactor) RegisterNamedSecret(placeholder, secret string) bool {
	if !redactionPlaceholder.MatchString(placeholder) || secret == "" || strings.Contains(placeholder, secret) {
		return false
	}
	r.registerRedaction(redactionEntry{secret: secret, replacement: placeholder})
	return true
}

func (r *Redactor) registerKnownSecret(secret string) {
	if secret != "" {
		r.registerRedaction(redactionEntry{secret: secret, replacement: redactedMarker})
	}
}

// A short answer (e.g. "1") can occur in a public interaction ID (e.g. "71:1").
// Scrub its occurrences in output without changing the ID used to close the request.
func (r *Redactor) registerInteractionAnswer(value string) {
	if value != "" {
		r.registerRedaction(redactionEntry{secret: value, replacement: redactedMarker, shortAnswer: len(value) < 8})
	}
}

func (r *Redactor) registerRedaction(entry redactionEntry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	next := *r.snapshot()
	index := slices.IndexFunc(next.secrets, func(existing redactionEntry) bool {
		return existing.secret == entry.secret
	})
	if index >= 0 {
		existing := next.secrets[index]
		if entry.replacement == redactedMarker && (!existing.shortAnswer || entry.shortAnswer) {
			return
		}
		if existing.replacement != redactedMarker && existing.replacement <= entry.replacement {
			return
		}
		next.secrets = slices.Clone(next.secrets)
		next.secrets[index] = entry
	} else {
		next.secrets = append(slices.Clip(next.secrets), entry)
	}
	sortRedactions(next.secrets)
	next.hasSecrets = true
	if entry.replacement != redactedMarker {
		next.named = make(map[string]struct{}, len(next.named)+1)
		for _, entry := range next.secrets {
			if entry.replacement != redactedMarker {
				next.named[entry.replacement] = struct{}{}
			}
		}
		next.hasNamed = true
	}
	r.snap.Store(&next)
}

func (r *Redactor) snapshot() *redactorSnapshot {
	if snapshot := r.snap.Load(); snapshot != nil {
		return snapshot
	}
	return &emptyRedactorSnapshot
}

func sortRedactions(entries []redactionEntry) {
	slices.SortFunc(entries, func(a, b redactionEntry) int {
		if len(a.secret) != len(b.secret) {
			return len(b.secret) - len(a.secret)
		}
		if a.replacement != b.replacement {
			return strings.Compare(a.replacement, b.replacement)
		}
		return strings.Compare(a.secret, b.secret)
	})
}

type redactionChunk struct {
	text     string
	replaced bool
}

// Scrub matches longest exact values first, then looks for unknown tokens.
func (r *Redactor) Scrub(input string) (string, bool) {
	return r.scrub(input, false)
}

func (r *Redactor) scrub(input string, interactionMetadata bool) (string, bool) {
	if input == "" {
		return "", false
	}
	snapshot := r.snapshot()
	text := input
	if snapshot.hasSecrets {
		chunks := []redactionChunk{{text: input}}
		for _, entry := range snapshot.secrets {
			if interactionMetadata && entry.shortAnswer {
				continue
			}
			chunks = replaceExact(chunks, entry, snapshot.named)
		}
		if len(chunks) > 1 {
			var out strings.Builder
			for _, chunk := range chunks {
				out.WriteString(chunk.text)
			}
			text = out.String()
		}
	}
	redacted := snapshot.scrubPatterns(text)
	return redacted, redacted != input
}

func namedSpans(text string, named map[string]struct{}) [][]int {
	if len(named) == 0 || !strings.Contains(text, "{{") {
		return nil
	}
	return slices.DeleteFunc(placeholderInText.FindAllStringIndex(text, -1), func(span []int) bool {
		_, registered := named[text[span[0]:span[1]]]
		return !registered
	})
}

// Keep recognized replacements intact on a second scrub. A match covering
// the whole placeholder or spanning its boundaries is still redacted.
func insideNamedSpan(spans [][]int, start, end int) bool {
	i := sort.Search(len(spans), func(i int) bool { return spans[i][1] > start })
	if i == len(spans) {
		return false
	}
	from, to := spans[i][0], spans[i][1]
	return from <= start && end <= to && (from != start || end != to)
}

func replaceExact(chunks []redactionChunk, entry redactionEntry, named map[string]struct{}) []redactionChunk {
	var result []redactionChunk
	for i, chunk := range chunks {
		if !chunk.replaced && strings.Contains(chunk.text, entry.secret) {
			spans := namedSpans(chunk.text, named)
			start := 0
			for pos := 0; pos < len(chunk.text); {
				offset := strings.Index(chunk.text[pos:], entry.secret)
				if offset == -1 {
					break
				}
				from := pos + offset
				pos = from + len(entry.secret)
				if insideNamedSpan(spans, from, pos) {
					pos = from + 1
					continue
				}
				if result == nil {
					result = append(make([]redactionChunk, 0, len(chunks)+2), chunks[:i]...)
				}
				result = append(result, redactionChunk{text: chunk.text[start:from]}, redactionChunk{text: entry.replacement, replaced: true})
				start = pos
			}
			chunk.text = chunk.text[start:]
		}
		if result != nil {
			result = append(result, chunk)
		}
	}
	if result == nil {
		return chunks
	}
	return result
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
			for i := range caps.SupportedApprovalModes {
				changed = r.scrubText(&caps.SupportedApprovalModes[i]) || changed
			}
		}
		changed = r.scrubActor(ce.GetSender()) || changed
		if req := ce.GetInteraction(); req != nil {
			changed = r.scrubText(&req.Prompt) || changed
			changed = r.scrubInteractionMetadata(&req.RequestId) || changed
			// A registered value or custom pattern must not erase the host-only marker.
			if req.Kind != spi.InteractionKindSecret {
				changed = r.scrubInteractionMetadata(&req.Kind) || changed
			}
			changed = r.scrubInteractionMetadata(&req.TimeoutAction) || changed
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
		changed = r.scrubTurnModel(se.GetTurnModel()) || changed
		changed = r.scrubRecordLabels(&se.Attributes) || changed
		for _, value := range []*string{&se.ToolCallId, &se.ToolName, &se.ChildSessionId, &se.FilePath} {
			changed = r.scrubText(value) || changed
		}
		if t, c := r.Scrub(se.GetText()); c {
			se.Text = t
			changed = true
		}
		if args, c := r.scrubJSON(se.GetArgumentsJson()); c {
			se.ArgumentsJson = args
			changed = true
		}
		if res, c := r.scrubJSON(se.GetResultJson()); c {
			se.ResultJson = res
			changed = true
		}
	}
	if nf := env.GetNativeFrame(); nf != nil {
		changed = r.scrubText(&nf.FrameType) || changed
		if raw, c := r.scrubJSON(nf.GetRawJson()); c {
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

func (r *Redactor) scrubInteractionMetadata(value *string) bool {
	out, changed := r.scrub(*value, true)
	*value = out
	return changed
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
	var changed bool
	for _, field := range []*string{&failure.Message, &failure.Evidence, &failure.UpstreamRequestId, &failure.ErrorType} {
		changed = r.scrubText(field) || changed
	}
	return r.scrubRecordLabels(&failure.Details) || changed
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
