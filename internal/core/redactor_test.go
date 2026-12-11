package core

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"testing"

	"agentd.dev/agentd/internal/spi"
	pb "agentd.dev/agentd/sdk/go/agentd/v1"
)

func TestRedactorBuiltinPatterns(t *testing.T) {
	for _, tc := range []struct{ name, value string }{
		{"AWS long-term", "AKIA0123456789ABCDEF"},
		{"AWS temporary", "ASIA0123456789ABCDEF"},
		{"Google", "AIza" + strings.Repeat("aZ9-_", 7)},
		{"Slack bot", "xoxb-012345-abcde"},
		{"Slack app", "xoxa-012345-abcde"},
		{"Slack workspace", "xoxp-012345-abcde"},
		{"Slack refresh", "xoxr-012345-abcde"},
		{"Slack session", "xoxs-012345-abcde"},
		{"Stripe live secret", "sk_live_0123456789abcdef"},
		{"Stripe test secret", "sk_test_0123456789abcdef"},
		{"Stripe live restricted", "rk_live_0123456789abcdef"},
		{"Stripe test restricted", "rk_test_0123456789abcdef"},
		{"GitLab", "glpat-0123456789-Abcdefgh_J"},
		{"Anthropic", "sk-ant-0123456789abcdef"},
		{"OpenAI", "sk-proj-0123456789abcdef"},
		{"GitHub", "ghp_0123456789abcdefghijkl"},
		{"Bearer", "bEaReR sample.token+/="},
		{"JWT", "eyJabcdefghij.0123456789.abcdefghij"},
		{"PEM", "-----BEGIN RSA PRIVATE KEY-----\nprivate bytes\n-----END RSA PRIVATE KEY-----"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r Redactor
			if got, changed := r.Scrub("value=(" + tc.value + ")"); !changed || got != "value=([REDACTED])" {
				t.Fatalf("Scrub = %q, %v", got, changed)
			}
		})
	}
	t.Run("ordinary output and near matches", func(t *testing.T) {
		const input = "Build status: AKIA123 AIza123 xoxc-012345-abcde sk_live_short glpat-123 XAKIA0123456789ABCDEF"
		if got, changed := NewRedactor().Scrub(input); changed || got != input {
			t.Fatalf("Scrub = %q, %v", got, changed)
		}
	})
}

func TestRedactorRegisterPattern(t *testing.T) {
	const value = "private_01234567"
	const placeholder = "{{secret:private_76543210}}"
	r := NewRedactor()
	if got, changed := r.Scrub(value); changed || got != value {
		t.Fatalf("before registration: Scrub = %q, %v", got, changed)
	}
	r.RegisterPattern(nil)
	r.RegisterPattern(regexp.MustCompile(`^|$`))
	re := regexp.MustCompile(`private_[0-9]{8}|private_[0-9]{8}-suffix`)
	r.RegisterPattern(re)
	re.Longest()
	if !r.RegisterNamedSecret(placeholder, "named-dynamic-secret") {
		t.Fatal("could not register named secret")
	}
	if got, changed := r.Scrub(value + "-suffix named-dynamic-secret"); !changed || got != "[REDACTED]-suffix "+placeholder {
		t.Fatalf("Scrub = %q, %v", got, changed)
	}
	if got, changed := r.Scrub(placeholder); changed || got != placeholder {
		t.Fatalf("repeated Scrub = %q, %v", got, changed)
	}
	r.RegisterPattern(regexp.MustCompile(`prefix\(AKIA0123456789ABCDEF\)suffix`))
	if got, changed := r.Scrub("prefix(AKIA0123456789ABCDEF)suffix"); !changed || got != redactedMarker {
		t.Fatalf("overlap Scrub = %q, %v", got, changed)
	}
}

func TestRedactorNestedJSON(t *testing.T) {
	const input = `{"nested":[{"key":"\u0041KIA0123456789ABCDEF"},{"key":"glpat-0123456789abcdefghijkl"}]}`
	event := &pb.SemanticEvent{ArgumentsJson: input}
	record := &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{SemanticEvent: event}}
	if err := NewRedactor().Process(t.Context(), record); err != nil || !record.GetRedacted() {
		t.Fatalf("Process = %v, redacted = %v", err, record.GetRedacted())
	}
	var got struct {
		Nested []struct{ Key string }
	}
	if err := json.Unmarshal([]byte(event.GetArgumentsJson()), &got); err != nil || len(got.Nested) != 2 {
		t.Fatalf("nested JSON = %q, %v", event.GetArgumentsJson(), err)
	}
	for _, item := range got.Nested {
		if item.Key != redactedMarker {
			t.Fatalf("nested key = %q", item.Key)
		}
	}
}

func TestRedactorConcurrentRegistration(t *testing.T) {
	r := NewRedactor("initial-exact-value")
	r.RegisterNamedSecret("{{secret:initial}}", "initial-named-value")
	r.RegisterPattern(regexp.MustCompile(`initial-pattern-[0-9]{2}`))

	const writers, registrations = 4, 20
	start := make(chan struct{})
	var workers sync.WaitGroup
	for worker := range writers {
		workers.Go(func() {
			<-start
			for i := range registrations {
				secret := fmt.Sprintf("generated-secret-%d-%02d", worker, i)
				r.RegisterSecret(secret)
				r.RegisterNamedSecret(fmt.Sprintf("{{secret:%d-%02d}}", worker, i), secret)
			}
		})
	}
	workers.Go(func() {
		<-start
		for range writers * registrations {
			const input = "initial-exact-value initial-named-value initial-pattern-12"
			const want = "[REDACTED] {{secret:initial}} [REDACTED]"
			if got, changed := r.Scrub(input); !changed || got != want {
				t.Errorf("concurrent Scrub = %q, %v", got, changed)
				return
			}
		}
	})
	close(start)
	workers.Wait()
	for worker := range writers {
		for i := range registrations {
			secret := fmt.Sprintf("generated-secret-%d-%02d", worker, i)
			want := fmt.Sprintf("{{secret:%d-%02d}}", worker, i)
			if got, changed := r.Scrub(secret); !changed || got != want {
				t.Fatalf("Scrub after registration = %q, %v", got, changed)
			}
		}
	}
}

func TestRedactRecordPasses(t *testing.T) {
	// Each pass exposes a new match, so the final text records the pass count.
	r := NewRedactor()
	r.RegisterPattern(regexp.MustCompile(`seed|x\[REDACTED\]|y\[REDACTED\]`))
	newRecord := func() *pb.RecordEnvelope {
		return &pb.RecordEnvelope{Payload: &pb.RecordEnvelope_SemanticEvent{
			SemanticEvent: &pb.SemanticEvent{Text: "yxseed"},
		}}
	}
	t.Run("one pass without hooks", func(t *testing.T) {
		k := &Kernel{}
		record := newRecord()
		k.redactRecord(t.Context(), r, record)
		if got := record.GetSemanticEvent().GetText(); got != "yx[REDACTED]" || !record.GetRedacted() {
			t.Fatalf("redacted text = %q, redacted = %v", got, record.GetRedacted())
		}
	})
	t.Run("two passes with hook", func(t *testing.T) {
		calls := 0
		k := &Kernel{hooks: []spi.RecordHook{recordTestHook(func(rec *pb.RecordEnvelope) {
			calls++
			if got := rec.GetSemanticEvent().GetText(); got != "yx[REDACTED]" || !rec.GetRedacted() {
				t.Errorf("hook received %q, redacted = %v", got, rec.GetRedacted())
			}
			rec.GetSemanticEvent().Text += " AKIA0123456789ABCDEF"
		})}}
		record := newRecord()
		k.redactRecord(t.Context(), r, record)
		if got := record.GetSemanticEvent().GetText(); got != "y[REDACTED] [REDACTED]" || calls != 1 {
			t.Fatalf("redacted text = %q after %d hook calls", got, calls)
		}
	})
}

type recordTestHook func(*pb.RecordEnvelope)

func (recordTestHook) Name() string { return "test.record" }

func (hook recordTestHook) Process(_ context.Context, record *pb.RecordEnvelope) error {
	hook(record)
	return nil
}

func BenchmarkRedactorScrub(b *testing.B) {
	const input = "Applied changes to the parser and ran the unit tests successfully."
	secrets := make([]string, 20)
	for i := range secrets {
		secrets[i] = fmt.Sprintf("dynamic-secret-value-%02d", i)
	}
	for _, tc := range []struct {
		name    string
		secrets []string
	}{
		{name: "NoDynamicSecrets"},
		{name: "TwentyDynamicSecrets", secrets: secrets},
	} {
		b.Run(tc.name, func(b *testing.B) {
			r := NewRedactor(tc.secrets...)
			b.ReportAllocs()
			for b.Loop() {
				r.Scrub(input)
			}
		})
	}
}
