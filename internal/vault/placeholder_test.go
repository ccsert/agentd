package vault

import (
	"slices"
	"strings"
	"testing"
)

func TestKnownTokenizationAndReveal(t *testing.T) {
	cfg := testConfig(t)
	for name, value := range map[string]string{"short": "abcdef", "long": "bcdefghi", "tiny": "small", "multiline": testPEM, "duplicate": "bcdefghi"} {
		mustSet(t, cfg, SetRequest{Name: name, Value: value})
	}
	unknown, bad := FormatPlaceholder("unknown"), FormatPlaceholder("../bad")
	input := "abcdefghi abcdef small " + testPEM + " " + unknown + " " + bad
	want := "a" + FormatPlaceholder("duplicate") + " " + FormatPlaceholder("short") + " small " + FormatPlaceholder("multiline") + " " + unknown + " " + bad
	out, refs, added, err := TokenizeText(cfg, input, false)
	if err != nil || out != want || len(added) != 0 || !slices.Equal(refs, []string{"duplicate", "multiline", "short", "unknown"}) {
		t.Fatalf("known tokenization: refs %v, added %v, error %v", refs, added, err)
	}
	revealed, count, err := RevealText(cfg, out+" "+FormatPlaceholder("short"))
	if err != nil || count != 4 || revealed != input+" abcdef" {
		t.Fatalf("text reveal: count %d, err %v", count, err)
	}
	if got, count, err := RevealText(cfg, "nothing here"); got != "nothing here" || count != 0 || err != nil {
		t.Fatalf("plain reveal: %q, count %d, err %v", got, count, err)
	}
	if got := ExtractReferences(FormatPlaceholder("good") + FormatPlaceholder("good") + FormatPlaceholder("UPPER") + FormatPlaceholder("a_1-z")); !slices.Equal(got, []string{"a_1-z", "good"}) {
		t.Fatalf("references = %v", got)
	}
}

func TestAutoTokenizationPatternsAndIdempotency(t *testing.T) {
	cfg := testConfig(t)
	const sk = "sk-1234567890abcdefghijkl"
	const github = "ghp_abcdefghijklmnopqrstuvwx"
	const jwt = "eyJ0123456789AB.1234567890ab.QWERTYUIOP12"
	const bearer = "abcdefghijklmnop+/=="
	raw := strings.Join([]string{sk, github, jwt, testPEM, "Bearer " + bearer, "bearer " + sk, "Bearer short", "Bearer " + FormatPlaceholder("missing")}, " ")
	out, refs, added, err := TokenizeText(cfg, raw, true)
	if err != nil || len(added) != 5 || len(refs) != 6 || !slices.Contains(refs, "missing") || !slices.IsSorted(added) {
		t.Fatalf("new aliases: %v, all aliases: %v, err: %v", added, refs, err)
	}
	for _, value := range []string{sk, github, jwt, "private fixture bytes", bearer} {
		if strings.Contains(out, value) {
			t.Fatal("raw secret remains in tokenized text")
		}
	}
	if !strings.Contains(out, "Bearer "+PlaceholderPrefix+"auto_") || !strings.Contains(out, "Bearer short") {
		t.Fatal("bearer prefix or short token was modified")
	}
	for _, alias := range added {
		meta, err := GetMeta(cfg, alias)
		if err != nil || len(alias) != len("auto_")+10 || !strings.HasPrefix(alias, "auto_") || meta.EnvVar != "VAULT_"+strings.ToUpper(alias) ||
			!slices.Equal(meta.Tags, []string{"auto-detected"}) || meta.Version != 1 {
			t.Fatalf("auto metadata: %+v, %v", meta, err)
		}
	}
	for _, again := range []string{out, raw} {
		got, repeated, added, err := TokenizeText(cfg, again, true)
		if err != nil || got != out || !slices.Equal(refs, repeated) || len(added) != 0 {
			t.Fatalf("tokenization was not idempotent: refs %v, new %v, err %v", repeated, added, err)
		}
	}
	if got, count, err := RevealText(cfg, out); err != nil || count != 6 || got != raw {
		t.Fatalf("auto reveal did not round-trip: count %d, err %v", count, err)
	}
	_, _, other, err := TokenizeText(testConfig(t), sk, true)
	if err != nil || len(other) != 1 || slices.Contains(added, other[0]) {
		t.Fatalf("auto aliases not salted per profile: %v, %v", other, err)
	}
}

func TestAutoTokenizationKeepsExistingRuleOnAliasCollision(t *testing.T) {
	cfg := testConfig(t)
	const token = "sk-abcdefghijklmnopqrstuvwx"
	_, _, added, err := TokenizeText(cfg, token, true)
	if err != nil || len(added) != 1 {
		t.Fatalf("no initial alias: %v", err)
	}
	if _, err := Rotate(cfg, added[0], "operator-set-value"); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := TokenizeText(cfg, token, true); err == nil {
		t.Fatal("collision should return an error")
	}
	if _, value, err := Reveal(cfg, added[0]); err != nil || value != "operator-set-value" {
		t.Fatalf("collision overwrote the entry: %v", err)
	}
}
