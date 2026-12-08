package spi

import (
	"slices"
	"testing"
)

func TestParseRepoCredentials(t *testing.T) {
	t.Run("raw token defaults username to git", func(t *testing.T) {
		got, err := ParseRepoCredentials("tok_ephemeral_123\n")
		if err != nil {
			t.Fatalf("ParseRepoCredentials: %v", err)
		}
		if got.Username != "git" || got.Password != "tok_ephemeral_123" {
			t.Fatalf("unexpected creds: %+v", got)
		}
		if !slices.Equal(got.Secrets(), []string{"tok_ephemeral_123"}) {
			t.Fatalf("unexpected secrets: %v", got.Secrets())
		}
	})

	t.Run("json payload", func(t *testing.T) {
		got, err := ParseRepoCredentials(`{"username":"x-access-token","password":"secret-pass","ca_bundle_pem":"-----BEGIN CERTIFICATE-----\nabc\n-----END CERTIFICATE-----"}`)
		if err != nil {
			t.Fatalf("ParseRepoCredentials: %v", err)
		}
		if got.Username != "x-access-token" || got.Password != "secret-pass" || got.CABundlePEM == "" {
			t.Fatalf("unexpected creds: %+v", got)
		}
	})

	t.Run("pem ssh key", func(t *testing.T) {
		pem := "-----BEGIN OPENSSH PRIVATE KEY-----\nabc\n-----END OPENSSH PRIVATE KEY-----\n"
		got, err := ParseRepoCredentials(pem)
		if err != nil {
			t.Fatalf("ParseRepoCredentials: %v", err)
		}
		if got.SSHPrivateKey != pem || len(got.Secrets()) != 1 {
			t.Fatalf("unexpected creds: %+v", got)
		}
	})

	t.Run("empty rejected", func(t *testing.T) {
		if _, err := ParseRepoCredentials("   "); err == nil {
			t.Fatal("expected error for empty payload")
		}
		if _, err := ParseRepoCredentials(`{}`); err == nil {
			t.Fatal("expected error for empty JSON")
		}
	})
}
