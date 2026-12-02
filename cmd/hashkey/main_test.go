package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"
)

func TestHashKey(t *testing.T) {
	t.Run("hashes valid key with trailing CRLF", func(t *testing.T) {
		var out bytes.Buffer
		if err := hashKey(strings.NewReader("secret-key\r\n"), &out); err != nil {
			t.Fatalf("hashKey unexpected error: %v", err)
		}
		got := strings.TrimSpace(out.String())
		want := fmt.Sprintf("%x", sha256.Sum256([]byte("secret-key")))
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		if len(got) != 64 {
			t.Fatalf("expected 64 hex chars, got %d", len(got))
		}
	})

	t.Run("rejects empty input", func(t *testing.T) {
		var out bytes.Buffer
		if err := hashKey(strings.NewReader("\n"), &out); err == nil {
			t.Fatal("expected error for empty key")
		}
	})

	t.Run("rejects oversized input", func(t *testing.T) {
		var out bytes.Buffer
		if err := hashKey(strings.NewReader(strings.Repeat("a", 257)), &out); err == nil {
			t.Fatal("expected error for oversized key")
		}
	})
}
