package api

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestSanitizeProviderMessage(t *testing.T) {
	cases := []struct {
		name, in string
		keep     []string
		drop     []string
	}{
		{"openai key", "Incorrect API key provided: sk-proj-AbC_12-x…abcd.", []string{"Incorrect API key provided"}, []string{"sk-proj", "abcd"}},
		{"bearer", "header Authorization: Bearer eyJhbGciOi.payload.sig rejected", []string{"rejected"}, []string{"eyJhbGciOi", "payload"}},
		{"hex", "token 0123456789abcdef0123456789abcdef is revoked", []string{"is revoked"}, []string{"0123456789abcdef"}},
		{"base64", "secret QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVo0NTY3ODk= leaked", []string{"leaked"}, []string{"QUJDREVGR0hJSktMTU5PUFFS"}},
		{"plain", "invalid role 'robot' in messages[0]", []string{"invalid role 'robot' in messages[0]"}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := sanitizeProviderMessage(c.in)
			for _, k := range c.keep {
				if !strings.Contains(got, k) {
					t.Fatalf("%q lost %q", got, k)
				}
			}
			for _, d := range c.drop {
				if strings.Contains(got, d) {
					t.Fatalf("%q still has %q", got, d)
				}
			}
		})
	}
}

func TestSanitizeProviderMessageCaps(t *testing.T) {
	got := sanitizeProviderMessage(strings.Repeat("é", 300)) // 600 bytes
	if len(got) > maxProviderMessage || !utf8.ValidString(got) {
		t.Fatalf("len %d valid %v", len(got), utf8.ValidString(got))
	}
}

func TestProviderMessageExtraction(t *testing.T) {
	for in, want := range map[string]string{
		`{"error":{"message":"bad role","type":"x"}}`: "bad role",
		`{"error":"bad role"}`:                        "bad role",
		`{"message":"bad role"}`:                      "bad role",
		"bad role":                                    "bad role",
		"":                                            "",
	} {
		if got := providerMessage(in); got != want {
			t.Fatalf("providerMessage(%q) = %q, want %q", in, got, want)
		}
	}
}
