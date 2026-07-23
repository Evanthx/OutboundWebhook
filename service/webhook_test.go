package service

import "testing"

func TestRateLimitKey(t *testing.T) {
	cases := []struct {
		name string
		req  WebhookRequest
		want string
	}{
		{"username", WebhookRequest{URL: "https://x.test/a", Username: "bob"}, "https://x.test/a|bob"},
		{"apikey", WebhookRequest{URL: "https://x.test/a", APIKey: "k1"}, "https://x.test/a|k1"},
		{"anon", WebhookRequest{URL: "https://x.test/a"}, "https://x.test/a|anon"},
		{"username beats apikey", WebhookRequest{URL: "u", Username: "bob", APIKey: "k1"}, "u|bob"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := RateLimitKey(c.req); got != c.want {
				t.Fatalf("RateLimitKey() = %q, want %q", got, c.want)
			}
		})
	}
}
