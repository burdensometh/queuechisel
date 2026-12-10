package wire

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func qcDrainRequestWith(t *testing.T, body string, target string) *http.Request {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, target, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	return req
}

func TestDecodeDrainRequestShapes(t *testing.T) {
	now := time.Now()
	cases := []struct {
		name    string
		body    string
		target  string
		wantMin time.Duration // deadline must be at least now+wantMin-ish
		linger  time.Duration
	}{
		{name: "default", body: `{}`, target: "/drain", wantMin: 4 * time.Second, linger: 500 * time.Millisecond},
		{name: "deadline_ms", body: `{"deadline_ms":2500}`, target: "/drain", wantMin: 2400 * time.Millisecond, linger: 500 * time.Millisecond},
		{name: "drain_ms alias", body: `{"drain_ms":1500,"linger_ms":0}`, target: "/drain", wantMin: 1400 * time.Millisecond, linger: 0},
		{name: "duration string", body: `{"deadline":"2s","linger":"120ms"}`, target: "/drain", wantMin: 1900 * time.Millisecond, linger: 120 * time.Millisecond},
		{name: "numeric string", body: `{"timeout":"3000"}`, target: "/drain", wantMin: 2900 * time.Millisecond, linger: 500 * time.Millisecond},
		{name: "query override", body: `{}`, target: "/drain?deadline_ms=700&linger_ms=40", wantMin: 600 * time.Millisecond, linger: 40 * time.Millisecond},
		{name: "rfc3339", body: `{"deadline":"` + now.Add(5*time.Second).Format(time.RFC3339Nano) + `"}`, target: "/drain", wantMin: 4900 * time.Millisecond, linger: 500 * time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			options, err := decodeDrainRequest(qcDrainRequestWith(t, tc.body, tc.target))
			if err != nil {
				t.Fatal(err)
			}
			d := time.Until(options.Deadline)
			if d < tc.wantMin || d > tc.wantMin+2*time.Second {
				t.Fatalf("deadline horizon %v outside [%v, %v]", d, tc.wantMin, tc.wantMin+2*time.Second)
			}
			if options.Linger != tc.linger {
				t.Fatalf("linger=%v want %v", options.Linger, tc.linger)
			}
		})
	}
}

func TestDecodeDrainRequestRejectsBadBody(t *testing.T) {
	for _, body := range []string{`not json`, `{"deadline":"soon"}`, `{"linger_ms":-1}`} {
		req := qcDrainRequestWith(t, body, "/drain")
		if _, err := decodeDrainRequest(req); err == nil {
			t.Fatalf("expected error for body %q", body)
		}
	}
}
