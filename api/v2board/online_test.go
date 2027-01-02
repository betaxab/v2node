package panel

import (
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestOnlineSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   map[int]int
	}{
		{"normal", 200, `{"alive":{"7":2,"8":0}}`, map[int]int{7: 2, 8: 0}},
		{"empty", 200, `{"alive":{}}`, map[int]int{}},
		{"unavailable", 503, `{"alive":{}}`, nil},
		{"partial", 206, `{"alive":{"7":1}}`, nil},
		{"missing", 200, `{}`, nil},
		{"null", 200, `{"alive":null}`, nil},
		{"array", 200, `{"alive":[]}`, nil},
		{"null count", 200, `{"alive":{"7":null}}`, nil},
		{"negative", 200, `{"alive":{"7":-1}}`, nil},
		{"invalid uid", 200, `{"alive":{"0":1}}`, nil},
		{"duplicate", 200, `{"alive":{"7":1,"7":0}}`, nil},
		{"truncated", 200, `{"alive":{"7":1}`, nil},
		{"trailing", 200, `{"alive":{}}{}`, nil},
		{"invalid", 200, testToken, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.URL.Path != "/api/v1/server/UniProxy/alivelist" {
					t.Error("unexpected online list request")
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			}))
			defer s.Close()
			api := trafficClient(t, s.URL)
			got, err := api.GetUserAlive(t.Context())
			checkRedacted(t, err)
			if (err != nil) != (tc.want == nil) || (got == nil) != (tc.want == nil) || !maps.Equal(got, tc.want) {
				t.Fatalf("got=%v err=%v", got, err)
			}
		})
	}
}

func TestOnlineAcknowledgement(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		ok     bool
	}{
		{"confirmed", 200, `{"data":true}`, true},
		{"unavailable", 503, `{"data":true}`, false},
		{"empty", 204, "", false},
		{"rejected", 200, `{"data":false}`, false},
		{"string", 200, `{"data":"true"}`, false},
		{"missing", 200, `{}`, false},
		{"duplicate", 200, `{"data":true,"data":false}`, false},
		{"invalid", 200, testToken, false},
		{"oversize", 200, `{"data":true}` + strings.Repeat(" ", 4096), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil || r.Method != "POST" || r.URL.Path != "/api/v1/server/UniProxy/alive" || string(body) != `{"7":["192.0.2.1"]}` {
					t.Error("unexpected online report")
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			}))
			defer s.Close()
			api := trafficClient(t, s.URL)
			err := api.ReportNodeOnlineUsers(t.Context(), &map[int][]string{7: {"192.0.2.1"}})
			checkRedacted(t, err)
			if (err == nil) != tc.ok || errors.Is(err, ErrTrafficUnsent) {
				t.Fatalf("err=%v", err)
			}
		})
	}
}

func TestOnlineCancellation(t *testing.T) {
	api := trafficClient(t, "http://127.0.0.1")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	got, err := api.GetUserAlive(ctx)
	checkRedacted(t, err)
	if got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("got=%v err=%v", got, err)
	}
	err = api.ReportNodeOnlineUsers(ctx, &map[int][]string{7: {"192.0.2.1"}})
	checkRedacted(t, err)
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
