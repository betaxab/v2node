package panel

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wyx2685/v2node/conf"
)

const testToken = "test-secret+&"

func trafficClient(t *testing.T, host string) *Client {
	t.Helper()
	retries := 2
	c, err := New(&conf.NodeConfig{APIHost: host, Key: testToken, NodeID: 11, RetryCount: &retries})
	if err != nil {
		t.Fatal(err)
	}
	if c.client.RetryCount != retries || c.traffic.RetryCount != 0 {
		t.Fatal("traffic retry settings must be independent")
	}
	return c
}

func TestTrafficConfirmation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		ok     bool
	}{
		{"accepted", 200, `{"data":true}`, true},
		{"false", 200, `{"data":false}`, false},
		{"string", 200, `{"data":"true"}`, false},
		{"missing", 200, `{}`, false},
		{"duplicate", 200, `{"data":false,"data":true}`, false},
		{"trailing", 200, `{"data":true}{}`, false},
		{"html", 200, "<html>" + testToken, false},
		{"oversize", 200, `{"data":true}` + strings.Repeat(" ", 4096), false},
		{"empty", 204, "", false},
		{"redirect", 307, "", false},
		{"server_error", 500, `{"data":true}`, false},
		{"unavailable", 503, testToken, false},
		{"lost_response", 0, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				b, err := io.ReadAll(r.Body)
				q := r.URL.Query()
				if err != nil || string(b) != `{"7":[80,1920]}` || r.Method != "POST" || r.URL.Path != "/api/v1/server/UniProxy/push" ||
					q.Get("node_id") != "11" || q.Get("node_type") != "v2node" || q.Get("token") != testToken {
					t.Error("unexpected traffic request")
				}
				if tc.status == 0 {
					panic(http.ErrAbortHandler)
				}
				if tc.status == 307 {
					w.Header().Set("Location", "/repeat")
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			}))
			defer server.Close()
			c := trafficClient(t, server.URL)
			err := c.ReportUserTraffic(t.Context(), []UserTraffic{{UID: 7, Upload: 80, Download: 1920}})
			if (err == nil) != tc.ok || errors.Is(err, ErrTrafficUnsent) || requests.Load() != 1 {
				t.Fatalf("requests=%d err=%v", requests.Load(), err)
			}
			checkRedacted(t, err)
		})
	}
}

func checkRedacted(t *testing.T, err error) {
	t.Helper()
	if err != nil && (strings.Contains(err.Error(), "test-secret") || strings.Contains(err.Error(), "token=")) {
		t.Fatal("panel credentials in error")
	}
}

func TestTrafficFailureBeforeSend(t *testing.T) {
	c := trafficClient(t, "http://127.0.0.1")
	tr := c.traffic.GetClient().Transport.(*http.Transport)
	var dials atomic.Int32
	tr.DialContext = func(context.Context, string, string) (net.Conn, error) {
		dials.Add(1)
		return nil, errors.New(testToken)
	}
	rows := []UserTraffic{{UID: 7, Upload: 80}}
	err := c.ReportUserTraffic(t.Context(), rows)
	if !errors.Is(err, ErrTrafficUnsent) || dials.Load() != 1 {
		t.Fatalf("dials=%d err=%v", dials.Load(), err)
	}
	checkRedacted(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err = c.ReportUserTraffic(ctx, rows)
	if !errors.Is(err, ErrTrafficUnsent) || !errors.Is(err, context.Canceled) || dials.Load() != 1 {
		t.Fatalf("unexpected cancellation: %v", err)
	}
	_, err = c.GetNodeInfo(t.Context())
	if err == nil || dials.Load() != 4 {
		t.Fatalf("normal client dials=%d err=%v", dials.Load(), err)
	}
	checkRedacted(t, err)
}

func TestTrafficTimeoutAfterSend(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer server.Close()
	c := trafficClient(t, server.URL)
	c.traffic.SetTimeout(250 * time.Millisecond)
	err := c.ReportUserTraffic(t.Context(), []UserTraffic{{UID: 7, Download: 100}})
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrTrafficUnsent) || requests.Load() != 1 {
		t.Fatalf("requests=%d err=%v", requests.Load(), err)
	}
	checkRedacted(t, err)
}

func TestTrafficCancellationAfterSendHTTP2(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var requests atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Error("expected HTTP/2")
		}
		io.Copy(io.Discard, r.Body)
		requests.Add(1)
		cancel()
		<-r.Context().Done()
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	c := trafficClient(t, server.URL)
	c.traffic.GetClient().Transport = server.Client().Transport
	err := c.ReportUserTraffic(ctx, []UserTraffic{{UID: 7, Upload: 1}})
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrTrafficUnsent) || requests.Load() != 1 {
		t.Fatalf("requests=%d err=%v", requests.Load(), err)
	}
	checkRedacted(t, err)
}
