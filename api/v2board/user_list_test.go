package panel

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/vmihailenco/msgpack/v5"
	"github.com/wyx2685/v2node/conf"
)

func TestFetchUserList(t *testing.T) {
	pack := func(value any) string {
		b, err := msgpack.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	const empty = `{"users":[]}`
	const full = `{"users":[{"id":7,"uuid":"one","speed_limit":10,"device_limit":2}]}`
	const mp = "application/x-msgpack"
	u := UserInfo{Id: 7, Uuid: "one", SpeedLimit: 10, DeviceLimit: 2}
	mpEmpty := pack(map[string]any{"users": []UserInfo{}})
	mpFull := pack(map[string]any{"users": []UserInfo{u}, "extra": true})
	for _, tc := range []struct {
		name, contentType, body string
		status                  int
		want                    string
	}{
		{"unchanged", "", "", 304, "unchanged"},
		{"json", "", full, 200, "full"},
		{"json empty", "", empty, 200, "empty"},
		{"msgpack", mp, mpFull, 200, "full"},
		{"msgpack empty", mp, mpEmpty, 200, "empty"},
		{"http failure", "", empty, 503, "error"},
		{"partial", mp, mpEmpty, 206, "error"},
		{"missing", "", "{}", 200, "error"},
		{"null", "", `{"users":null}`, 200, "error"},
		{"nested", "", `{"data":{"users":[]}}`, 200, "error"},
		{"truncated", "", empty[:len(empty)-1], 200, "error"},
		{"trailing", "", empty + "{}", 200, "error"},
		{"duplicate field", "", `{"users":[],"users":[]}`, 200, "error"},
		{"missing identity", "", `{"users":[{}]}`, 200, "error"},
		{"duplicate uuid", "", `{"users":[{"id":1,"uuid":"a"},{"id":2,"uuid":"a"}]}`, 200, "error"},
		{"msgpack missing", mp, pack(map[string]int{}), 200, "error"},
		{"msgpack null", mp, pack(map[string]any{"users": nil}), 200, "error"},
		{"msgpack truncated", mp, mpEmpty[:len(mpEmpty)-1], 200, "error"},
		{"msgpack trailing", mp, mpEmpty + mpEmpty, 200, "error"},
		{"msgpack duplicate field", mp, "\x82\xa5users\x90\xa5users\x90", 200, "error"},
		{"msgpack array root", mp, pack([]any{[]UserInfo{}}), 200, "error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("If-None-Match") != `"old"` {
					t.Error("missing applied ETag")
				}
				w.Header().Set("ETag", `"next"`)
				w.Header().Set("Content-Type", tc.contentType)
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer s.Close()
			api, err := New(&conf.NodeConfig{APIHost: s.URL})
			if err != nil {
				t.Fatal(err)
			}
			list, err := api.FetchUserList(t.Context(), `"old"`)
			if tc.want == "error" {
				if err == nil || list != nil {
					t.Fatalf("invalid response accepted: %+v", list)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == "unchanged" {
				if list != nil {
					t.Fatalf("304 returned %+v", list)
				}
				return
			}
			if list == nil || list.ETag != `"next"` || list.Users == nil {
				t.Fatalf("bad list: %+v", list)
			}
			if tc.want == "empty" && len(list.Users) != 0 || tc.want == "full" && (len(list.Users) != 1 || list.Users[0] != u) {
				t.Fatalf("users: %+v", list.Users)
			}
		})
	}
}
