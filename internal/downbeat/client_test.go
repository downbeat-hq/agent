package downbeat

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

const testKey = "Yc4uQ0n2vS8eR5wK1mZtAQ"

// Every way a ping can fail: none may show the ping's key.
func TestErrorsHoldNoPingKey(t *testing.T) {
	serve := func(h http.HandlerFunc) string {
		srv := httptest.NewServer(h)
		t.Cleanup(srv.Close)
		return srv.URL
	}
	answer := func(status int) string {
		return serve(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "Cannot POST "+r.URL.String(), status)
		})
	}
	tlsSrv := httptest.NewUnstartedServer(http.NotFoundHandler())
	tlsSrv.Config.ErrorLog = log.New(io.Discard, "", 0)
	tlsSrv.StartTLS()
	t.Cleanup(tlsSrv.Close)
	block := make(chan struct{})
	t.Cleanup(func() { close(block) })

	cases := map[string]string{
		"refused connection": "http://127.0.0.1:1",
		"unknown name":       "http://no-such-host.invalid",
		"bad scheme":         "nothing://example.com",
		"bad port":           "http://127.0.0.1:port",
		"control character":  "http://127.0.0.1:1/\x7f",
		"untrusted TLS":      tlsSrv.URL,
		"plain HTTP to TLS":  strings.Replace(tlsSrv.URL, "https", "http", 1),
		"connection closed": serve(func(w http.ResponseWriter, _ *http.Request) {
			c, _, _ := w.(http.Hijacker).Hijack()
			c.Close()
		}),
		"not HTTP": serve(func(w http.ResponseWriter, r *http.Request) {
			c, _, _ := w.(http.Hijacker).Hijack()
			_, _ = io.WriteString(c, r.URL.Path+"\r\n\r\n")
			c.Close()
		}),
		"no answer": serve(func(_ http.ResponseWriter, r *http.Request) {
			select {
			case <-block:
			case <-r.Context().Done():
			}
		}),
		"redirect loop": serve(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, r.URL.String(), http.StatusTemporaryRedirect)
		}),
		"redirect with the key inside": serve(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "http://127.0.0.1:1/login?next="+r.URL.Path, http.StatusFound)
		}),
		"long page": serve(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, strings.Repeat("x", 280)+r.URL.Path, http.StatusBadGateway)
		}),
		"400": answer(400), "403": answer(403), "404": answer(404), "429": answer(429), "500": answer(500), "503": answer(503),
	}
	for name, base := range cases {
		for _, path := range []string{"/ping/", "/"} {
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			err := (&Client{}).Send(ctx, Ping{URL: base + path + testKey, Kind: Fail, RunID: "r"})
			cancel()
			if err == nil {
				t.Errorf("%s: no error", name)
			} else if strings.Contains(err.Error(), testKey[:8]) {
				t.Errorf("%s: %v", name, err)
			}
		}
	}
	// A stopped agent, and the kind of error is still known.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := (&Client{}).Send(ctx, Ping{URL: "http://127.0.0.1:1/ping/" + testKey})
	if !errors.Is(err, context.Canceled) || strings.Contains(err.Error(), testKey) {
		t.Errorf("canceled: %v", err)
	}
}

func TestPermanent(t *testing.T) {
	for status, want := range map[int]bool{400: true, 401: true, 404: true, 403: false, 408: false, 429: false, 500: false, 503: false} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }))
		err := (&Client{}).Send(context.Background(), Ping{URL: srv.URL + "/ping/" + testKey})
		srv.Close()
		if IsPermanent(err) != want {
			t.Errorf("%d: permanent %t, want %t", status, !want, want)
		}
	}
}

// A ping says how old its event is at the time it is sent. Without an age that
// can be, it says none.
func TestPingURL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		code, now := 3, time.Now()
		waits := Ping{URL: "https://x/ping/k", Kind: Fail, ExitCode: &code, RunID: "r 1", ID: "u-fail", At: now}
		for _, c := range []struct {
			ping Ping
			want string
		}{
			{waits, "/3?ago=0.000&pid=u-fail&rid=r+1"},
			{Ping{URL: "https://x/ping/k", Kind: Success}, ""},
			{Ping{URL: "https://x/ping/k", Kind: Start, At: now.Add(time.Second)}, "/start"},
			{Ping{URL: "https://x/ping/k", Kind: Start, At: now.Add(-24 * time.Hour)}, "/start?ago=86400.000"},
			{Ping{URL: "https://x/ping/k", Kind: Start, At: now.Add(-24*time.Hour - time.Millisecond)}, "/start"},
		} {
			if got := c.ping.PingURL(); got != "https://x/ping/k"+c.want {
				t.Errorf("got %s, want %s", got, c.want)
			}
		}
		time.Sleep(90500 * time.Millisecond)
		if got := waits.PingURL(); got != "https://x/ping/k/3?ago=90.500&pid=u-fail&rid=r+1" {
			t.Errorf("later: %s", got)
		}
	})
}
