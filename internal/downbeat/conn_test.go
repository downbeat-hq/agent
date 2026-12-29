package downbeat

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// After a network cut the open connection swallows what is sent. The request
// after the first failure must not use it again.
func TestNewConnectionAfterACut(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Errorf("%s, want HTTP/2 as Downbeat", r.Proto)
		}
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	// Connections made before the cut are dead after it.
	var cut atomic.Int64
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", srv.Listener.Addr().String())
			if err != nil {
				return
			}
			gen := cut.Load()
			pass := func(dst, src net.Conn) {
				b := make([]byte, 32<<10)
				for {
					n, err := src.Read(b)
					if err != nil {
						_ = dst.Close()
						return
					}
					if cut.Load() == gen {
						_, _ = dst.Write(b[:n])
					}
				}
			}
			go pass(out, in)
			go pass(in, out)
		}
	}()

	c := &Client{}
	// The client's own transport, with the test server's certificate.
	prepare(c, srv.Client().Transport.(*http.Transport))
	send := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		return c.Send(ctx, Ping{URL: "https://" + l.Addr().String() + "/ping/k"})
	}
	if err := send(); err != nil {
		t.Fatal(err)
	}
	cut.Add(1)
	if err := send(); err == nil {
		t.Fatal("the cut does not work")
	}
	time.Sleep(50 * time.Millisecond) // the agent waits a second and more
	if err := send(); err != nil {
		t.Fatalf("after the cut: %v", err)
	}
}

func prepare(c *Client, with *http.Transport) {
	_, _ = c.do(httptest.NewRequest("GET", "http://127.0.0.1:1/", nil)) // makes the transport
	c.HTTP.Transport.(*http.Transport).TLSClientConfig = with.TLSClientConfig.Clone()
	c.stale.Store(false)
}
