// Command fakedownbeat serves the in-memory stand-in for the Downbeat API
// (internal/fakedownbeat), for the end-to-end test in a throwaway cluster.
//
//	fakedownbeat -addr :8080 -ping-base http://10.1.2.3:8080 -key dbk_e2e
package main

import (
	"flag"
	"log"
	"net/http"

	"github.com/downbeat-hq/agent/internal/fakedownbeat"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	base := flag.String("ping-base", "http://localhost:8080", "address the agent reaches this server at, for ping URLs")
	key := flag.String("key", "dbk_e2e", "API key to accept")
	flag.Parse()
	s := fakedownbeat.New(*key)
	s.PingBase = *base
	log.Printf("fake Downbeat on %s, ping URLs under %s", *addr, *base)
	log.Fatal(http.ListenAndServe(*addr, s.Handler()))
}
