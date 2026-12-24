package agent

import (
	"bytes"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zebradil/brigada/internal/runservice"
)

func message(t *testing.T, url string) *runservice.Message {
	t.Helper()
	m, err := runservice.Parse(fmt.Appendf(nil, jobTemplate, url, token, ""))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// The first connection goes silent after the first renewal, as with a lost NAT entry. The next renewal must not use it.
func TestA1_DeadConnection(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, `{"lockedUntil":"2026-01-02T03:04:05Z"}`)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	proxy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close() //nolint:errcheck
	var dead atomic.Bool
	go func() {
		for first := true; ; first = false {
			client, err := proxy.Accept()
			if err != nil {
				return
			}
			upstream, err := net.Dial("tcp", server.Listener.Addr().String())
			if err != nil {
				client.Close() //nolint:errcheck
				return
			}
			forward := func(to, from net.Conn) {
				defer to.Close() //nolint:errcheck
				b := make([]byte, 32<<10)
				for {
					n, err := from.Read(b)
					if err != nil {
						return
					}
					if !first || !dead.Load() {
						_, _ = to.Write(b[:n])
					}
				}
			}
			go forward(upstream, client)
			go forward(client, upstream)
		}
	}()

	c := newClient()
	c.Timeout = 2 * time.Second
	c.Transport.(*http.Transport).TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	m := message(t, "https://"+proxy.Addr().String())
	if _, err := m.Renew(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	dead.Store(true)
	if _, err := m.Renew(t.Context(), c); err != nil {
		t.Errorf("renewal after the first connection died: %v", err)
	}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestA1_RenewalTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newClient()
		c.Transport = roundTripper(func(r *http.Request) (*http.Response, error) {
			select {
			case <-r.Context().Done():
				return nil, r.Context().Err()
			case <-time.After(time.Hour):
				return nil, errors.New("no timeout")
			}
		})
		begin := time.Now()
		_, err := message(t, "http://run.example.invalid").Renew(t.Context(), c)
		if err == nil || time.Since(begin) != 20*time.Second {
			t.Errorf("ended after %s with %v, want a timeout after 20s", time.Since(begin), err)
		}
	})
}

func TestA4_UnreadableCancelFile(t *testing.T) {
	var log bytes.Buffer
	dir := t.TempDir()
	a := &agent{log: slog.New(slog.NewTextHandler(&log, nil)), cancelFile: dir}
	poll := func(want int) {
		t.Helper()
		for range 3 {
			if _, cancelled := a.cancelTimeout(); cancelled {
				t.Error("an unreadable file is a cancel")
			}
		}
		if got := strings.Count(log.String(), "could not read the cancel file"); got != want {
			t.Errorf("%d warnings, want %d", got, want)
		}
	}
	poll(1) // is a directory
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	a.cancelFile = filepath.Join(file, "cancel")
	poll(2) // not a directory
}
