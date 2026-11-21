package yamux_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"

	stock "github.com/libp2p/go-yamux/v5"

	"github.com/wrouesnel/stdiomux/yamux"
)

// mux is one end of a session, whichever yamux runs it.
type mux interface {
	open() (net.Conn, error)
	accept() (net.Conn, error)
	Close() error
}

type forkMux struct{ *yamux.Session }

func (m forkMux) open() (net.Conn, error)   { return m.OpenStream(context.Background()) }
func (m forkMux) accept() (net.Conn, error) { return m.AcceptStream() }

type stockMux struct{ *stock.Session }

func (m stockMux) open() (net.Conn, error)   { return m.OpenStream(context.Background()) }
func (m stockMux) accept() (net.Conn, error) { return m.AcceptStream() }

func forkEnd(t *testing.T, c net.Conn, client bool) mux {
	t.Helper()
	cfg := yamux.DefaultConfig()
	cfg.LogOutput = io.Discard
	var s *yamux.Session
	var err error
	if client {
		s, err = yamux.Client(c, cfg, nil)
	} else {
		s, err = yamux.Server(c, cfg, nil)
	}
	if err != nil {
		t.Fatal(err)
	}
	return forkMux{s}
}

func stockEnd(t *testing.T, c net.Conn, client bool) mux {
	t.Helper()
	cfg := stock.DefaultConfig()
	cfg.LogOutput = io.Discard
	var s *stock.Session
	var err error
	if client {
		s, err = stock.Client(c, cfg, nil)
	} else {
		s, err = stock.Server(c, cfg, nil)
	}
	if err != nil {
		t.Fatal(err)
	}
	return stockMux{s}
}

// TestInteropWithStock runs the fork against stock go-yamux, each as client and server:
// an echo stream answers while another carries a transfer, which the fork paces, so
// mixed versions can be rolled out.
func TestInteropWithStock(t *testing.T) {
	type end func(*testing.T, net.Conn, bool) mux
	for _, c := range []struct {
		name           string
		client, server end
	}{
		{"fork client, stock server", forkEnd, stockEnd},
		{"stock client, fork server", stockEnd, forkEnd},
	} {
		t.Run(c.name, func(t *testing.T) {
			a, b := net.Pipe()
			client, server := c.client(t, a, true), c.server(t, b, false)
			defer client.Close()
			defer server.Close()

			const size = 8 << 20
			payload := bytes.Repeat([]byte("0123456789abcdef"), size/16)
			go func() {
				// The first stream is a download; the second echoes.
				dl, err := server.accept()
				if err != nil {
					return
				}
				go func() { _, _ = dl.Write(payload); _ = dl.Close() }()
				echo, err := server.accept()
				if err != nil {
					return
				}
				_, _ = io.Copy(echo, echo)
				_ = echo.Close()
			}()

			dl, err := client.open()
			if err != nil {
				t.Fatal(err)
			}
			got := make(chan []byte, 1)
			go func() { b, _ := io.ReadAll(dl); got <- b }()
			echo, err := client.open()
			if err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 5)
			for range 20 {
				if _, err := echo.Write([]byte("hello")); err != nil {
					t.Fatal(err)
				}
				if _, err := io.ReadFull(echo, buf); err != nil || string(buf) != "hello" {
					t.Fatalf("echo %q, %v", buf, err)
				}
			}
			select {
			case b := <-got:
				if !bytes.Equal(b, payload) {
					t.Fatalf("download: %d bytes, want %d intact", len(b), len(payload))
				}
			case <-time.After(30 * time.Second):
				t.Fatal("the download didn't finish")
			}
		})
	}
}
