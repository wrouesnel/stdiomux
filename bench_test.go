//go:build unix

package stdiomux

import (
	"bytes"
	"context"
	"io"
	"os"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// pipe returns an OS pipe. A polled one is non-blocking, as os.Pipe makes it, and Go's
// poller waits on it. A blocking one is as a program's standard input and output often
// are: NewConn reads and writes it through a polled file of its own.
func pipe(b *testing.B, blocking bool) (r, w *os.File) {
	b.Helper()
	if blocking {
		var p [2]int
		require.NoError(b, syscall.Pipe(p[:]))
		r, w = os.NewFile(uintptr(p[0]), "r"), os.NewFile(uintptr(p[1]), "w")
	} else {
		var err error
		r, w, err = os.Pipe()
		require.NoError(b, err)
	}
	b.Cleanup(func() { _ = r.Close(); _ = w.Close() })
	return r, w
}

// kinds runs bench over polled and blocking pipes.
func kinds(b *testing.B, bench func(b *testing.B, blocking bool)) {
	b.Run("polled", func(b *testing.B) { bench(b, false) })
	b.Run("blocking", func(b *testing.B) { bench(b, true) })
}

// BenchmarkConnWrite writes 16 KiB at a time to a pipe that's read as fast as it can be.
func BenchmarkConnWrite(b *testing.B) {
	kinds(b, func(b *testing.B, blocking bool) {
		r, w := pipe(b, blocking)
		c := NewConn(bytes.NewReader(nil), w, w) // r is drained below, so isn't the Conn's
		defer c.Close()
		go func() { _, _ = io.Copy(io.Discard, r) }()
		p := make([]byte, 16<<10)
		b.SetBytes(int64(len(p)))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := c.Write(p); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// sessions runs a client and server over a link of two pipes, with an echo server.
func sessions(b *testing.B, blocking bool) (client io.ReadWriteCloser, done func()) {
	b.Helper()
	ar, bw := pipe(b, blocking)
	br, aw := pipe(b, blocking)
	cs, err := Client(NewConn(ar, aw, ar, aw), nil)
	require.NoError(b, err)
	ss, err := Server(NewConn(br, bw, br, bw), nil)
	require.NoError(b, err)
	go func() {
		for {
			s, err := ss.AcceptStream()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(s, s); _ = s.Close() }()
		}
	}()
	s, err := cs.OpenStream(context.Background())
	require.NoError(b, err)
	return s, func() { _ = s.Close(); _ = cs.Close(); _ = ss.Close() }
}

// BenchmarkLinkEcho sends 64 bytes over a stream and waits for them to come back.
func BenchmarkLinkEcho(b *testing.B) {
	kinds(b, func(b *testing.B, blocking bool) {
		s, done := sessions(b, blocking)
		defer done()
		p, q := make([]byte, 64), make([]byte, 64)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := s.Write(p); err != nil {
				b.Fatal(err)
			}
			if _, err := io.ReadFull(s, q); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkLinkBulk sends 1 MiB over a stream, echoed back, as a bulk transfer.
func BenchmarkLinkBulk(b *testing.B) {
	kinds(b, func(b *testing.B, blocking bool) {
		s, done := sessions(b, blocking)
		defer done()
		p, q := make([]byte, 1<<20), make([]byte, 1<<20)
		b.SetBytes(int64(len(p)))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			errs := make(chan error, 1)
			go func() { _, err := s.Write(p); errs <- err }()
			if _, err := io.ReadFull(s, q); err != nil {
				b.Fatal(err)
			}
			if err := <-errs; err != nil {
				b.Fatal(err)
			}
		}
	})
}
