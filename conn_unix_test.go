//go:build unix

package stdiomux

import (
	"bytes"
	"context"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// blockingPipes returns the read end of an OS pipe nothing writes to and the write end of
// one nothing reads, both in blocking mode, as a program's standard input and output often
// are. Closing them doesn't end a read or write stuck on them; their other ends are closed
// when the test ends, which does.
func blockingPipes(t *testing.T) (r, w *os.File) {
	t.Helper()
	var in, out [2]int
	require.NoError(t, syscall.Pipe(in[:]))
	require.NoError(t, syscall.Pipe(out[:]))
	r, w = os.NewFile(uintptr(in[0]), "r"), os.NewFile(uintptr(out[1]), "w")
	unused := []*os.File{os.NewFile(uintptr(in[1]), "unused w"), os.NewFile(uintptr(out[0]), "unused r")}
	t.Cleanup(func() {
		for _, f := range unused {
			_ = f.Close()
		}
	})
	return r, w
}

// A session over blocking pipes, which closing doesn't interrupt, still closes when its
// sender is stuck writing.
func TestCloseStuckBlockingWrite(t *testing.T) {
	shortCloseWait(t)
	r, w := blockingPipes(t)
	stuckSessionCloses(t, NewConn(r, w, r, w))
}

// A session over a Conn with nothing to close, as over a program's standard input and
// output, still closes when its sender is stuck.
func TestCloseStuckWriteNoClosers(t *testing.T) {
	shortCloseWait(t)
	r, w := blockingPipes(t)
	stuckSessionCloses(t, NewConn(r, w))
}

// blocking reports whether f's open file is in blocking mode.
func blocking(t *testing.T, f *os.File) bool {
	t.Helper()
	sc, err := f.SyscallConn()
	require.NoError(t, err)
	var nb bool
	require.NoError(t, sc.Control(func(fd uintptr) { nb = isNonblock(int(fd)) }))
	return !nb
}

// A Conn over a file it has to put in non-blocking mode, such as a socket, puts it back
// before Session.Close returns, whether or not a write was stuck, so that the program can
// exit, or start another Conn over the same file, at once.
func TestCloseRestoresBlocking(t *testing.T) {
	shortCloseWait(t)
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	require.NoError(t, err)
	f, peer := os.NewFile(uintptr(fds[0]), "socket"), os.NewFile(uintptr(fds[1]), "peer")
	t.Cleanup(func() { _ = f.Close(); _ = peer.Close() })
	require.True(t, blocking(t, f))
	for i := range 50 {
		stuck := i%10 == 0 // nothing reads the peer, so a big write gets stuck
		conn := NewConn(f, f)
		require.False(t, blocking(t, f), "the Conn reads the socket in non-blocking mode")
		sess, err := Client(conn, nil)
		require.NoError(t, err)
		if stuck {
			s, err := sess.OpenStream(context.Background())
			require.NoError(t, err)
			go func() { _, _ = s.Write(make([]byte, 1<<20)) }()
			time.Sleep(50 * time.Millisecond)
		}
		closes(t, sess.Close) // its receiver is stuck reading, and maybe its sender writing
		require.True(t, blocking(t, f), "round %d: the socket was left in non-blocking mode", i)
	}
}

// A write that fails of itself while Close waits for it, as when the far end goes away,
// returns at once, not once Close gives up waiting.
func TestWriteFailingDuringClose(t *testing.T) {
	var p [2]int
	require.NoError(t, syscall.Pipe(p[:]))
	rd, w := os.NewFile(uintptr(p[0]), "r"), os.NewFile(uintptr(p[1]), "w")
	t.Cleanup(func() { _ = rd.Close(); _ = w.Close() })
	c := NewConn(bytes.NewReader(nil), w)
	written := make(chan error, 1)
	go func() {
		_, err := c.Write(make([]byte, 1<<20)) // more than the pipe holds
		written <- err
	}()
	time.Sleep(50 * time.Millisecond)
	require.NoError(t, c.Close()) // waits up to closeWait for the write
	start := time.Now()
	require.NoError(t, rd.Close()) // the far end goes away: the write fails
	select {
	case err := <-written:
		require.Error(t, err)
		require.Less(t, time.Since(start), closeWait/2)
	case <-time.After(5 * time.Second):
		t.Fatal("the write didn't return")
	}
}
