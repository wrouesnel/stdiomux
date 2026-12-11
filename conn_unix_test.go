//go:build unix

package stdiomux

import (
	"os"
	"syscall"
	"testing"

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
