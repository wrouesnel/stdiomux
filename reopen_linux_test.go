package stdiomux

import (
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// On Linux, a Conn over blocking pipes, as standard input and output under ssh are, opens
// them anew rather than putting their files in non-blocking mode.
func TestPipesLeftBlocking(t *testing.T) {
	shortCloseWait(t)
	r, w := blockingPipes(t)
	sc, err := r.SyscallConn()
	require.NoError(t, err)
	reopened := -1
	require.NoError(t, sc.Control(func(fd uintptr) { reopened = reopen(int(fd)) }))
	if reopened < 0 {
		t.Skip("pipes can't be opened anew through /proc here")
	}
	require.NoError(t, syscall.Close(reopened))
	conn := NewConn(r, w)
	require.True(t, blocking(t, r))
	require.True(t, blocking(t, w))
	stuckSessionCloses(t, conn)
	require.True(t, blocking(t, r))
	require.True(t, blocking(t, w))
}
