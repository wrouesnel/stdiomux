//go:build unix

package stdiomux

import (
	"os"
	"syscall"
)

// polled returns, in place of x if it's an OS file, a file of its own in non-blocking mode
// on the same pipe or device, which Go's poller waits on: closing it ends a read or write
// in progress on it, which closing a blocking file, as a program's standard input and
// output often are, doesn't.
//
// On Linux, a pipe or FIFO is opened anew through /proc, so x's own file is left as it is.
// Otherwise the file is a duplicate of x's descriptor, and non-blocking mode, which belongs
// to the open file rather than the descriptor, is x's too, and that of anything sharing it,
// until restore puts it back.
func polled(x any) (f *os.File, restore func()) {
	orig, ok := x.(*os.File)
	if !ok {
		return nil, nil
	}
	sc, err := orig.SyscallConn()
	if err != nil {
		return nil, nil
	}
	nfd, blocking, shared := -1, false, false
	cerr := sc.Control(func(fd uintptr) {
		if nfd = reopen(int(fd)); nfd >= 0 {
			return
		}
		blocking = !isNonblock(int(fd))
		syscall.ForkLock.RLock()
		defer syscall.ForkLock.RUnlock()
		d, err := syscall.Dup(int(fd))
		if err != nil {
			return
		}
		syscall.CloseOnExec(d)
		if err := syscall.SetNonblock(d, true); err != nil {
			_ = syscall.Close(d)
			return
		}
		nfd, shared = d, true
	})
	if cerr != nil || nfd < 0 {
		return nil, nil
	}
	restore = func() {}
	if shared && blocking {
		restore = func() {
			_ = sc.Control(func(fd uintptr) { _ = syscall.SetNonblock(int(fd), false) })
		}
	}
	return os.NewFile(uintptr(nfd), orig.Name()), restore
}

func isNonblock(fd int) bool {
	flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), syscall.F_GETFL, 0)
	return errno == 0 && flags&syscall.O_NONBLOCK != 0
}
