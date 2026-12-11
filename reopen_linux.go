package stdiomux

import (
	"strconv"
	"syscall"
)

// reopen opens the pipe or FIFO fd is open on anew, through /proc, in non-blocking mode,
// with the same access, and returns the new descriptor, or -1 if fd isn't on one or it
// can't. The new open file's mode is its own, unlike a duplicate's.
func reopen(fd int) int {
	var st syscall.Stat_t
	if syscall.Fstat(fd, &st) != nil || st.Mode&syscall.S_IFMT != syscall.S_IFIFO {
		return -1
	}
	flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), syscall.F_GETFL, 0)
	if errno != 0 {
		return -1
	}
	mode := int(flags) & syscall.O_ACCMODE
	nfd, err := syscall.Open("/proc/self/fd/"+strconv.Itoa(fd),
		mode|syscall.O_NONBLOCK|syscall.O_CLOEXEC|syscall.O_NOCTTY, 0)
	if err != nil {
		return -1
	}
	return nfd
}
