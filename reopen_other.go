//go:build unix && !linux

package stdiomux

// reopen can't open a pipe anew here: polled duplicates the descriptor instead.
func reopen(int) int { return -1 }
