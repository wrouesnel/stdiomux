//go:build !unix

package stdiomux

import "os"

// polled does nothing here: closers alone end a read or write in progress.
func polled(any) (*os.File, func()) { return nil, nil }
