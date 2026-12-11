// Package stdiomux runs many streams over one byte stream, such as the standard input and
// output of a program at the far end of an ssh connection. It uses the yamux in this
// module, which keeps an interactive stream's latency low while others transfer in bulk.
//
// Each stream carries frames: a type byte, a length and a payload. A stream usually begins
// with a frame saying what it's for, and the other end answers with one saying whether it
// can do it, but the meaning of frames is the caller's.
package stdiomux

import (
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/wrouesnel/stdiomux/yamux"
)

// KeepAlive is how often each end checks the other is alive, by default.
const KeepAlive = 15 * time.Second

// DefaultConfig is the yamux configuration for a link over pipes. Each stream's window
// starts at 256 KiB and grows, while it's read as fast as it arrives, up to what fills a
// long, fast link: 16 MiB is 1 Gbit/s at 130 ms. Nothing is logged.
func DefaultConfig() *yamux.Config {
	c := yamux.DefaultConfig()
	c.KeepAliveInterval = KeepAlive
	c.ConnectionWriteTimeout = 30 * time.Second
	c.MaxStreamWindowSize = 16 << 20
	c.MaxIncomingStreams = 1 << 16
	c.LogOutput = io.Discard
	return c
}

// Client starts the end of a link which opens streams, over conn. A nil config is
// DefaultConfig's.
func Client(conn net.Conn, config *yamux.Config) (*yamux.Session, error) {
	if config == nil {
		config = DefaultConfig()
	}
	return yamux.Client(conn, config, nil)
}

// Server starts the end of a link which accepts streams, over conn. A nil config is
// DefaultConfig's.
func Server(conn net.Conn, config *yamux.Config) (*yamux.Session, error) {
	if config == nil {
		config = DefaultConfig()
	}
	return yamux.Server(conn, config, nil)
}

// Conn is a net.Conn over a reader and a writer, such as a program's standard output and
// input, for yamux to run over. Deadlines are ignored: pipes have none, and the keep-alive
// notices a link that has gone quiet.
//
// On Unix, a reader or writer that's an *os.File, such as os.Stdin or os.Stdout, is read or
// written through a file of the Conn's own in non-blocking mode, which Close closes, so
// that closing the Conn ends a read or write stuck on it even if the file is in blocking
// mode or there's nothing else to close. Any other reader or writer needs a closer which
// ends a read or write in progress, as an io.Pipe's does.
//
// On Linux, a pipe or FIFO, as standard input and output under ssh are, is opened anew for
// the Conn, and its file is left as it is. Anything else, such as a terminal or a socket,
// is read or written through a duplicate of its descriptor, and non-blocking mode belongs
// to the open file, so the file, and anything sharing it, is in non-blocking mode until the
// Conn is closed: standard error too when it's the same terminal or pipe as standard
// output, child processes that inherit it, and the parent if the program dies first.
// Nothing else should read or write it meanwhile. Close puts it back as it was, before a
// read or write that Close ends returns, so before yamux's Session.Close does.
type Conn struct {
	r       io.Reader
	w       io.Writer
	closers []io.Closer
	owned   []*os.File // the Conn's own files for r and w, closed by Close
	restore []func()   // put r and w back in blocking mode, once the Conn's files are closed

	writeMu  sync.Mutex
	once     sync.Once
	closed   chan struct{}
	restored chan struct{} // closed once Close has closed the Conn's files and restored r and w
}

// NewConn makes a Conn which reads r and writes w. Closing it closes the closers.
func NewConn(r io.Reader, w io.Writer, closers ...io.Closer) *Conn {
	c := &Conn{r: r, w: w, closers: closers, closed: make(chan struct{}), restored: make(chan struct{})}
	if f, restore := polled(r); f != nil {
		c.r, c.owned, c.restore = f, append(c.owned, f), append(c.restore, restore)
	}
	if rf, ok := r.(*os.File); ok && rf == w && len(c.owned) > 0 {
		c.w = c.owned[0] // one file for both, such as a socket
	} else if f, restore := polled(w); f != nil {
		c.w, c.owned, c.restore = f, append(c.owned, f), append(c.restore, restore)
	}
	return c
}

func (c *Conn) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if err != nil {
		c.settle()
	}
	return n, err
}

func (c *Conn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	select {
	case <-c.closed:
		c.writeMu.Unlock()
		return 0, net.ErrClosed
	default:
	}
	n, err := c.w.Write(p)
	c.writeMu.Unlock() // before settling: Close waits for it to release
	if err != nil {
		c.settle()
	}
	return n, err
}

// settle waits, once the Conn is closed, until Close has restored r and w, so that a read
// or write that Close ends returns only after.
func (c *Conn) settle() {
	select {
	case <-c.closed:
		<-c.restored
	default:
	}
}

// closeWait is how long Close waits for a write in progress to finish before closing the
// closers anyway.
var closeWait = 2 * time.Second

// Close closes the closers, once, preferably between writes: yamux closes its connection
// while its sender may still be writing, which some pipes, such as an ssh channel's, can't
// take. A write that's stuck, as one into a pipe nothing reads any more is, isn't waited for
// longer than closeWait: closing the closers, and the Conn's own files, is what ends it, and
// yamux's Session.Close waits for its sender to finish. Between writes, Close closes its
// own files and restores r and w before it returns.
func (c *Conn) Close() error {
	c.once.Do(func() {
		close(c.closed)
		if c.writeMu.TryLock() { // between writes
			c.release()
			c.writeMu.Unlock()
			go c.closeClosers() // one may block, as it always could
			return
		}
		wait := closeWait
		go func() {
			between := make(chan struct{})
			go func() {
				c.writeMu.Lock()
				c.writeMu.Unlock() //nolint:staticcheck // waiting for the write, not guarding anything
				close(between)
			}()
			select {
			case <-between:
			case <-time.After(wait):
			}
			c.release()
			c.closeClosers()
		}()
	})
	return nil
}

// release closes the Conn's own files and restores r and w.
func (c *Conn) release() {
	for _, f := range c.owned {
		_ = f.Close()
	}
	for _, restore := range c.restore {
		restore()
	}
	close(c.restored)
}

func (c *Conn) closeClosers() {
	for _, cl := range c.closers {
		_ = cl.Close()
	}
}

// Done is closed once the Conn is closed.
func (c *Conn) Done() <-chan struct{} { return c.closed }

func (*Conn) LocalAddr() net.Addr              { return pipeAddr{} }
func (*Conn) RemoteAddr() net.Addr             { return pipeAddr{} }
func (*Conn) SetDeadline(time.Time) error      { return nil }
func (*Conn) SetReadDeadline(time.Time) error  { return nil }
func (*Conn) SetWriteDeadline(time.Time) error { return nil }

type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }
func (pipeAddr) String() string  { return "pipe" }
