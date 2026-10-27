//go:build linux

package sdk

import (
	"os"

	"golang.org/x/sys/unix"
)

// pipeSize is the kernel buffer asked for on stdin and stdout. Linux defaults
// to 64 KiB, which splits each 1 MiB chunk of file data into many reads and
// writes. 1 MiB is the most an unprivileged process may ask for
// (/proc/sys/fs/pipe-max-size).
const pipeSize = 1 << 20

// growPipe enlarges f's kernel buffer when f is a pipe. It is best effort:
// on anything else, or past the system limit, f keeps its buffer.
func growPipe(f *os.File) {
	// Through SyscallConn, not Fd: Fd would switch f to blocking mode and
	// break the read and write deadlines StdioConn relies on.
	rc, err := f.SyscallConn()
	if err != nil {
		return
	}
	_ = rc.Control(func(fd uintptr) {
		_, _ = unix.FcntlInt(fd, unix.F_SETPIPE_SZ, pipeSize)
	})
}
