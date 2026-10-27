//go:build !linux

package sdk

import "os"

// growPipe does nothing: only Linux lets a process resize a pipe.
func growPipe(f *os.File) {}
