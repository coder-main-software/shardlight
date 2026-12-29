//go:build !unix

package index

import "os"

// No process-level locking on non-Unix platforms; do not open one directory twice.
func lockDir(path string) (*os.File, error) { return os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644) }
