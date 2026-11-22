// Cross platform errors

package vfs

import (
	"fmt"
	"os"
)

// Error describes low level errors in a cross platform way.
type Error byte

// NB if changing errors, update translateError in cmd/mount/fs.go, cmd/cmount/fs.go, cmd/mount2/fs.go

// Low level errors
const (
	OK Error = iota
	ENOTEMPTY
	ESPIPE
	EBADF
	EROFS
	ENOSYS
	ELOOP
)

// Errors which have exact counterparts in os
var (
	ENOENT  = os.ErrNotExist
	EEXIST  = os.ErrExist
	EPERM   = os.ErrPermission
	EINVAL  = os.ErrInvalid
	ECLOSED = os.ErrClosed
)

// errExcluded marks a lookup which failed because the filters exclude the
// entry, rather than because it doesn't exist. It still matches ENOENT.
var errExcluded = fmt.Errorf("%w: excluded by filter", ENOENT)

// duplicateNormalizedNameError is returned when a lookup with case or
// unicode normalization matches more than one entry.
type duplicateNormalizedNameError struct {
	name string
}

// Error implements the error interface
func (e *duplicateNormalizedNameError) Error() string {
	return fmt.Sprintf("duplicate filename %q detected with case/unicode normalization settings", e.name)
}

var errorNames = []string{
	OK:        "Success",
	ENOTEMPTY: "Directory not empty",
	ESPIPE:    "Illegal seek",
	EBADF:     "Bad file descriptor",
	EROFS:     "Read only file system",
	ENOSYS:    "Function not implemented",
	ELOOP:     "Too many symbolic links",
}

// Error renders the error as a string
func (e Error) Error() string {
	if int(e) >= len(errorNames) {
		return fmt.Sprintf("Low level error %d", e)
	}
	return errorNames[e]
}
