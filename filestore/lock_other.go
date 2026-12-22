//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd)

package filestore

import "os"

// lock does nothing on this platform: nothing stops a second store from
// opening the same file, and two stores on one file corrupt it.
func lock(*os.File) error {
	return nil
}
