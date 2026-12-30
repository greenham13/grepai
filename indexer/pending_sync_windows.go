//go:build windows

package indexer

// syncDir: Windows cannot flush a directory handle; NTFS journals the entry.
func syncDir(string) error { return nil }
