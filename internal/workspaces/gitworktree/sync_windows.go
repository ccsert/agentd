package gitworktree

import "os"

// Windows does not support syncing an open directory with os.File.Sync.
func syncDir(string) error { return nil }

func syncRootDir(*os.Root, string) error { return nil }
