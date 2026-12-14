package storage

// Windows is not macOS.
func isMacENOTTY(err error) bool { return false }
