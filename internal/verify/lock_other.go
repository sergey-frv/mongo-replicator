//go:build !unix || aix

package verify

// lock: flock exists only on Unix (except AIX); without it a second simultaneous run of the
// verification of the same database is not rejected.
func lock(string) (unlock func(), err error) { return func() {}, nil }
