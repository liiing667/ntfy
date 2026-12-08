package cli

import "os"

// lookupEnv is a small indirection so tests can stub environment variables.
var lookupEnv = func(name string) (string, bool) {
	return os.LookupEnv(name)
}
