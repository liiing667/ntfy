//go:build linux || dragonfly || freebsd || netbsd || openbsd

package client

import (
	"os"
	"os/user"
	"path/filepath"
)

func init() {
	u, err := user.Current()
	if err == nil && u.Uid == "0" {
		DefaultConfigFile = "/etc/ntfy/client.yml"
		DefaultStateFile = "/var/lib/ntfy/client-state.json"
	} else if configDir, err := os.UserConfigDir(); err == nil {
		DefaultConfigFile = filepath.Join(configDir, "ntfy", "client.yml")
		DefaultStateFile = filepath.Join(configDir, "ntfy", "state.json")
	}
}
