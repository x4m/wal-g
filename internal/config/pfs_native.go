//go:build pfsnative && linux && amd64

package config

import (
	"fmt"
	"strconv"

	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/pkg/pfsnative"
)

type PFSDPool struct {
	HostID      int
	HostIDMin   int
	Connections int
}

// WarnPFSDPool identifies the settings without coupling the SDK to WAL-G.
func WarnPFSDPool(format string, args ...any) {
	const hint = " (check " + PFSHostIDSetting + ", " + PFSDHostIDMinSetting + " and " + PFSDConnectionsSetting + ")"
	tracelog.WarningLogger.Printf(format+hint, args...)
}

// NativePFSDPool reads either the direct PolarDB settings or a storage's
// own settings. A single WAL file needs no additional sockets or host IDs.
func NativePFSDPool(get func(string) (string, bool), singleFile bool) (PFSDPool, error) {
	pool := PFSDPool{HostID: 1, Connections: 1}
	parse := func(key string, dst *int, low, high int) error {
		if raw, ok := get(key); ok && raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < low || n > high {
				return fmt.Errorf("%s must be an integer in [%d, %d], got %q", key, low, high, raw)
			}
			*dst = n
		}
		return nil
	}
	// Preserve the SDK's exclusive host ID 0 for existing configurations.
	if err := parse(PFSHostIDSetting, &pool.HostID, 0, pfsnative.MaxHostID); err != nil || singleFile {
		return pool, err
	}
	if err := parse(PFSDHostIDMinSetting, &pool.HostIDMin, 1, pfsnative.MaxHostID); err != nil {
		return pool, err
	}
	if pool.HostIDMin > pool.HostID {
		return pool, fmt.Errorf("%s must not exceed %s", PFSDHostIDMinSetting, PFSHostIDSetting)
	}
	err := parse(PFSDConnectionsSetting, &pool.Connections, 1, pfsnative.MaxConnections)
	return pool, err
}
