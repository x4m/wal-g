//go:build pfsnative && linux && amd64

package pfsnative

import (
	"context"
	"fmt"
	"strings"
	"time"

	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

const (
	defaultCluster = "polarstore"
	defaultTimeout = 5 * time.Second
	prefixURL      = "pfs://"
)

var SettingList = []string{
	conf.PFSClusterSetting, conf.PFSHostIDSetting, conf.PFSDHostIDMinSetting, conf.PFSDConnectionsSetting,
	conf.PFSDServerAddressSetting, conf.PFSDTimeoutSetting,
}

func ConfigureStorage(
	ctx context.Context, prefix string, settings map[string]string, rootWraps ...storage.WrapRootFolder,
) (storage.HashableStorage, error) {
	rootPath, pbdName, err := parsePrefix(prefix)
	if err != nil {
		return nil, err
	}
	pool, err := conf.NativePFSDPool(func(key string) (string, bool) {
		value, ok := settings[key]
		return value, ok
	}, false)
	if err != nil {
		return nil, err
	}
	timeout := defaultTimeout
	if value := settings[conf.PFSDTimeoutSetting]; value != "" {
		timeout, err = time.ParseDuration(value)
		if err != nil || timeout <= 0 {
			return nil, fmt.Errorf("parse %s: expected a positive duration, got %q", conf.PFSDTimeoutSetting, value)
		}
	}
	cluster := settings[conf.PFSClusterSetting]
	if cluster == "" {
		cluster = defaultCluster
	}
	return newStorage(ctx, config{
		RootPath: rootPath, PBDName: pbdName, Cluster: cluster,
		HostID: pool.HostID, HostIDMin: pool.HostIDMin, Connections: pool.Connections,
		Server: settings[conf.PFSDServerAddressSetting], Timeout: timeout,
	}, rootWraps...)
}

func parsePrefix(prefix string) (rootPath, pbdName string, err error) {
	prefix = strings.TrimPrefix(prefix, prefixURL)
	prefix = "/" + strings.TrimLeft(prefix, "/")
	parts := strings.Split(strings.TrimPrefix(prefix, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		return "", "", fmt.Errorf("invalid PFS prefix %q: expected /<device>/<path>", prefix)
	}
	return prefix, parts[0], nil
}
