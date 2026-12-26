//go:build pfsnative && linux && amd64

package pfsnative

import (
	"strings"
	"testing"

	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

func TestNativePFSDStorageSettings(t *testing.T) {
	settings := map[string]string{conf.PFSHostIDSetting: "29", conf.PFSDHostIDMinSetting: "26", conf.PFSDConnectionsSetting: "0"}
	_, err := ConfigureStorage(t.Context(), "/disk/backups", settings)
	if err == nil || !strings.Contains(err.Error(), conf.PFSDConnectionsSetting) {
		t.Fatalf("want invalid pool size before mount, got %v", err)
	}

	cfg := config{RootPath: "/disk/backups", HostID: 29}
	before, err := storage.ComputeConfigHash("pfs-native", cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Connections, cfg.HostIDMin = 4, 26
	after, err := storage.ComputeConfigHash("pfs-native", cfg)
	if err != nil || after != before {
		t.Fatalf("pool tuning changed the storage key: %s vs %s, %v", before, after, err)
	}
}
