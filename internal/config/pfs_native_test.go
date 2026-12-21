//go:build pfsnative && linux && amd64

package config

import (
	"strings"
	"testing"
)

func TestNativePFSDPool(t *testing.T) {
	for _, tc := range []struct {
		name, host, floor, count string
		wal                      bool
		want                     PFSDPool
		bad                      string
	}{
		{"defaults", "", "", "", false, PFSDPool{1, 0, 1}, ""},
		{"legacy", "17", "", "", false, PFSDPool{17, 0, 1}, ""},
		{"exclusive", "0", "", "", false, PFSDPool{0, 0, 1}, ""},
		{"range", "29", "26", "4", false, PFSDPool{29, 26, 4}, ""},
		{"narrow range", "2", "1", "8", false, PFSDPool{2, 1, 8}, ""},
		{"WAL", "29", "26", "4", true, PFSDPool{29, 0, 1}, ""},
		{"WAL override", "5", "26", "4", true, PFSDPool{5, 0, 1}, ""},
		{"invalid WAL host", "-1", "", "", true, PFSDPool{}, PFSHostIDSetting},
		{"invalid host", "255", "", "", false, PFSDPool{}, PFSHostIDSetting},
		{"inverted", "8", "9", "2", false, PFSDPool{}, PFSDHostIDMinSetting},
		{"zero floor", "2", "0", "2", false, PFSDPool{}, PFSDHostIDMinSetting},
		{"zero count", "", "", "0", false, PFSDPool{}, PFSDConnectionsSetting},
		{"invalid count", "", "", "two", false, PFSDPool{}, PFSDConnectionsSetting},
		{"above limit", "", "", "255", false, PFSDPool{}, PFSDConnectionsSetting},
	} {
		t.Run(tc.name, func(t *testing.T) {
			settings := map[string]string{
				PFSHostIDSetting: tc.host, PFSDHostIDMinSetting: tc.floor, PFSDConnectionsSetting: tc.count,
			}
			got, err := NativePFSDPool(func(key string) (string, bool) {
				return settings[key], settings[key] != ""
			}, tc.wal)
			if tc.bad != "" {
				if err == nil || !strings.Contains(err.Error(), tc.bad) {
					t.Fatalf("want error for %s, got %v", tc.bad, err)
				}
			} else if err != nil || got != tc.want {
				t.Fatalf("got %+v, %v; want %+v", got, err, tc.want)
			}
		})
	}
}
