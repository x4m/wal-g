//go:build (!pfsnative && !pfs) || !linux || (pfs && !cgo) || (pfsnative && !amd64)

package postgres

import (
	"context"
	"fmt"

	"github.com/wal-g/wal-g/internal"
)

func openPolarDBDirectSource(context.Context, string, polarSourceKind) (polarDBDirectSource, error) {
	return nil, fmt.Errorf("%s requires a Linux WAL-G build with CGO and -tags pfs, or linux/amd64 with -tags pfsnative",
		PolarDBDirectDataPathEnv)
}

func openPolarDBRestoreFS(context.Context, string) (polarDBRestoreFS, error) {
	return nil, fmt.Errorf("%s restore requires a Linux WAL-G build with CGO and -tags pfs, or linux/amd64 with -tags pfsnative",
		PolarDBDirectDataPathEnv)
}

func handlePolarDBWALFetch(context.Context, internal.StorageFolderReader, string, string) (bool, error) {
	return false, nil
}
