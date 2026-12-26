//go:build linux && ((pfs && cgo) || (pfsnative && amd64))

package postgres

type polarDBDirectWalkStats struct {
	files         int64
	nonEmptyFiles int64
	bytes         int64
	hasPgControl  bool
}
