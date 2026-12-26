package postgres

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/pkg/errors"
	"github.com/spf13/viper"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/internal/ioextensions"
	"github.com/wal-g/wal-g/internal/statistics"
)

type CantOverwriteWalFileError struct {
	error
}

func newCantOverwriteWalFileError(walFilePath string) CantOverwriteWalFileError {
	return CantOverwriteWalFileError{
		errors.Errorf("WAL file '%s' already archived, contents differ, unable to overwrite",
			walFilePath)}
}

func (err CantOverwriteWalFileError) Error() string {
	return fmt.Sprintf(tracelog.GetErrorFormatter(), err.error)
}

// TODO : unit tests
// HandleWALPush is invoked to perform wal-g wal-push
func HandleWALPush(ctx context.Context, uploader *WalUploader, walFilePath string) (retErr error) {
	if uploader.ArchiveStatusManager.IsWalAlreadyUploaded(walFilePath) {
		if err := uploader.ArchiveStatusManager.UnmarkWalFile(walFilePath); err != nil {
			tracelog.ErrorLogger.Printf("unmark wal-g status for %s file failed due following error %+v", walFilePath, err)
		}
		return uploadLocalWalMetadata(ctx, walFilePath, uploader)
	}

	concurrency, err := conf.GetMaxUploadConcurrency()
	if err != nil {
		return err
	}

	totalBgUploadedLimit := viper.GetInt32(conf.TotalBgUploadedLimit)
	// .history files must not be overwritten, see https://github.com/wal-g/wal-g/issues/420
	preventWalOverwrite := viper.GetBool(conf.PreventWalOverwriteSetting) || strings.HasSuffix(walFilePath, ".history")
	readyRename := viper.GetBool(conf.PgReadyRename)
	// The background uploader scans pg_wal/archive_status through os.ReadDir.
	// A direct PFSD path is not mounted in the local namespace, so only the
	// explicitly requested WAL can be uploaded until that scanner has a
	// storage-aware directory abstraction.
	if isPolarDBDirectPath(walFilePath) {
		concurrency = 1
	}

	uploadStart := time.Now()
	bgUploader := NewBgUploader(ctx, walFilePath, int32(concurrency-1), totalBgUploadedLimit-1, uploader, preventWalOverwrite, readyRename)
	// Look for new WALs while doing main upload
	bgUploader.Start()
	defer func() {
		if err := bgUploader.Stop(); err != nil && retErr == nil {
			retErr = err
		}
	}()

	if err := uploadWALFile(ctx, uploader, walFilePath, preventWalOverwrite); err != nil {
		return err
	}
	if err := uploadLocalWalMetadata(ctx, walFilePath, uploader.Uploader); err != nil {
		return err
	}
	// bg uploads record into DeltaFileManager, drain them before flushing it
	if err := bgUploader.Stop(); err != nil {
		return err
	}
	statistics.WriteS3UploadTimeMetric(time.Since(uploadStart))

	if uploader.getUseWalDelta() {
		uploader.FlushFiles(ctx)
	}
	return nil
}

// TODO : unit tests
// uploadWALFile from FS to the cloud
func uploadWALFile(ctx context.Context, uploader *WalUploader, walFilePath string, preventWalOverwrite bool) error {
	if preventWalOverwrite {
		overwriteAttempt, err := checkWALOverwrite(ctx, uploader, walFilePath)
		if overwriteAttempt {
			return err
		} else if err != nil {
			return errors.Wrap(err, "Couldn't check whether there is an overwrite attempt due to inner error")
		}
	}
	walFile, closeSource, err := openWalFile(ctx, walFilePath)
	if err != nil {
		return errors.Wrapf(err, "upload: could not open '%s'\n", walFilePath)
	}
	defer closeSource()
	defer walFile.Close()
	err = uploader.UploadWalFile(ctx, ioextensions.NewNamedReaderImpl(walFile, walFilePath))
	if err != nil {
		return errors.Wrapf(err, "upload: could not Upload '%s'\n", walFilePath)
	}
	return walFile.Close()
}

func openWalFile(ctx context.Context, walFilePath string) (io.ReadCloser, func(), error) {
	if !isPolarDBDirectPath(walFilePath) {
		file, err := os.Open(walFilePath)
		return file, func() {}, err
	}

	directRoot := polarDBDirectDataPath()
	cleanPath := filepath.ToSlash(filepath.Clean(walFilePath))
	source, err := openPolarDBDirectSource(ctx, directRoot, polarWALSource)
	if err != nil {
		return nil, func() {}, err
	}
	file, err := source.Open(ctx, cleanPath)
	if err != nil {
		_ = source.Close()
		return nil, func() {}, err
	}
	return file, func() { _ = source.Close() }, nil
}

func isPolarDBDirectPath(name string) bool {
	directRoot := polarDBDirectDataPath()
	if directRoot == "" {
		return false
	}
	cleanPath := filepath.ToSlash(filepath.Clean(name))
	cleanRoot := filepath.ToSlash(filepath.Clean(directRoot))
	return cleanPath == cleanRoot || strings.HasPrefix(cleanPath, strings.TrimRight(cleanRoot, "/")+"/")
}

// TODO : unit tests
func checkWALOverwrite(ctx context.Context, uploader *WalUploader, walFilePath string) (overwriteAttempt bool, err error) {
	walFileReader, err := internal.DownloadAndDecompressStorageFile(ctx,
		internal.NewFolderReader(uploader.Folder()), filepath.Base(walFilePath))
	if err != nil {
		if _, ok := err.(internal.ArchiveNonExistenceError); ok {
			err = nil
		}
		return false, err
	}

	defer walFileReader.Close()
	walFile, closeSource, err := openWalFile(ctx, walFilePath)
	if err != nil {
		return false, err
	}
	defer closeSource()
	defer walFile.Close()

	equal, err := equalWALContents(walFileReader, walFile)
	if err != nil {
		return false, err
	}
	if !equal {
		return true, newCantOverwriteWalFileError(walFilePath)
	}
	tracelog.InfoLogger.Printf("WAL file '%s' already archived with equal content, skipping", walFilePath)
	return true, nil
}

// PolarDB WAL segments may be 1 GiB. Compare incrementally instead of retaining
// both decompressed files in memory. ReadFull tolerates differing chunk sizes.
func equalWALContents(a, b io.Reader) (bool, error) {
	left, right := make([]byte, 1024*1024), make([]byte, 1024*1024)
	for {
		n, errA := io.ReadFull(a, left)
		m, errB := io.ReadFull(b, right)
		for _, err := range []error{errA, errB} {
			if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
				return false, err
			}
		}
		if n != m || !bytes.Equal(left[:n], right[:m]) {
			return false, nil
		}
		if errA != nil || errB != nil {
			return true, nil
		}
	}
}
