package postgres

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	conf "github.com/wal-g/wal-g/internal/config"
	storagefs "github.com/wal-g/wal-g/pkg/storages/fs"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

// A separate filesystem represents PFSD; pgData must never receive shared data.
type testPolarRestoreFS struct {
	root         string
	mu           sync.Mutex
	published    []string
	closed       bool
	unmountErr   error
	controlErr   error
	closeFileErr error
	renameErr    error
	recordWrites *[]int
}

func (f *testPolarRestoreFS) disk(name string) string {
	return filepath.Join(f.root, strings.TrimPrefix(name, "/vdb/restore/"))
}
func (f *testPolarRestoreFS) Mkdir(_ context.Context, name string) error {
	return os.Mkdir(f.disk(name), 0700)
}
func (f *testPolarRestoreFS) MkdirAll(_ context.Context, name string) error {
	if name == "/vdb/restore" {
		return nil
	}
	return os.MkdirAll(f.disk(name), 0700)
}
func (f *testPolarRestoreFS) Create(_ context.Context, name string) (io.WriteCloser, error) {
	file, err := os.OpenFile(f.disk(name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	return &testPolarRestoreFile{file: file, closeErr: f.closeFileErr, sizes: f.recordWrites}, nil
}
func (f *testPolarRestoreFS) Open(_ context.Context, name string) (io.ReadCloser, error) {
	return os.Open(f.disk(name))
}

type testPolarRestoreFile struct {
	file     *os.File
	closeErr error
	sizes    *[]int
}

func (f *testPolarRestoreFile) Write(b []byte) (int, error) {
	if f.sizes != nil {
		*f.sizes = append(*f.sizes, len(b))
	}
	return f.file.Write(b)
}

func (f *testPolarRestoreFile) Close() error { return errors.Join(f.file.Close(), f.closeErr) }
func (f *testPolarRestoreFS) Rename(_ context.Context, from, to string) error {
	if f.controlErr != nil && strings.HasSuffix(to, "/global/pg_control") {
		return f.controlErr
	}
	if f.renameErr != nil {
		return f.renameErr
	}
	if err := os.Rename(f.disk(from), f.disk(to)); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.published = append(f.published, to)
	return nil
}
func (f *testPolarRestoreFS) Remove(_ context.Context, name string) error {
	return os.Remove(f.disk(name))
}
func (f *testPolarRestoreFS) Close() error { f.closed = true; return f.unmountErr }

func newTestPolarRestore(t *testing.T) (*polarDBRestoreInterpreter, *testPolarRestoreFS, string) {
	t.Helper()
	f := &testPolarRestoreFS{root: t.TempDir()}
	require.NoError(t, f.Mkdir(t.Context(), "/vdb/restore/"+polarRestoreTemporaryDir))
	local := t.TempDir()
	return newPolarDBRestoreInterpreter(f, "/vdb/restore", local), f, local
}

func polarTestHeader(name, contents string) *tar.Header {
	return &tar.Header{Name: name, Size: int64(len(contents)), Mode: 0600, Typeflag: tar.TypeReg}
}

func TestPolarRestoreRoutesAndPublishesControlLast(t *testing.T) {
	p, f, local := newTestPolarRestore(t)
	control := strings.Repeat("c", pgControlSize)
	require.NoError(t, p.interpret(t.Context(), strings.NewReader(control), polarTestHeader(PolarDBDirectPgControlPath, control)))
	require.NoFileExists(t, f.disk("/vdb/restore/global/pg_control"))
	for _, name := range []string{"/PG_VERSION", "/backup_label", "/polar_shared_data/base/1/42"} {
		require.NoError(t, p.interpret(t.Context(), strings.NewReader("data"), polarTestHeader(name, "data")))
	}
	require.NoDirExists(t, filepath.Join(local, "polar_shared_data"))
	require.FileExists(t, filepath.Join(local, "PG_VERSION"))
	got, err := os.ReadFile(f.disk("/vdb/restore/base/1/42"))
	require.NoError(t, err)
	require.Equal(t, "data", string(got))
	require.NoError(t, p.finish(t.Context()))
	require.Equal(t, "/vdb/restore/global/pg_control", f.published[len(f.published)-1])
	require.NoDirExists(t, filepath.Join(f.root, polarRestoreTemporaryDir))
}

// trickleReader mimics decompressing readers that return short chunks.
type trickleReader struct {
	data  []byte
	chunk int
}

func (r *trickleReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := min(len(p), r.chunk, len(r.data))
	n = copy(p, r.data[:n])
	r.data = r.data[n:]
	return n, nil
}

func TestPolarRestoreCoalescesWriteChunks(t *testing.T) {
	p, f, _ := newTestPolarRestore(t)
	sizes := []int{}
	f.recordWrites = &sizes
	total := 2*polarRestoreWriteBufferSize + 333
	data := make([]byte, total)
	for i := range data {
		data[i] = byte(i)
	}
	header := polarTestHeader("/polar_shared_data/base/1/42", string(data))
	require.NoError(t, p.interpret(t.Context(), &trickleReader{data: data, chunk: 64 << 10}, header))
	require.Equal(t, []int{polarRestoreWriteBufferSize, polarRestoreWriteBufferSize, 333}, sizes)
	got, err := os.ReadFile(f.disk("/vdb/restore/base/1/42"))
	require.NoError(t, err)
	require.Equal(t, data, got)
}

func TestPolarRestoreReaderProgress(t *testing.T) {
	b := make([]byte, 8)
	stall := &trickleReader{data: []byte("x"), chunk: 0}
	r := newPolarRestoreReader(t.Context(), io.MultiReader(strings.NewReader("a"), stall))
	n, err := r.Read(b)
	require.ErrorIs(t, err, io.ErrNoProgress)
	require.Equal(t, 1, n)
	require.Equal(t, byte('a'), b[0])

	r.reader = io.MultiReader(strings.NewReader("bc"), iotest.ErrReader(io.ErrUnexpectedEOF))
	n, err = r.Read(b)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Equal(t, "bc", string(b[:n]))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r.checkCanceled = ctx.Err
	r.reader = polarReaderFunc(func(p []byte) (int, error) {
		cancel()
		return copy(p, "d"), nil
	})
	n, err = r.Read(b)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, "d", string(b[:n]))
}

type polarReaderFunc func([]byte) (int, error)

func (f polarReaderFunc) Read(b []byte) (int, error) { return f(b) }

func TestPolarRestoreRejectsUnsafeEntries(t *testing.T) {
	for _, name := range []string{"../escape", "/polar_shared_data/../escape", "/polar_shared_data/base/../../escape", "//absolute", "bad\\name", "/polar_shared_data/.wal-g-restore/1", "/polar_shared_data/.wal-g-pg_control"} {
		t.Run(name, func(t *testing.T) {
			p, _, _ := newTestPolarRestore(t)
			require.Error(t, p.interpret(t.Context(), strings.NewReader("x"), polarTestHeader(name, "x")))
		})
	}
	for _, kind := range []byte{tar.TypeSymlink, tar.TypeLink, tar.TypeFifo, tar.TypeChar} {
		p, _, _ := newTestPolarRestore(t)
		require.Error(t, p.interpret(t.Context(), strings.NewReader(""), &tar.Header{Name: "/polar_shared_data/base/link", Typeflag: kind, Linkname: "/outside"}))
	}
}

func TestPolarRestoreFailuresDoNotPublishFile(t *testing.T) {
	for _, failure := range []string{"short", "read", "close", "rename", "cancel"} {
		t.Run(failure, func(t *testing.T) {
			p, f, _ := newTestPolarRestore(t)
			ctx := t.Context()
			var reader io.Reader = strings.NewReader("data")
			switch failure {
			case "short":
				reader = strings.NewReader("x")
			case "read":
				reader = iotest.ErrReader(io.ErrUnexpectedEOF)
			case "close":
				f.closeFileErr = io.ErrClosedPipe
			case "rename":
				f.renameErr = io.ErrClosedPipe
			case "cancel":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			require.Error(t, p.interpret(ctx, reader, polarTestHeader("/polar_shared_data/base/1/42", "data")))
			require.NoFileExists(t, f.disk("/vdb/restore/base/1/42"))
			require.NoFileExists(t, f.disk("/vdb/restore/global/pg_control"))
		})
	}
}

func TestPolarRestoreRetryAndConcurrentFiles(t *testing.T) {
	p, f, _ := newTestPolarRestore(t)
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			name := fmt.Sprintf("/polar_shared_data/base/1/%d", i)
			errs <- p.interpret(t.Context(), strings.NewReader("data"), polarTestHeader(name, "data"))
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	// Replaying a tar after a download failure must replace a complete file.
	require.NoError(t, p.interpret(t.Context(), strings.NewReader("retry"), polarTestHeader("/polar_shared_data/base/1/0", "retry")))
	data, err := os.ReadFile(f.disk("/vdb/restore/base/1/0"))
	require.NoError(t, err)
	require.Equal(t, "retry", string(data))
	require.ErrorContains(t, p.finish(t.Context()), "no PolarDB shared pg_control")
}

func TestPolarRestoreRootValidation(t *testing.T) {
	for _, root := range []string{"/", "/vdb", "/vdb/", "/vdb/../x", "/vdb//x", "vdb/x", "/vdb/./x"} {
		_, err := polarRestoreRoot(root)
		require.Error(t, err, root)
	}
	root, err := polarRestoreRoot("/vdb/new/")
	require.NoError(t, err)
	require.Equal(t, "/vdb/new", root)
}

func makePolarRestoreBackup(t *testing.T) Backup {
	t.Helper()
	backup, err := NewBackup(storagefs.NewFolder(t.TempDir(), ""), "base_000000010000000000000001")
	require.NoError(t, err)
	backup.SentinelDto = &BackupSentinelDto{}
	backup.FilesMetadataDto = &FilesMetadataDto{}
	for _, part := range []struct{ name, path, data string }{
		{"part_001.tar", "/polar_shared_data/base/1/42", "relation"},
		{"part_002.tar", "/PG_VERSION", "17"},
		{"backup_label.tar", "/backup_label", "label"},
		{"pg_control.tar", PolarDBDirectPgControlPath, strings.Repeat("c", pgControlSize)},
	} {
		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		require.NoError(t, tw.WriteHeader(polarTestHeader(part.path, part.data)))
		_, err = io.WriteString(tw, part.data)
		require.NoError(t, err)
		require.NoError(t, tw.Close())
		require.NoError(t, backup.GetTarPartitionFolder().PutObject(t.Context(), part.name, &buf))
	}
	return backup
}

func TestPolarRestoreFetchStreamsArchives(t *testing.T) {
	backup := makePolarRestoreBackup(t)
	local := t.TempDir()
	f := &testPolarRestoreFS{root: t.TempDir()}
	err := fetchPolarDBBackup(t.Context(), backup, local, "/vdb/restore", func(context.Context, string) (polarDBRestoreFS, error) { return f, nil })
	require.NoError(t, err)
	require.True(t, f.closed)
	require.NoDirExists(t, filepath.Join(local, "polar_shared_data"))
	require.FileExists(t, filepath.Join(local, "backup_label"))
	require.FileExists(t, f.disk("/vdb/restore/base/1/42"))
	require.FileExists(t, f.disk("/vdb/restore/global/pg_control"))
}

func TestPolarRestoreDisconnectAfterPublication(t *testing.T) {
	for _, tc := range []struct {
		name       string
		unmountErr error
		controlErr error
		wantErr    error
	}{
		{"secondary timeout", errPolarDisconnectTimeout, nil, nil},
		{"other timeout", context.DeadlineExceeded, nil, context.DeadlineExceeded},
		{"mixed errors", errors.Join(errPolarDisconnectTimeout, io.ErrClosedPipe), nil, io.ErrClosedPipe},
		{"failed publication", errPolarDisconnectTimeout, io.ErrClosedPipe, io.ErrClosedPipe},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &testPolarRestoreFS{root: t.TempDir(), unmountErr: tc.unmountErr, controlErr: tc.controlErr}
			err := fetchPolarDBBackup(t.Context(), makePolarRestoreBackup(t), t.TempDir(), "/vdb/restore",
				func(context.Context, string) (polarDBRestoreFS, error) { return f, nil })
			require.ErrorIs(t, err, tc.wantErr)
			require.True(t, f.closed)
			if tc.controlErr != nil {
				require.ErrorIs(t, err, tc.unmountErr)
				require.NoFileExists(t, f.disk("/vdb/restore/global/pg_control"))
			} else {
				require.FileExists(t, f.disk("/vdb/restore/global/pg_control"))
			}
		})
	}
}

func TestPolarRestoreRejectsBeforeMount(t *testing.T) {
	for _, kind := range []string{"delta", "tablespace", "local nonempty"} {
		t.Run(kind, func(t *testing.T) {
			backup := makePolarRestoreBackup(t)
			local := t.TempDir()
			switch kind {
			case "delta":
				parent := "base_old"
				lsn := LSN(1)
				backup.SentinelDto.IncrementFrom = &parent
				backup.SentinelDto.IncrementFromLSN = &lsn
			case "tablespace":
				spec := NewTablespaceSpec(local)
				spec.addTablespace("123", "/outside")
				backup.SentinelDto.TablespaceSpec = &spec
			case "local nonempty":
				require.NoError(t, os.WriteFile(filepath.Join(local, "keep"), []byte("original"), 0600))
			}
			called := false
			err := fetchPolarDBBackup(t.Context(), backup, local, "/vdb/restore", func(context.Context, string) (polarDBRestoreFS, error) {
				called = true
				return nil, errors.New("unexpected mount")
			})
			require.Error(t, err)
			require.False(t, called)
		})
	}
}

func TestPolarRestoreMountFailureLeavesLocalEmpty(t *testing.T) {
	local := t.TempDir()
	err := fetchPolarDBBackup(t.Context(), makePolarRestoreBackup(t), local, "/vdb/restore", func(context.Context, string) (polarDBRestoreFS, error) { return nil, errors.New("mount refused") })
	require.ErrorContains(t, err, "mount refused")
	entries, err := os.ReadDir(local)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestPolarRestoreExistingClaimPreventsExtraction(t *testing.T) {
	_, f, local := newTestPolarRestore(t)
	err := fetchPolarDBBackup(t.Context(), makePolarRestoreBackup(t), local, "/vdb/restore",
		func(context.Context, string) (polarDBRestoreFS, error) { return f, nil })
	require.ErrorContains(t, err, "create PolarDB restore temporary directory")
	require.True(t, f.closed)
	entries, err := os.ReadDir(local)
	require.NoError(t, err)
	require.Empty(t, entries)
	require.Empty(t, f.published)
	require.DirExists(t, f.disk("/vdb/restore/"+polarRestoreTemporaryDir))
}

var _ internal.TarInterpreter = polarTarHandler(nil)

func TestPolarRestoreCorruptControlTarNeverPublishes(t *testing.T) {
	t.Setenv(conf.DownloadConcurrencySetting, "1")
	t.Setenv(conf.DownloadFileRetriesSetting, "0")
	backup := makePolarRestoreBackup(t)
	// Keep only the failing sequential archive to avoid the generic
	// extractor's backoff after a partially successful batch.
	require.NoError(t, backup.GetTarPartitionFolder().DeleteObjects(t.Context(), []storage.Object{
		storage.NewLocalObject("backup_label.tar", time.Time{}, 0),
	}))
	var buf bytes.Buffer
	w := tar.NewWriter(&buf)
	control := strings.Repeat("c", pgControlSize)
	require.NoError(t, w.WriteHeader(polarTestHeader(PolarDBDirectPgControlPath, control)))
	_, err := io.WriteString(w, control)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	// pg_control is read successfully, but the next header is corrupt.
	data := append(append([]byte{}, buf.Bytes()[:buf.Len()-1024]...), bytes.Repeat([]byte{1}, 512)...)
	require.NoError(t, backup.GetTarPartitionFolder().PutObject(t.Context(), "pg_control.tar", bytes.NewReader(data)))
	f := &testPolarRestoreFS{root: t.TempDir()}
	err = fetchPolarDBBackup(t.Context(), backup, t.TempDir(), "/vdb/restore", func(context.Context, string) (polarDBRestoreFS, error) { return f, nil })
	require.Error(t, err)
	require.True(t, f.closed)
	require.NoFileExists(t, f.disk("/vdb/restore/global/pg_control"))
}

type polarRestoreBlockingReader struct {
	entered chan struct{}
	release chan struct{}
}

func (r *polarRestoreBlockingReader) Read(b []byte) (int, error) {
	close(r.entered)
	<-r.release
	return copy(b, "data"), io.EOF
}

func TestPolarRestoreStopDrainsActiveWrites(t *testing.T) {
	p, f, _ := newTestPolarRestore(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reader := &polarRestoreBlockingReader{entered: make(chan struct{}), release: make(chan struct{})}
	defer func() {
		select {
		case <-reader.release:
		default:
			close(reader.release)
		}
	}()
	written := make(chan error, 1)
	go func() {
		written <- p.interpret(ctx, reader, polarTestHeader("/polar_shared_data/base/1/42", "data"))
	}()
	<-reader.entered
	cancel()
	stopped := make(chan struct{})
	go func() { p.stop(); close(stopped) }()
	require.Eventually(t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.stopped
	}, time.Second, time.Millisecond)
	select {
	case <-stopped:
		t.Fatal("stop returned while a writer was active")
	default:
	}
	require.ErrorContains(t, p.interpret(t.Context(), strings.NewReader("data"), polarTestHeader("PG_VERSION", "data")), "closed")
	close(reader.release)
	require.ErrorIs(t, <-written, context.Canceled)
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("stop did not finish after the writer exited")
	}
	require.NoFileExists(t, f.disk("/vdb/restore/base/1/42"))
}

func TestPolarRestoreControlValidation(t *testing.T) {
	p, _, _ := newTestPolarRestore(t)
	require.Error(t, p.interpret(t.Context(), strings.NewReader("bad"), polarTestHeader(PolarDBDirectPgControlPath, "bad")))
	first := strings.Repeat("a", pgControlSize)
	second := strings.Repeat("b", pgControlSize)
	require.NoError(t, p.interpret(t.Context(), strings.NewReader(first), polarTestHeader(PolarDBDirectPgControlPath, first)))
	require.NoError(t, p.interpret(t.Context(), strings.NewReader(first), polarTestHeader(PolarDBDirectPgControlPath, first)))
	require.ErrorContains(t, p.interpret(t.Context(), strings.NewReader(second), polarTestHeader(PolarDBDirectPgControlPath, second)), "conflicting")
}
