//go:build linux

package cmd

import (
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLocalReadViewUsesLinuxNamesAndStablePages(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "z"), []byte("payload"), 0600))
	require.NoError(t, os.Symlink("z", filepath.Join(dir, "a")))
	require.NoError(t, syscall.Mkfifo(filepath.Join(dir, "fifo"), 0600))
	view, closeView, err := openRun9LocalReader(dir, "", 0)
	require.NoError(t, err)
	defer closeView()
	ctx := run9ReadViewContext(t.Context())
	first, cursor, errno := view.ReadDirPage(ctx, "/rootfs", 2, "")
	require.Zero(t, errno)
	require.Len(t, first, 2)
	require.Equal(t, "a", first[0].Name())
	require.Equal(t, "fifo", cursor)
	last, cursor, errno := view.ReadDirPage(ctx, "/rootfs", 2, cursor)
	require.Zero(t, errno)
	require.Len(t, last, 1)
	require.Equal(t, "z", last[0].Name())
	require.Empty(t, cursor)
	_, _, errno = view.ReadDirPage(ctx, "/rootfs/fifo", 1, "")
	require.Equal(t, syscall.ENOTDIR, errno)
	target, errno := view.Readlink(ctx, "/rootfs/a")
	require.Zero(t, errno)
	require.Equal(t, []byte("z"), target)
	f, errno := view.OpenRead(ctx, "/rootfs/z")
	require.Zero(t, errno)
	defer f.Close()
	_, err = f.Seek(2, io.SeekStart)
	require.NoError(t, err)
	buf, err := io.ReadAll(f)
	require.NoError(t, err)
	require.Equal(t, []byte("yload"), buf)
}

func TestLocalReadViewResolvesSymlinksInsideRoot(t *testing.T) {
	parent := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(parent, "secret"), []byte("outside"), 0600))
	dir := filepath.Join(parent, "root")
	require.NoError(t, os.Mkdir(dir, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "secret"), []byte("inside"), 0600))
	require.NoError(t, os.Symlink(filepath.Join(parent, "secret"), filepath.Join(dir, "absolute")))
	require.NoError(t, os.Symlink("../secret", filepath.Join(dir, "relative")))
	view, closeView, err := openRun9LocalReader(dir, "", 0)
	require.NoError(t, err)
	defer closeView()
	ctx := run9ReadViewContext(t.Context())
	// As in the guest, an absolute target starts at the root.
	_, errno := view.OpenRead(ctx, "/rootfs/absolute")
	require.Equal(t, syscall.ENOENT, errno)
	// As in the guest, ".." at the root stays there.
	f, errno := view.OpenRead(ctx, "/rootfs/relative")
	require.Zero(t, errno)
	defer f.Close()
	data, err := io.ReadAll(f)
	require.NoError(t, err)
	require.Equal(t, []byte("inside"), data)
}

func TestLocalReadViewGuestStatComesFromExt4(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "private")
	require.NoError(t, os.WriteFile(file, nil, 0600))
	require.NoError(t, syscall.Setxattr(file, run9OverrideStatXattr, []byte("123:456:0777"), 0))
	view, closeView, err := openRun9LocalReader(dir, "", 0)
	require.NoError(t, err)
	defer closeView()
	ctx := run9ReadViewContext(t.Context())
	stat, errno := view.Lstat(ctx, "/rootfs/private")
	require.Zero(t, errno)
	guest, err := run9ReadViewGuest(view, ctx, "/rootfs/private", stat)
	require.NoError(t, err)
	require.Equal(t, run9ReadViewGuestStat{uid: uint32(os.Getuid()), gid: uint32(os.Getgid()), mode: 0600}, guest)
}
