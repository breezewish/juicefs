//go:build linux

package cmd

import (
	"bytes"
	"encoding/binary"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type fakeExtent struct {
	Logical, Physical uint64
	Blocks, Flags     uint32
}

// fakeExtentParser serves the extent parser protocol for one inode map and
// returns the descriptor the reader inherits.
func fakeExtentParser(t *testing.T, hello string, status uint32, size uint64, extents []fakeExtent) int {
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	require.NoError(t, err)
	parser := os.NewFile(uintptr(fds[1]), "parser")
	t.Cleanup(func() { _ = parser.Close() })
	go func() {
		_, _ = parser.Write([]byte(hello))
		_ = binary.Write(parser, binary.LittleEndian, uint32(4096))
		var ino uint32
		for binary.Read(parser, binary.LittleEndian, &ino) == nil {
			_ = binary.Write(parser, binary.LittleEndian, struct {
				Status uint32
				Size   uint64
				Count  uint32
			}{status, size, uint32(len(extents))})
			_ = binary.Write(parser, binary.LittleEndian, extents)
		}
	}()
	return fds[0]
}

// diskImage writes 64 blocks; every byte of block n is n.
func diskImage(t *testing.T) string {
	image := filepath.Join(t.TempDir(), "disk")
	var data []byte
	for block := range 64 {
		data = append(data, bytes.Repeat([]byte{byte(block)}, 4096)...)
	}
	require.NoError(t, os.WriteFile(image, data, 0600))
	return image
}

func TestDirectReadFollowsExtentsAndZeroesHoles(t *testing.T) {
	const size = 10*4096 + 100
	extents := []fakeExtent{
		{Logical: 0, Physical: 20, Blocks: 3},
		{Logical: 5, Physical: 40, Blocks: 2, Flags: 1}, // Unwritten.
		{Logical: 7, Physical: 50, Blocks: 4},
	}
	disk, err := openRun9DiskExtents(diskImage(t), fakeExtentParser(t, "R9X1", 0, size, extents))
	require.NoError(t, err)
	defer disk.Close()
	m, err := disk.lookup(12, size)
	require.NoError(t, err)
	var want []byte
	for _, block := range []int{20, 21, 22, -1, -1, -1, -1, 50, 51, 52} {
		fill := byte(0)
		if block >= 0 {
			fill = byte(block)
		}
		want = append(want, bytes.Repeat([]byte{fill}, 4096)...)
	}
	want = append(want, bytes.Repeat([]byte{53}, 100)...)

	small, err := io.ReadAll(io.LimitReader(&run9DirectFile{disk: disk, m: m}, size+1)) // 512-byte reads use read-ahead.
	require.NoError(t, err)
	require.Equal(t, want, small)
	large := make([]byte, run9DirectReadChunk)
	n, err := (&run9DirectFile{disk: disk, m: m}).Read(large)
	require.NoError(t, err)
	require.Equal(t, want, large[:n])
	part := make([]byte, 8192)
	n, err = (&run9DirectFile{disk: disk, m: m}).ReadAt(part, 2*4096+10)
	require.NoError(t, err)
	require.Equal(t, want[2*4096+10:4*4096+10], part[:n])
	n, err = (&run9DirectFile{disk: disk, m: m}).ReadAt(part, size-100)
	require.Equal(t, io.EOF, err) // A short ReadAt reports why.
	require.Equal(t, want[size-100:], part[:n])
	f := &run9DirectFile{disk: disk, m: m}
	_, err = f.Seek(-100, io.SeekEnd)
	require.NoError(t, err)
	tail, err := io.ReadAll(f)
	require.NoError(t, err)
	require.Equal(t, want[size-100:], tail)
}

func TestDirectReadRefusesExtentsOutsideTheImage(t *testing.T) {
	refused := map[string]struct {
		size    uint64
		extents []fakeExtent
	}{
		"past the end":        {8192, []fakeExtent{{Logical: 0, Physical: 63, Blocks: 2}}},
		"huge physical block": {8192, []fakeExtent{{Logical: 0, Physical: 1 << 62, Blocks: 1}}},
		"physical overlap":    {8192, []fakeExtent{{Logical: 0, Physical: 10, Blocks: 2}, {Logical: 4, Physical: 11, Blocks: 1}}},
		"logical overlap":     {8192, []fakeExtent{{Logical: 0, Physical: 10, Blocks: 2}, {Logical: 1, Physical: 20, Blocks: 1}}},
		"empty extent":        {8192, []fakeExtent{{Logical: 0, Physical: 10, Blocks: 0}}},
		"size mismatch":       {4097, []fakeExtent{{Logical: 0, Physical: 10, Blocks: 2}}},
	}
	for name, c := range refused {
		t.Run(name, func(t *testing.T) {
			disk, err := openRun9DiskExtents(diskImage(t), fakeExtentParser(t, "R9X1", 0, c.size, c.extents))
			require.NoError(t, err)
			defer disk.Close()
			_, err = disk.lookup(12, 8192)
			require.Error(t, err)
		})
	}
}

func TestDirectReadDefersToTheProjection(t *testing.T) {
	disk, err := openRun9DiskExtents(diskImage(t), fakeExtentParser(t, "R9X1", 1, 4096, nil))
	require.NoError(t, err)
	defer disk.Close()
	m, err := disk.lookup(12, 4096)
	require.NoError(t, err)
	require.Nil(t, m, "an ineligible inode reads through ext4")

	damaged, err := openRun9DiskExtents(diskImage(t), fakeExtentParser(t, "R9X1", 2, 4096, nil))
	require.NoError(t, err)
	defer damaged.Close()
	_, err = damaged.lookup(12, 4096)
	require.ErrorContains(t, err, "damaged")

	replayed, err := openRun9DiskExtents(diskImage(t), fakeExtentParser(t, "R9X0", 0, 0, nil))
	require.NoError(t, err)
	require.Nil(t, replayed, "a replayed disk reads every file through ext4")
}

// A failed exchange leaves the rest of its reply on the connection, so no
// later lookup may take that reply for its own.
func TestDirectReadStopsAfterAFailedExchange(t *testing.T) {
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	require.NoError(t, err)
	parser := os.NewFile(uintptr(fds[1]), "parser")
	t.Cleanup(func() { _ = parser.Close() })
	go func() {
		_, _ = parser.Write([]byte("R9X1"))
		_ = binary.Write(parser, binary.LittleEndian, uint32(4096))
		var ino uint32
		_ = binary.Read(parser, binary.LittleEndian, &ino)
		// Too many extents: the reader stops after this header.
		_ = binary.Write(parser, binary.LittleEndian, struct {
			Status uint32
			Size   uint64
			Count  uint32
		}{0, 4096, run9DirectReadMaxExtents + 1})
		_ = binary.Write(parser, binary.LittleEndian, struct {
			Status uint32
			Size   uint64
			Count  uint32
		}{0, 4096, 1})
		_ = binary.Write(parser, binary.LittleEndian, fakeExtent{Logical: 0, Physical: 20, Blocks: 1})
	}()
	disk, err := openRun9DiskExtents(diskImage(t), fds[0])
	require.NoError(t, err)
	defer disk.Close()
	_, err = disk.lookup(12, 4096)
	require.ErrorContains(t, err, "too large")
	m, err := disk.lookup(13, 4096)
	require.ErrorContains(t, err, "too large")
	require.Nil(t, m)
}

// An archive reads each subdirectory ahead of the walk: it asks the extent
// parser to map the directory, so that its blocks can be read in parallel
// before the projection lists it.
func TestArchiveReadsSubdirectoriesAhead(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "out", "a", "b"), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "out", "a", "b", "file"), []byte("data"), 0644))
	inode := func(name string) uint32 {
		var stat syscall.Stat_t
		require.NoError(t, syscall.Lstat(filepath.Join(dir, name), &stat))
		return uint32(stat.Ino)
	}
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	require.NoError(t, err)
	parser := os.NewFile(uintptr(fds[1]), "parser")
	t.Cleanup(func() { _ = parser.Close() })
	requested := make(chan uint32, 16)
	go func() {
		_, _ = parser.Write([]byte("R9X1"))
		_ = binary.Write(parser, binary.LittleEndian, uint32(4096))
		var ino uint32
		for binary.Read(parser, binary.LittleEndian, &ino) == nil {
			requested <- ino
			// Status 1: nothing to read ahead, and files read through the projection.
			_ = binary.Write(parser, binary.LittleEndian, struct {
				Status uint32
				Size   uint64
				Count  uint32
			}{1, 0, 0})
		}
	}()
	view, closeView, err := openRun9LocalReader(dir, diskImage(t), fds[0])
	require.NoError(t, err)
	defer closeView()
	server := httptest.NewServer(&run9ReadViewHandler{fs: view, generation: 1})
	defer server.Close()

	entries, _ := readRun9ReadViewArchive(t, server.URL+"/out?archive=tar")

	require.Equal(t, []byte("data"), entries["out/a/b/file"].data)
	seen := map[uint32]bool{}
	require.Eventually(t, func() bool {
		for len(requested) > 0 {
			seen[<-requested] = true
		}
		return seen[inode("out/a")] && seen[inode("out/a/b")]
	}, 10*time.Second, 10*time.Millisecond)
}
