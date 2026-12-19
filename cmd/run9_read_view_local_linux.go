//go:build linux

package cmd

import (
	"container/heap"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"

	"github.com/juicedata/juicefs/pkg/fs"
	"github.com/juicedata/juicefs/pkg/meta"
	"golang.org/x/sys/unix"
)

// run9LocalReader reads an immutable ext4 projection. With disk, it reads
// regular files from the disk image instead; see run9DiskExtents.
//
// Every path resolves in one openat2 call confined to root, as the guest
// resolves it. The projection is a single-threaded FUSE filesystem, so this
// matters for speed: os.Root opens each ancestor directory in turn, and each
// open is a request to the projection, where the kernel's own walk finds the
// ancestors in its dentry cache.
type run9LocalReader struct {
	root *os.File
	disk *run9DiskExtents
}

// openRun9LocalReader opens the projection at path. A nonzero extents is the
// descriptor of the disk's extent parser, and image the disk it parses.
func openRun9LocalReader(path, image string, extents int) (run9ReadFilesystem, func(), error) {
	root, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	reader := &run9LocalReader{root: root}
	if extents != 0 {
		if reader.disk, err = openRun9DiskExtents(image, extents); err != nil {
			_ = root.Close()
			return nil, nil, err
		}
	}
	return reader, func() {
		_ = root.Close()
		if reader.disk != nil {
			_ = reader.disk.Close()
		}
	}, nil
}

// open resolves path inside the root with flags. Symlinks, absolute or
// relative, resolve inside the root, which ".." cannot leave either.
func (v *run9LocalReader) open(path string, flags int) (*os.File, syscall.Errno) {
	name, e := localReaderPath(path)
	if e != 0 {
		return nil, e
	}
	how := unix.OpenHow{Flags: uint64(flags | unix.O_CLOEXEC), Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS}
	var fd int
	if err := ignoringEINTR(func() (err error) { fd, err = unix.Openat2(int(v.root.Fd()), name, &how); return err }); err != nil {
		return nil, localReadErr(err)
	}
	return os.NewFile(uintptr(fd), name), 0
}

func localReaderPath(path string) (string, syscall.Errno) {
	if path == run9ReadViewRoot {
		return ".", 0
	}
	relative, ok := strings.CutPrefix(path, run9ReadViewRoot+"/")
	if !ok {
		return "", syscall.ENOENT
	}
	return relative, 0
}

func localReadErr(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno
	}
	return syscall.EIO
}

// fstatLocal stats the open file f, named name. f may be an O_PATH descriptor.
func fstatLocal(f *os.File, name string) (*fs.FileStat, syscall.Errno) {
	var stat unix.Stat_t
	if err := ignoringEINTR(func() error { return unix.Fstat(int(f.Fd()), &stat) }); err != nil {
		return nil, localReadErr(err)
	}
	return localFileStat(name, &stat)
}

// localFileStat describes stat as the file name.
func localFileStat(name string, stat *unix.Stat_t) (*fs.FileStat, syscall.Errno) {
	var typ uint8
	switch stat.Mode & syscall.S_IFMT {
	case syscall.S_IFREG:
		typ = meta.TypeFile
	case syscall.S_IFDIR:
		typ = meta.TypeDirectory
	case syscall.S_IFLNK:
		typ = meta.TypeSymlink
	case syscall.S_IFBLK:
		typ = meta.TypeBlockDev
	case syscall.S_IFCHR:
		typ = meta.TypeCharDev
	case syscall.S_IFIFO:
		typ = meta.TypeFIFO
	case syscall.S_IFSOCK:
		typ = meta.TypeSocket
	default:
		return nil, syscall.EIO
	}
	attr := meta.Attr{Typ: typ, Mode: uint16(stat.Mode & 07777), Uid: stat.Uid, Gid: stat.Gid, Length: uint64(stat.Size), Nlink: uint32(stat.Nlink), Rdev: uint32(stat.Rdev), Mtime: stat.Mtim.Sec, Mtimensec: uint32(stat.Mtim.Nsec), Ctime: stat.Ctim.Sec, Ctimensec: uint32(stat.Ctim.Nsec), Atime: stat.Atim.Sec, Atimensec: uint32(stat.Atim.Nsec), Full: true}
	return fs.AttrToFileInfo(meta.Ino(stat.Ino), &attr).WithName(name), 0
}

// ignoringEINTR retries a system call that a signal, such as the Go
// runtime's preemption, interrupted while it waited on the projection.
func ignoringEINTR(call func() error) error {
	for {
		if err := call(); err != unix.EINTR {
			return err
		}
	}
}

func (v *run9LocalReader) Lstat(_ meta.Context, path string) (*fs.FileStat, syscall.Errno) {
	f, e := v.open(path, unix.O_PATH|unix.O_NOFOLLOW)
	if e != 0 {
		return nil, e
	}
	defer f.Close()
	name, _ := localReaderPath(path)
	return fstatLocal(f, filepath.Base(name))
}

func (v *run9LocalReader) Readlink(_ meta.Context, path string) ([]byte, syscall.Errno) {
	f, e := v.open(path, unix.O_PATH|unix.O_NOFOLLOW)
	if e != 0 {
		return nil, e
	}
	defer f.Close()
	// An empty name reads the link f itself.
	for size := 256; ; size *= 2 {
		target := make([]byte, size)
		var n int
		err := ignoringEINTR(func() (err error) { n, err = unix.Readlinkat(int(f.Fd()), "", target); return err })
		if err != nil {
			return nil, localReadErr(err)
		}
		if n < size {
			return target[:n], 0
		}
	}
}

func (v *run9LocalReader) OpenRead(_ meta.Context, path string) (io.ReadSeekCloser, syscall.Errno) {
	if v.disk != nil {
		direct, e := v.openDirect(path)
		if e != 0 {
			return nil, e
		}
		if direct != nil {
			return direct, 0
		}
	}
	f, e := v.open(path, unix.O_RDONLY)
	if e != 0 {
		return nil, e
	}
	return f, 0
}

// openDirect opens path for reading from the disk image, or returns nil for a
// file the image cannot serve. It finds the inode without opening the file in
// the projection, which only an unmapped file needs.
func (v *run9LocalReader) openDirect(path string) (*run9DirectFile, syscall.Errno) {
	located, e := v.open(path, unix.O_PATH)
	if e != 0 {
		return nil, e
	}
	stat, e := fstatLocal(located, "")
	_ = located.Close()
	if e != 0 || stat.Attr().Typ != meta.TypeFile || stat.Size() == 0 {
		return nil, e
	}
	// The projection resolved the path inside the sandbox; the image holds
	// the same inode, since a clean disk is projected without replay.
	m, err := v.disk.lookup(uint64(stat.Inode()), stat.Size())
	if err != nil {
		logger.Errorf("map extents of %s: %s", path, err)
		return nil, syscall.EIO
	}
	if m == nil {
		return nil, 0
	}
	return &run9DirectFile{disk: v.disk, m: m}, 0
}

// ReadAheadDirectory reads the blocks of the directory stat describes in the
// background, when the image is read directly.
func (v *run9LocalReader) ReadAheadDirectory(_ string, stat *fs.FileStat) {
	if v.disk != nil {
		v.disk.readAheadDirectory(uint64(stat.Inode()), stat.Size())
	}
}

// Directory order in ext4 is not lexical. Keep only one response page while
// scanning, so a large immutable directory cannot exhaust the reader's memory.
type readNames []string

func (h readNames) Len() int           { return len(h) }
func (h readNames) Less(i, j int) bool { return h[i] > h[j] }
func (h readNames) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *readNames) Push(v any)        { *h = append(*h, v.(string)) }
func (h *readNames) Pop() any          { v := (*h)[len(*h)-1]; *h = (*h)[:len(*h)-1]; return v }

func (v *run9LocalReader) ReadDirPage(ctx meta.Context, path string, limit int, cursor string) ([]*fs.FileStat, string, syscall.Errno) {
	if limit < 1 || limit > 10000 {
		return nil, "", syscall.EINVAL
	}
	f, e := v.open(path, unix.O_RDONLY|unix.O_DIRECTORY)
	if e != 0 {
		return nil, "", e
	}
	defer f.Close()
	var names readNames
	more := false
	for {
		if ctx.Canceled() {
			return nil, "", syscall.EINTR
		}
		batch, err := f.Readdirnames(256)
		for _, n := range batch {
			if n <= cursor {
				continue
			}
			if len(names) < limit {
				heap.Push(&names, n)
				continue
			}
			more = true
			if n < names[0] {
				names[0] = n
				heap.Fix(&names, 0)
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, "", localReadErr(err)
		}
	}
	sort.Strings(names)
	entries := make([]*fs.FileStat, 0, len(names))
	// Stat each name relative to its open directory: one name cannot
	// traverse a symlink, and no ancestor is resolved again.
	for _, n := range names {
		var stat unix.Stat_t
		if err := ignoringEINTR(func() error { return unix.Fstatat(int(f.Fd()), n, &stat, unix.AT_SYMLINK_NOFOLLOW) }); err != nil {
			return nil, "", localReadErr(err)
		}
		entry, e := localFileStat(n, &stat)
		if e != 0 {
			return nil, "", e
		}
		entries = append(entries, entry)
	}
	next := ""
	if more {
		next = names[len(names)-1]
	}
	return entries, next, 0
}
