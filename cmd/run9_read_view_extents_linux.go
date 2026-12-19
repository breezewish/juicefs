//go:build linux

package cmd

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"slices"
	"sort"
	"sync"
	"time"
)

const (
	// A sequential reader keeps run9DirectReadAhead chunks in flight.
	run9DirectReadChunk = 2 << 20
	run9DirectReadAhead = 8
	// Bounds the parser's reply; it reports larger maps as ineligible.
	run9DirectReadMaxExtents = 1 << 20
	// Bound the cached maps by count and by their extents in total, since
	// guest metadata can make every map as large as the parser allows.
	run9DirectReadMaps          = 64
	run9DirectReadCachedExtents = run9DirectReadMaxExtents
	run9DirectReadTimeout       = 30 * time.Second
	// Directory read-ahead keeps at most run9DirectoryReadAheadQueue
	// directories waiting and run9DirectoryReadAheadReads reads of at most
	// run9DirectoryReadAheadPiece bytes in flight per disk.
	run9DirectoryReadAheadQueue = 256
	run9DirectoryReadAheadReads = 16
	run9DirectoryReadAheadPiece = 256 << 10
)

var run9DirectReadChunks = sync.Pool{New: func() any { b := make([]byte, run9DirectReadChunk); return &b }}

// run9DiskExtents reads the regular files of one cleanly unmounted,
// immutable ext4 disk straight from its image, bypassing the single-threaded
// ext4 projection. The sandboxed parser on conn maps an inode to extents;
// this trusted side only bounds-checks each map against the image, so
// guest-controlled metadata can never name a byte outside it.
//
// It also reads directories ahead for the projection. The projection reads a
// directory's blocks one at a time, each a storage round trip on a cold disk,
// and a tree walk cannot list a directory before the one it is in. Reading
// the blocks of directories a walk is about to enter, in parallel, puts them
// in the image's page cache, which the projection reads through.
type run9DiskExtents struct {
	image     *os.File
	imageSize int64
	blockSize int64

	mu     sync.Mutex // Serializes requests on conn and guards the fields below.
	conn   net.Conn
	broken error // Set once an exchange fails; conn is then out of step.
	maps   map[uint64]*run9ExtentMap
	cached int // Extents held in maps.

	directories chan run9Directory // Queued for readDirectoriesAhead.
	closed      chan struct{}
}

type run9Directory struct {
	ino  uint64
	size int64
}

// run9ExtentMap lists the written extents of a file in logical order. Gaps,
// including unwritten extents, read as zeros.
type run9ExtentMap struct {
	size    int64
	extents []run9Extent
}

type run9Extent struct{ logical, physical, length int64 }

// openRun9DiskExtents returns nil when the disk needed a journal replay: its
// image then lacks committed metadata, and every file reads through ext4.
func openRun9DiskExtents(image string, fd int) (*run9DiskExtents, error) {
	file := os.NewFile(uintptr(fd), "extents")
	conn, err := net.FileConn(file)
	_ = file.Close()
	if err != nil {
		return nil, fmt.Errorf("extent parser connection: %w", err)
	}
	var hello [4]byte
	_ = conn.SetDeadline(time.Now().Add(run9DirectReadTimeout))
	if _, err := io.ReadFull(conn, hello[:]); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("extent parser hello: %w", err)
	}
	switch string(hello[:]) {
	case "R9X0":
		return nil, conn.Close()
	case "R9X1":
	default:
		_ = conn.Close()
		return nil, errors.New("invalid extent parser hello")
	}
	var blockSize uint32
	if err := binary.Read(conn, binary.LittleEndian, &blockSize); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if blockSize < 1024 || blockSize > 65536 || blockSize&(blockSize-1) != 0 {
		_ = conn.Close()
		return nil, fmt.Errorf("invalid ext4 block size %d", blockSize)
	}
	f, err := os.Open(image)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = conn.Close()
		_ = f.Close()
		return nil, err
	}
	d := &run9DiskExtents{image: f, imageSize: st.Size(), blockSize: int64(blockSize), conn: conn, maps: make(map[uint64]*run9ExtentMap),
		directories: make(chan run9Directory, run9DirectoryReadAheadQueue), closed: make(chan struct{})}
	go d.readDirectoriesAhead()
	return d, nil
}

func (d *run9DiskExtents) Close() error {
	close(d.closed)
	return errors.Join(d.conn.Close(), d.image.Close())
}

// readAheadDirectory queues directory ino, whose projected size is size, to
// be read ahead. It never waits: when the queue is full, the walk is far
// ahead of storage anyway and the projection reads the directory itself.
func (d *run9DiskExtents) readAheadDirectory(ino uint64, size int64) {
	select {
	case d.directories <- run9Directory{ino, size}:
	default:
	}
}

// readDirectoriesAhead maps each queued directory and reads its blocks,
// discarding the data. It drops errors: a directory it cannot read ahead is
// read by the projection, which reports any error to the walk.
func (d *run9DiskExtents) readDirectoriesAhead() {
	reads := make(chan struct{}, run9DirectoryReadAheadReads)
	for {
		var directory run9Directory
		select {
		case directory = <-d.directories:
		case <-d.closed:
			return
		}
		d.mu.Lock()
		m, err := d.exchange(directory.ino, directory.size)
		d.mu.Unlock()
		if err != nil || m == nil {
			continue
		}
		for _, e := range m.extents {
			for off := int64(0); off < e.length; off += run9DirectoryReadAheadPiece {
				reads <- struct{}{}
				go func(at, n int64) {
					defer func() { <-reads }()
					_, _ = d.image.ReadAt(make([]byte, n), at)
				}(e.physical+off, min(run9DirectoryReadAheadPiece, e.length-off))
			}
		}
	}
}

// lookup maps inode ino, whose projected size is size. It returns nil for a
// file the parser cannot map, which then reads through ext4.
func (d *run9DiskExtents) lookup(ino uint64, size int64) (*run9ExtentMap, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if m, ok := d.maps[ino]; ok {
		return m, nil
	}
	m, err := d.exchange(ino, size)
	if m == nil {
		return nil, err
	}
	if len(d.maps) == run9DirectReadMaps || d.cached+len(m.extents) > run9DirectReadCachedExtents {
		clear(d.maps)
		d.cached = 0
	}
	d.maps[ino] = m
	d.cached += len(m.extents)
	return m, nil
}

// exchange asks the parser for the map of regular file or directory ino and
// checks it against the image. The caller holds mu.
func (d *run9DiskExtents) exchange(ino uint64, size int64) (*run9ExtentMap, error) {
	if ino == 0 || ino > math.MaxUint32 {
		return nil, fmt.Errorf("invalid ext4 inode %d", ino)
	}
	if d.broken != nil {
		return nil, d.broken
	}
	var head struct {
		Status uint32
		Size   uint64
		Count  uint32
	}
	var records []struct {
		Logical, Physical uint64
		Blocks, Flags     uint32
	}
	_ = d.conn.SetDeadline(time.Now().Add(run9DirectReadTimeout))
	err := binary.Write(d.conn, binary.LittleEndian, uint32(ino))
	if err == nil {
		err = binary.Read(d.conn, binary.LittleEndian, &head)
	}
	if err == nil && head.Count > run9DirectReadMaxExtents {
		err = fmt.Errorf("extent map of inode %d too large", ino)
	}
	if err == nil {
		records = make([]struct {
			Logical, Physical uint64
			Blocks, Flags     uint32
		}, head.Count)
		err = binary.Read(d.conn, binary.LittleEndian, records)
	}
	if err != nil {
		// The unread rest of this reply, say after a timeout, would answer
		// the next request with another inode's map.
		d.broken = fmt.Errorf("extent parser exchange: %w", err)
		return nil, d.broken
	}
	switch {
	case head.Status == 1:
		return nil, nil
	case head.Status != 0:
		return nil, fmt.Errorf("ext4 inode %d is damaged", ino)
	case head.Size != uint64(size):
		return nil, fmt.Errorf("ext4 inode %d size %d disagrees with projected size %d", ino, head.Size, size)
	}
	m := &run9ExtentMap{size: size}
	blocks := uint64(d.imageSize / d.blockSize)
	var next uint64
	for _, r := range records {
		// Logical extents are ordered and disjoint; physical ones lie in the image.
		if r.Blocks == 0 || r.Logical < next || r.Logical > math.MaxUint32 || r.Physical > blocks || uint64(r.Blocks) > blocks-r.Physical {
			return nil, fmt.Errorf("ext4 inode %d has an invalid extent", ino)
		}
		next = r.Logical + uint64(r.Blocks)
		if r.Flags&1 == 0 {
			m.extents = append(m.extents, run9Extent{int64(r.Logical) * d.blockSize, int64(r.Physical) * d.blockSize, int64(r.Blocks) * d.blockSize})
		}
	}
	byPhysical := slices.Clone(m.extents)
	slices.SortFunc(byPhysical, func(a, b run9Extent) int { return cmp.Compare(a.physical, b.physical) })
	for i := 1; i < len(byPhysical); i++ {
		if byPhysical[i].physical < byPhysical[i-1].physical+byPhysical[i-1].length {
			return nil, fmt.Errorf("ext4 inode %d has overlapping extents", ino)
		}
	}
	return m, nil
}

// readAt fills p with the file's bytes at off. It reads only within mapped
// extents, which lookup confined to the image.
func (d *run9DiskExtents) readAt(m *run9ExtentMap, p []byte, off int64) (int, error) {
	if off >= m.size {
		return 0, io.EOF
	}
	want := len(p)
	n := int(min(int64(want), m.size-off))
	p, end := p[:n], off+int64(n)
	at := off
	for i := sort.Search(len(m.extents), func(i int) bool { return m.extents[i].logical+m.extents[i].length > off }); i < len(m.extents) && m.extents[i].logical < end; i++ {
		e := m.extents[i]
		start := max(at, e.logical)
		clear(p[at-off : start-off])
		stop := min(end, e.logical+e.length)
		if _, err := d.image.ReadAt(p[start-off:stop-off], e.physical+start-e.logical); err != nil {
			return 0, fmt.Errorf("read disk image: %w", err)
		}
		at = stop
	}
	clear(p[at-off:])
	if n < want {
		return n, io.EOF
	}
	return n, nil
}

// run9DirectFile reads one mapped file. Large reads go straight to the image;
// small sequential reads, such as an HTTP response copy, are served from
// chunks read ahead in parallel.
type run9DirectFile struct {
	disk  *run9DiskExtents
	m     *run9ExtentMap
	pos   int64
	ahead []*run9DirectChunk // Contiguous, the first one holding pos.
}

type run9DirectChunk struct {
	off  int64
	buf  *[]byte
	data []byte
	err  error
	done chan struct{}
}

func (f *run9DirectFile) Read(p []byte) (int, error) {
	if f.pos >= f.m.size {
		return 0, io.EOF
	}
	if len(f.ahead) == 0 && len(p) >= run9DirectReadChunk {
		n, err := f.disk.readAt(f.m, p, f.pos)
		f.pos += int64(n)
		if err == io.EOF && n > 0 {
			err = nil
		}
		return n, err
	}
	next := f.pos
	if len(f.ahead) > 0 {
		last := f.ahead[len(f.ahead)-1]
		next = last.off + run9DirectReadChunk
	}
	for len(f.ahead) < run9DirectReadAhead && next < f.m.size {
		chunk := &run9DirectChunk{off: next, buf: run9DirectReadChunks.Get().(*[]byte), done: make(chan struct{})}
		go func() {
			defer close(chunk.done)
			n, err := f.disk.readAt(f.m, *chunk.buf, chunk.off)
			if err == io.EOF {
				err = nil
			}
			chunk.data, chunk.err = (*chunk.buf)[:n], err
		}()
		f.ahead = append(f.ahead, chunk)
		next += run9DirectReadChunk
	}
	head := f.ahead[0]
	<-head.done
	if head.err != nil {
		return 0, head.err
	}
	n := copy(p, head.data[f.pos-head.off:])
	f.pos += int64(n)
	if f.pos == head.off+int64(len(head.data)) {
		run9DirectReadChunks.Put(head.buf)
		f.ahead = f.ahead[1:]
	}
	return n, nil
}

func (f *run9DirectFile) ReadAt(p []byte, off int64) (int, error) {
	return f.disk.readAt(f.m, p, off)
}

func (f *run9DirectFile) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekCurrent:
		offset += f.pos
	case io.SeekEnd:
		offset += f.m.size
	}
	if offset < 0 {
		return 0, errors.New("negative seek offset")
	}
	if offset != f.pos {
		f.drop()
		f.pos = offset
	}
	return offset, nil
}

func (f *run9DirectFile) Close() error {
	f.drop()
	return nil
}

// drop waits for the chunks in flight, so their buffers can be reused.
func (f *run9DirectFile) drop() {
	for _, chunk := range f.ahead {
		<-chunk.done
		run9DirectReadChunks.Put(chunk.buf)
	}
	f.ahead = nil
}
