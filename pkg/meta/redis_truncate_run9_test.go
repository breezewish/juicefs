//go:build !noredis

package meta

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newTruncateTestRedis(t *testing.T) (*redisMeta, *[]uint64) {
	raw, err := newRedisMeta("redis", "127.0.0.1:6379/11", testConfig())
	require.NoError(t, err)
	m := raw.(*redisMeta)
	t.Cleanup(func() { _ = m.Shutdown() })
	require.NoError(t, m.Reset())
	require.NoError(t, m.Init(testFormat(), false))
	deleted := &[]uint64{}
	m.OnMsg(DeleteSlice, func(args ...interface{}) error {
		*deleted = append(*deleted, args[0].(uint64))
		return nil
	})
	return m, deleted
}

// Badger deletes a table file by truncating it to 0, closing it and unlinking
// it. Unlink deletes only the chunks below the length, so the truncate must
// already have deleted them all.
func TestRedisTruncateToZeroThenUnlinkLeavesNoChunks(t *testing.T) {
	m, deleted := newTruncateTestRedis(t)
	ctx := Background()
	var inode Ino
	require.Zero(t, m.Create(ctx, RootInode, "table", 0600, 0, 0, &inode, &Attr{}))
	require.Zero(t, m.Write(ctx, inode, 0, 0, Slice{Id: 100, Size: ChunkSize, Len: ChunkSize}, time.Now()))
	require.Zero(t, m.Write(ctx, inode, 1, 0, Slice{Id: 101, Size: 100, Len: 100}, time.Now()))

	require.Zero(t, m.Truncate(ctx, inode, 0, 0, nil, false))
	require.Zero(t, m.Close(ctx, inode))
	require.Zero(t, m.Unlink(ctx, RootInode, "table"))

	chunks, err := m.rdb.Keys(ctx, m.prefix+"c*").Result()
	require.NoError(t, err)
	require.Empty(t, chunks)
	require.Equal(t, []uint64{100, 101}, *deleted)
}

func TestRedisTruncateKeepsOnlyTheChunkHoldingTheNewEOF(t *testing.T) {
	m, deleted := newTruncateTestRedis(t)
	ctx := Background()
	var inode Ino
	require.Zero(t, m.Create(ctx, RootInode, "f", 0600, 0, 0, &inode, &Attr{}))
	require.Zero(t, m.Write(ctx, inode, 0, 0, Slice{Id: 100, Size: ChunkSize, Len: ChunkSize}, time.Now()))
	require.Zero(t, m.Write(ctx, inode, 1, 0, Slice{Id: 101, Size: ChunkSize, Len: ChunkSize}, time.Now()))
	require.Zero(t, m.Write(ctx, inode, 2, 0, Slice{Id: 102, Size: 100, Len: 100}, time.Now()))

	require.Zero(t, m.Truncate(ctx, inode, 0, ChunkSize+10, nil, false))
	require.Equal(t, []uint64{102}, *deleted)
	require.Zero(t, m.rdb.Exists(ctx, m.chunkKey(inode, 2)).Val())
	var slices []Slice
	require.Zero(t, m.Read(ctx, inode, 1, &slices))
	require.Equal(t, []Slice{{Id: 101, Size: ChunkSize, Len: 10}, {Len: ChunkSize - 10}}, slices)

	// At a chunk boundary, the chunk starting at the new EOF holds no data.
	require.Zero(t, m.Truncate(ctx, inode, 0, ChunkSize, nil, false))
	require.Equal(t, []uint64{102, 101}, *deleted)
	require.Zero(t, m.rdb.Exists(ctx, m.chunkKey(inode, 1)).Val())

	// Growing the file again reads zeros where the deleted chunks were.
	require.Zero(t, m.Truncate(ctx, inode, 0, 3*ChunkSize, nil, false))
	slices = nil
	require.Zero(t, m.Read(ctx, inode, 1, &slices))
	require.Equal(t, []Slice{{Len: ChunkSize}}, slices)
	slices = nil
	require.Zero(t, m.Read(ctx, inode, 0, &slices))
	require.Equal(t, []Slice{{Id: 100, Size: ChunkSize, Len: ChunkSize}}, slices)
}

func TestRedisTruncateKeepsASliceAnotherFileStillReferences(t *testing.T) {
	m, deleted := newTruncateTestRedis(t)
	ctx := Background()
	var source, other Ino
	require.Zero(t, m.Create(ctx, RootInode, "source", 0600, 0, 0, &source, &Attr{}))
	require.Zero(t, m.Create(ctx, RootInode, "other", 0600, 0, 0, &other, &Attr{}))
	require.Zero(t, m.Write(ctx, source, 0, 0, Slice{Id: 100, Size: 100, Len: 100}, time.Now()))
	var copied uint64
	require.Zero(t, m.CopyFileRange(ctx, source, 0, other, 0, 100, 0, &copied, nil))

	require.Zero(t, m.Truncate(ctx, source, 0, 0, nil, false))
	require.Empty(t, *deleted)
	var slices []Slice
	require.Zero(t, m.Read(ctx, other, 0, &slices))
	require.Equal(t, []Slice{{Id: 100, Size: 100, Len: 100}}, slices)

	require.Zero(t, m.Truncate(ctx, other, 0, 0, nil, false))
	require.Equal(t, []uint64{100}, *deleted)
}

func TestRedisTruncateWithinTheEOFChunkDeletesNothing(t *testing.T) {
	m, deleted := newTruncateTestRedis(t)
	ctx := Background()
	var inode Ino
	require.Zero(t, m.Create(ctx, RootInode, "f", 0600, 0, 0, &inode, &Attr{}))
	require.Zero(t, m.Write(ctx, inode, 0, 0, Slice{Id: 100, Size: 100, Len: 100}, time.Now()))

	require.Zero(t, m.Truncate(ctx, inode, 0, 10, nil, false))
	require.Empty(t, *deleted)
	var slices []Slice
	require.Zero(t, m.Read(ctx, inode, 0, &slices))
	require.Equal(t, []Slice{{Id: 100, Size: 100, Len: 10}, {Len: 90}}, slices)
}
