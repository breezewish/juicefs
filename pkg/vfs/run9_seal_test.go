package vfs

import (
	"testing"
	"time"

	"github.com/juicedata/juicefs/pkg/chunk"
	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/object"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// A mount that defers fsync keeps a slice open past upstream's 5 s unless its
// buffer is filling, and FlushAll (capture, finalize, flush-drain) commits it.
func TestRun9DeferredFsyncSealsSlicesLater(t *testing.T) {
	// Buffer use is process-wide, so the roomy writers get a buffer that other
	// tests cannot fill.
	open := func(deferFsync bool, bufferSize uint64) (*dataWriter, func() int) {
		m := meta.NewClient("memkv://", meta.DefaultConf())
		require.NoError(t, m.Init(&meta.Format{Name: "seal", UUID: "seal", Storage: "mem", BlockSize: 4096}, true))
		blob, err := object.CreateStorage("mem", "", "", "", "")
		require.NoError(t, err)
		chunkConf := &chunk.Config{BlockSize: 4 << 20, MaxUpload: 2, MaxDownload: 2, BufferSize: bufferSize, CacheSize: 10 << 20, CacheDir: "memory", PutTimeout: time.Minute, GetTimeout: time.Minute}
		conf := &Config{Meta: meta.DefaultConf(), Chunk: chunkConf, DeferFsyncFlush: deferFsync}
		store := chunk.NewCachedStore(blob, *chunkConf, prometheus.NewRegistry())
		writer := NewDataWriter(conf, m, store, NewDataReader(conf, m, store))
		var inode Ino
		require.Zero(t, m.Create(meta.Background(), 1, "log", 0644, 0, 0, &inode, &meta.Attr{}))
		require.Zero(t, writer.Open(inode, 0).Write(meta.Background(), 0, make([]byte, 128<<10)))
		return writer.(*dataWriter), func() int {
			var slices []meta.Slice
			require.Zero(t, m.Read(meta.Background(), inode, 0, &slices))
			return len(slices)
		}
	}
	_, upstream := open(false, 1<<40)
	deferredWriter, deferred := open(true, 1<<40)

	time.Sleep(flushDuration + time.Second)
	require.Equal(t, 1, upstream())
	require.Equal(t, 0, deferred())

	age, idle := deferredWriter.sealDelays()
	require.Equal(t, deferredSealDuration, age)
	require.Equal(t, deferredSealDuration, idle)
	// Half the buffer in use: seal as early as any other mount.
	full := &dataWriter{conf: deferredWriter.conf, store: deferredWriter.store, bufferSize: 1}
	age, idle = full.sealDelays()
	require.Equal(t, flushDuration, age)
	require.Equal(t, time.Second, idle)

	require.NoError(t, deferredWriter.FlushAll())
	require.Equal(t, 1, deferred())
}
