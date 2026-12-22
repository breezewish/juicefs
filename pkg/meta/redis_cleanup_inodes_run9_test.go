//go:build !noredis

package meta

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

type failHScanHook struct{ key string }

func (h *failHScanHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *failHScanHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *failHScanHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "hscan" && cmd.Args()[1] == h.key {
			err := errors.New("connection reset")
			cmd.SetErr(err)
			return err
		}
		return next(ctx, cmd)
	}
}

// gc deletes inodes that no directory lists. If listing a directory fails,
// its children must not be taken for dangling inodes.
func TestRedisCleanupLeakedInodesKeepsInodesWhenADirectoryScanFails(t *testing.T) {
	raw, err := newRedisMeta("redis", "127.0.0.1:6379/11", testConfig())
	require.NoError(t, err)
	m := raw.(*redisMeta)
	defer m.Shutdown()
	require.NoError(t, m.Reset())
	require.NoError(t, m.Init(testFormat(), false))
	ctx := Background()
	var inode Ino
	attr := &Attr{}
	require.Zero(t, m.Create(ctx, RootInode, "table", 0600, 0, 0, &inode, attr))
	attr.Ctime = time.Now().Add(-2 * time.Hour).Unix()
	require.NoError(t, m.rdb.Set(ctx, m.inodeKey(inode), m.marshal(attr), 0).Err())

	m.rdb.AddHook(&failHScanHook{key: m.entryKey(RootInode)})
	m.cleanupLeakedInodes(true)

	require.Equal(t, int64(1), m.rdb.Exists(ctx, m.inodeKey(inode)).Val())
}
