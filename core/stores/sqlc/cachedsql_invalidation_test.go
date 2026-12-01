package sqlc

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/zeromicro/go-zero/core/stores/cache"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/core/stores/sqlx"
)

func TestCachedConnExecCacheInvalidation(t *testing.T) {
	t.Run("exec and cache delete both succeed", func(t *testing.T) {
		mr, err := miniredis.Run()
		assert.NoError(t, err)
		defer mr.Close()
		mr.Set("ok-key", `"stale"`)

		c := NewNodeConn(&trackedConn{}, redis.New(mr.Addr()), cache.WithExpiry(time.Second*30))
		want := sqlmock.NewResult(7, 9)
		var called bool
		res, err := c.ExecCtx(context.Background(), func(_ context.Context, _ sqlx.SqlConn) (sql.Result, error) {
			called = true
			return want, nil
		}, "ok-key")

		assert.True(t, called)
		assert.NoError(t, err)
		if assert.NotNil(t, res) {
			lastID, idErr := res.LastInsertId()
			assert.NoError(t, idErr)
			assert.Equal(t, int64(7), lastID)
			affected, rowsErr := res.RowsAffected()
			assert.NoError(t, rowsErr)
			assert.Equal(t, int64(9), affected)
		}
		_, getErr := mr.Get("ok-key")
		assert.Equal(t, miniredis.ErrKeyNotFound, getErr)
	})

	t.Run("exec succeeds but cache delete fails returns result with invalidation error", func(t *testing.T) {
		mr, err := miniredis.Run()
		assert.NoError(t, err)
		defer mr.Close()
		mr.SetError("mock redis error")

		c := NewNodeConn(&trackedConn{}, redis.New(mr.Addr()), cache.WithExpiry(time.Second*30))
		want := sqlmock.NewResult(2, 3)
		res, err := c.ExecCtx(context.Background(), func(_ context.Context, _ sqlx.SqlConn) (sql.Result, error) {
			return want, nil
		}, "bad-key")

		assert.Error(t, err)
		assert.True(t, errors.Is(err, cache.ErrDelCache), "error should wrap cache.ErrDelCache")
		if assert.NotNil(t, res) {
			lastID, idErr := res.LastInsertId()
			assert.NoError(t, idErr)
			assert.Equal(t, int64(2), lastID)
		}
	})

	t.Run("exec fails returns nil result and exec error", func(t *testing.T) {
		mr, err := miniredis.Run()
		assert.NoError(t, err)
		defer mr.Close()

		c := NewNodeConn(&trackedConn{}, redis.New(mr.Addr()), cache.WithExpiry(time.Second*30))
		execErr := errors.New("db write failed")
		res, err := c.ExecCtx(context.Background(), func(_ context.Context, _ sqlx.SqlConn) (sql.Result, error) {
			return nil, execErr
		}, "bad-key")

		assert.Nil(t, res)
		assert.Equal(t, execErr, err)
	})
}
