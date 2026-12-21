package persist

import (
	"context"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisHomes is independent of the legacy, whole-engine persistence store.
// Only scoped, opaque conversation identifiers and upstream names go here.
type RedisHomes struct{ client *redis.Client }

func NewRedisHomes(addr, password string) *RedisHomes {
	return &RedisHomes{client: redis.NewClient(&redis.Options{
		Addr: addr, Password: password, Protocol: 2, DisableIdentity: true,
		MaxRetries: -1, DialerRetries: 1, ContextTimeoutEnabled: true,
		DialTimeout: 100 * time.Millisecond, ReadTimeout: 120 * time.Millisecond, WriteTimeout: 120 * time.Millisecond,
		PoolSize: 8, MaxActiveConns: 8, PoolTimeout: 25 * time.Millisecond,
	})}
}
func (h *RedisHomes) Close() error { return h.client.Close() }
func homeKey(seed uint64) string   { return "sub:failover:home:v1:" + strconv.FormatUint(seed, 16) }
func (h *RedisHomes) Lookup(ctx context.Context, seed uint64) (string, error) {
	value, err := h.client.Get(ctx, homeKey(seed)).Result()
	if err == redis.Nil {
		return "", nil
	}
	return value, err
}
func (h *RedisHomes) Remember(ctx context.Context, seed uint64, channel string, ttl time.Duration) error {
	return h.client.Set(ctx, homeKey(seed), channel, ttl).Err()
}
