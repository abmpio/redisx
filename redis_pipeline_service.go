package redis

import (
	"time"

	redis "github.com/go-redis/redis/v8"
)

type RedisHashSetItem struct {
	Field string
	Value interface{}
}

type IRedisPipelineService interface {
	// Pipelined 使用普通 pipeline 执行一组 Redis 命令，只减少网络 RTT，不保证原子性。
	Pipelined(fn func(IRedisPipelineWriter) error, opts ...RedisValueOption) ([]redis.Cmder, error)
	// TxPipelined 使用 TxPipeline(MULTI/EXEC) 执行一组 Redis 命令。
	// 注意：Redis 事务保证服务端按队列执行，但不是业务层回滚事务。
	TxPipelined(fn func(IRedisPipelineWriter) error, opts ...RedisValueOption) ([]redis.Cmder, error)
}

type IRedisPipelineWriter interface {
	// StringSet 追加 SET 命令，value 会使用 redisx Marshal 序列化。
	StringSet(key string, value interface{}, opts ...RedisValueOption) (*redis.StatusCmd, error)
	// HashSetOne 追加 HSET key field value 命令，value 会使用 redisx Marshal 序列化。
	HashSetOne(key string, field string, value interface{}, opts ...RedisValueOption) (*redis.IntCmd, error)
	// HashSet 按 values 顺序追加 HSET key field value... 命令，value 会使用 redisx Marshal 序列化。
	HashSet(key string, values []RedisHashSetItem, opts ...RedisValueOption) (*redis.IntCmd, error)
	// SetAddMember 追加 SADD 命令，value 会使用 redisx Marshal 序列化。
	SetAddMember(key string, value interface{}, opts ...RedisValueOption) (*redis.IntCmd, error)
	// SetAddMembers 追加 SADD 命令，values 会按入参顺序使用 redisx Marshal 序列化。
	SetAddMembers(key string, values []interface{}, opts ...RedisValueOption) (*redis.IntCmd, error)
	// SetRemoveMember 追加 SREM 命令，value 会使用 redisx Marshal 序列化。
	SetRemoveMember(key string, value interface{}, opts ...RedisValueOption) (*redis.IntCmd, error)
	// SetRemoveMembers 追加 SREM 命令，values 会按入参顺序使用 redisx Marshal 序列化。
	SetRemoveMembers(key string, values []interface{}, opts ...RedisValueOption) (*redis.IntCmd, error)
	// Raw 返回 go-redis 原生 pipeline，调用方自行处理 key prefix、marshal、TTL 等语义。
	Raw() redis.Pipeliner
}

var _ IRedisPipelineService = (*RedisPipelineService)(nil)
var _ IRedisPipelineWriter = (*RedisPipelineWriter)(nil)

// 默认的IRedisPipelineService实现
type RedisPipelineService struct {
	options *RedisOptions
}

func NewRedisPipelineService(options *RedisOptions) *RedisPipelineService {
	return &RedisPipelineService{
		options: options,
	}
}

func (s *RedisPipelineService) Pipelined(fn func(IRedisPipelineWriter) error, opts ...RedisValueOption) ([]redis.Cmder, error) {
	options := s.options.createRedisValueOptions()
	options.applyOption(opts...)
	return s.options.client.Pipelined(options.ctx, func(pipe redis.Pipeliner) error {
		return s.runPipelineFunc(pipe, fn, opts...)
	})
}

func (s *RedisPipelineService) TxPipelined(fn func(IRedisPipelineWriter) error, opts ...RedisValueOption) ([]redis.Cmder, error) {
	options := s.options.createRedisValueOptions()
	options.applyOption(opts...)
	return s.options.client.TxPipelined(options.ctx, func(pipe redis.Pipeliner) error {
		return s.runPipelineFunc(pipe, fn, opts...)
	})
}

func (s *RedisPipelineService) runPipelineFunc(pipe redis.Pipeliner, fn func(IRedisPipelineWriter) error, opts ...RedisValueOption) error {
	if fn == nil {
		return nil
	}
	writer := &RedisPipelineWriter{
		options:  s.options,
		pipe:     pipe,
		baseOpts: opts,
	}
	return fn(writer)
}

// RedisPipelineWriter 是 pipeline 回调中的命令追加器。
type RedisPipelineWriter struct {
	options  *RedisOptions
	pipe     redis.Pipeliner
	baseOpts []RedisValueOption
}

func (w *RedisPipelineWriter) StringSet(key string, value interface{}, opts ...RedisValueOption) (*redis.StatusCmd, error) {
	options := w.createRedisValueOptions(opts...)
	data, err := options.marshal(value)
	if err != nil {
		return nil, err
	}
	ttl := w.ttl(options)
	cmd := w.pipe.Set(options.ctx, options.appendKeyPrefix(key), data, ttl)
	return cmd, nil
}

func (w *RedisPipelineWriter) HashSetOne(key string, field string, value interface{}, opts ...RedisValueOption) (*redis.IntCmd, error) {
	options := w.createRedisValueOptions(opts...)
	data, err := options.marshal(value)
	if err != nil {
		return nil, err
	}
	cmd := w.pipe.HSet(options.ctx, options.appendKeyPrefix(key), field, data)
	return cmd, nil
}

func (w *RedisPipelineWriter) HashSet(key string, values []RedisHashSetItem, opts ...RedisValueOption) (*redis.IntCmd, error) {
	if len(values) <= 0 {
		return nil, nil
	}
	options := w.createRedisValueOptions(opts...)
	args := make([]interface{}, 0, len(values)*2)
	for _, item := range values {
		data, err := options.marshal(item.Value)
		if err != nil {
			return nil, err
		}
		args = append(args, item.Field, data)
	}
	handledKey := options.appendKeyPrefix(key)
	cmd := w.pipe.HSet(options.ctx, handledKey, args...)
	if ttl := w.ttl(options); ttl != Redis_NoExpiration_TTL {
		w.pipe.Expire(options.ctx, handledKey, ttl)
	}
	return cmd, nil
}

func (w *RedisPipelineWriter) SetAddMember(key string, value interface{}, opts ...RedisValueOption) (*redis.IntCmd, error) {
	return w.SetAddMembers(key, []interface{}{value}, opts...)
}

func (w *RedisPipelineWriter) SetAddMembers(key string, values []interface{}, opts ...RedisValueOption) (*redis.IntCmd, error) {
	if len(values) <= 0 {
		return nil, nil
	}
	options := w.createRedisValueOptions(opts...)
	args, err := w.marshalValues(options, values)
	if err != nil {
		return nil, err
	}
	cmd := w.pipe.SAdd(options.ctx, options.appendKeyPrefix(key), args...)
	return cmd, nil
}

func (w *RedisPipelineWriter) SetRemoveMember(key string, value interface{}, opts ...RedisValueOption) (*redis.IntCmd, error) {
	return w.SetRemoveMembers(key, []interface{}{value}, opts...)
}

func (w *RedisPipelineWriter) SetRemoveMembers(key string, values []interface{}, opts ...RedisValueOption) (*redis.IntCmd, error) {
	if len(values) <= 0 {
		return nil, nil
	}
	options := w.createRedisValueOptions(opts...)
	args, err := w.marshalValues(options, values)
	if err != nil {
		return nil, err
	}
	cmd := w.pipe.SRem(options.ctx, options.appendKeyPrefix(key), args...)
	return cmd, nil
}

func (w *RedisPipelineWriter) Raw() redis.Pipeliner {
	return w.pipe
}

func (w *RedisPipelineWriter) createRedisValueOptions(opts ...RedisValueOption) *RedisValueOptions {
	options := w.options.createRedisValueOptions()
	options.applyOption(w.baseOpts...)
	options.applyOption(opts...)
	return options
}

func (w *RedisPipelineWriter) ttl(options *RedisValueOptions) time.Duration {
	ttl := Redis_NoExpiration_TTL
	if options.ttl != nil {
		ttl = *options.ttl
	}
	return ttl
}

func (w *RedisPipelineWriter) marshalValues(options *RedisValueOptions, values []interface{}) ([]interface{}, error) {
	args := make([]interface{}, 0, len(values))
	for _, value := range values {
		data, err := options.marshal(value)
		if err != nil {
			return nil, err
		}
		args = append(args, data)
	}
	return args, nil
}
