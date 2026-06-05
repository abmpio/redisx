package redis

import "github.com/go-redis/redis/v8"

// RedisStringSetItem 用于 StringMSet 的有序批量写入，调用方通过 slice 顺序决定 Redis SET 顺序。
type RedisStringSetItem struct {
	Key   string
	Value interface{}
}

type IRedisStringService interface {
	//获取key值
	StringGet(key string, opts ...RedisValueOption) IRedisValue
	//获取多个key值
	StringMGet(opts []RedisValueOption, keys ...string) (map[string]IRedisValue, error)
	//设置值
	StringSet(key string, value interface{}, opts ...RedisValueOption) error
	//批量设置值，内部按 values 顺序使用 pipeline 执行多条 SET，语义与 StringSet 保持一致。
	//注意：这里不是 Redis 原生命令 MSET，写入顺序由 values 的 slice 顺序决定。
	StringMSet(values []RedisStringSetItem, opts ...RedisValueOption) error
	//事务批量设置值，内部按 values 顺序使用 TxPipeline(MULTI/EXEC) 执行多条 SET。
	//注意：Redis 事务保证服务端按队列执行，但不是业务层回滚事务。
	StringMSetTx(values []RedisStringSetItem, opts ...RedisValueOption) error

	//自增id
	KeyIncr(key string, opts ...RedisValueOption) (int64, error)
	KeyIncrBy(key string, value int64, opts ...RedisValueOption) (int64, error)
	GetIncr(key string, opts ...RedisValueOption) (int64, error)
	//自减id
	KeyDecr(key string, opts ...RedisValueOption) (int64, error)
	KeyDecrBy(key string, decrement int64, opts ...RedisValueOption) (int64, error)
	GetDecr(key string, opts ...RedisValueOption) (int64, error)
}

var _ IRedisStringService = (*RedisStringService)(nil)

type RedisStringService struct {
	*RedisKeyService
}

func NewRedisStringService(options *RedisOptions) IRedisStringService {
	s := &RedisStringService{
		RedisKeyService: NewRedisKeyService(options),
	}
	return s
}

func (s *RedisStringService) StringGet(key string, opts ...RedisValueOption) IRedisValue {
	options := s.options.createRedisValueOptions()
	options.applyOption(opts...)

	b, err := s.options.client.Get(options.ctx, options.appendKeyPrefix(key)).Bytes()
	if err != nil {
		if err == redis.Nil {
			return newNilRedisValue()
		}
		return newErrRedisValue(err)
	}
	return newRedisValue(b, s.options.Unmarshal)
}

// 获取多个key值
func (s *RedisStringService) StringMGet(opts []RedisValueOption, keys ...string) (map[string]IRedisValue, error) {
	options := s.options.createRedisValueOptions()
	options.applyOption(opts...)

	result := make(map[string]IRedisValue)
	normalizedKeys := make([]string, 0)
	for _, eachKey := range keys {
		currentNormalizedKey := options.appendKeyPrefix(eachKey)
		normalizedKeys = append(normalizedKeys, currentNormalizedKey)
		result[eachKey] = newNilRedisValue()
	}
	b := s.options.client.MGet(options.ctx, normalizedKeys...)
	if err := b.Err(); err != nil {
		if err == redis.Nil {
			return result, nil
		}
		return nil, err
	}
	for i, eachKey := range keys {
		val := b.Val()[i]
		if val == nil {
			result[eachKey] = newNilRedisValue()
			continue
		}
		currentRedisValue, ok := val.(string)
		if !ok {
			result[eachKey] = newNilRedisValue()
			continue
		}
		result[eachKey] = newRedisValue([]byte(currentRedisValue), s.options.Unmarshal)
	}
	return result, nil
}

func (s *RedisStringService) StringSet(key string, value interface{}, opts ...RedisValueOption) error {
	options := s.options.createRedisValueOptions()
	options.applyOption(opts...)

	data, err := options.marshal(value)
	if err != nil {
		return err
	}

	//有效期
	ttl := Redis_NoExpiration_TTL
	if options.ttl != nil {
		ttl = *options.ttl
	}
	return s.options.client.Set(options.ctx, options.appendKeyPrefix(key), data, ttl).Err()
}

func (s *RedisStringService) StringMSet(values []RedisStringSetItem, opts ...RedisValueOption) error {
	return s.stringMSet(values, false, opts...)
}

func (s *RedisStringService) StringMSetTx(values []RedisStringSetItem, opts ...RedisValueOption) error {
	return s.stringMSet(values, true, opts...)
}

func (s *RedisStringService) stringMSet(values []RedisStringSetItem, useTxPipeline bool, opts ...RedisValueOption) error {
	if len(values) <= 0 {
		return nil
	}

	options := s.options.createRedisValueOptions()
	options.applyOption(opts...)

	// 先按入参顺序完成所有 marshal，避免部分 key 已进入 pipeline 后才发现编码失败。
	handledValues := make([]RedisStringSetItem, 0, len(values))
	for _, item := range values {
		data, err := options.marshal(item.Value)
		if err != nil {
			return err
		}
		handledValues = append(handledValues, RedisStringSetItem{
			Key:   item.Key,
			Value: data,
		})
	}

	//有效期
	ttl := Redis_NoExpiration_TTL
	if options.ttl != nil {
		ttl = *options.ttl
	}

	var pipe redis.Pipeliner
	if useTxPipeline {
		pipe = s.options.client.TxPipeline()
	} else {
		pipe = s.options.client.Pipeline()
	}
	for _, item := range handledValues {
		pipe.Set(options.ctx, options.appendKeyPrefix(item.Key), item.Value, ttl)
	}
	_, err := pipe.Exec(options.ctx)
	return err
}

func (s *RedisStringService) KeyIncr(key string, opts ...RedisValueOption) (int64, error) {
	options := s.options.createRedisValueOptions()
	options.applyOption(opts...)

	result := s.options.client.Incr(options.ctx, options.appendKeyPrefix(key))
	err := result.Err()
	if err != nil {
		return -1, err
	}
	return result.Val(), nil
}

func (s *RedisStringService) KeyIncrBy(key string, value int64, opts ...RedisValueOption) (int64, error) {
	options := s.options.createRedisValueOptions()
	options.applyOption(opts...)

	result := s.options.client.IncrBy(options.ctx, options.appendKeyPrefix(key), value)
	err := result.Err()
	if err != nil {
		return -1, err
	}
	return result.Val(), nil
}

func (s *RedisStringService) GetIncr(key string, opts ...RedisValueOption) (int64, error) {
	return s._keyInt64Value(key, opts...)
}

func (s *RedisStringService) KeyDecr(key string, opts ...RedisValueOption) (int64, error) {
	options := s.options.createRedisValueOptions()
	options.applyOption(opts...)

	result := s.options.client.Decr(options.ctx, options.appendKeyPrefix(key))
	err := result.Err()
	if err != nil {
		return -1, err
	}
	return result.Val(), nil
}

func (s *RedisStringService) KeyDecrBy(key string, decrement int64, opts ...RedisValueOption) (int64, error) {
	options := s.options.createRedisValueOptions()
	options.applyOption(opts...)

	result := s.options.client.DecrBy(options.ctx, options.appendKeyPrefix(key), decrement)
	err := result.Err()
	if err != nil {
		return -1, err
	}
	return result.Val(), nil
}

func (s *RedisStringService) GetDecr(key string, opts ...RedisValueOption) (int64, error) {
	return s._keyInt64Value(key, opts...)
}

func (s *RedisStringService) _keyInt64Value(key string, opts ...RedisValueOption) (int64, error) {
	options := s.options.createRedisValueOptions()
	options.applyOption(opts...)

	value := s.StringGet(key, opts...)
	return value.ValToInt64()
}
