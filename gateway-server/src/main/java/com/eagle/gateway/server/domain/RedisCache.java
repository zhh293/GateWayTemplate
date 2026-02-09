package com.eagle.gateway.server.domain;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Reactive Redis 工具类
 *
 * @author ruoyi
 **/
@SuppressWarnings(value = { "unchecked", "rawtypes" })
@Component
public class RedisCache
{
    @Autowired
    public ReactiveRedisTemplate<String, Object> reactiveRedisTemplate;

    /**
     * 缓存基本的对象，Integer、String、实体类等
     *
     * @param key 缓存的键值
     * @param value 缓存的值
     */
    public <T> Mono<Boolean> setCacheObject(final String key, final T value)
    {
        return reactiveRedisTemplate.opsForValue().set(key, value);
    }

    /**
     * 缓存基本的对象，Integer、String、实体类等
     *
     * @param key 缓存的键值
     * @param value 缓存的值
     * @param timeout 时间
     * @param timeUnit 时间颗粒度
     */
    public <T> Mono<Boolean> setCacheObject(final String key, final T value, final Integer timeout, final TimeUnit timeUnit)
    {
        return reactiveRedisTemplate.opsForValue().set(key, value, Duration.ofMillis(timeUnit.toMillis(timeout)));
    }

    /**
     * 设置有效时间
     *
     * @param key Redis键
     * @param timeout 超时时间
     * @return true=设置成功；false=设置失败
     */
    public Mono<Boolean> expire(final String key, final long timeout)
    {
        return expire(key, timeout, TimeUnit.SECONDS);
    }

    /**
     * 设置有效时间
     *
     * @param key Redis键
     * @param timeout 超时时间
     * @param unit 时间单位
     * @return true=设置成功；false=设置失败
     */
    public Mono<Boolean> expire(final String key, final long timeout, final TimeUnit unit)
    {
        return reactiveRedisTemplate.expire(key, Duration.ofMillis(unit.toMillis(timeout)));
    }

    /**
     * 获取有效时间
     *
     * @param key Redis键
     * @return 有效时间
     */
    public Mono<Duration> getExpire(final String key)
    {
        return reactiveRedisTemplate.getExpire(key);
    }

    /**
     * 判断 key是否存在
     *
     * @param key 键
     * @return true 存在 false不存在
     */
    public Mono<Boolean> hasKey(String key)
    {
        return reactiveRedisTemplate.hasKey(key);
    }

    /**
     * 获得缓存的基本对象。
     *
     * @param key 缓存键值
     * @return 缓存键值对应的数据
     */
    public <T> Mono<T> getCacheObject(final String key)
    {
        return (Mono<T>) reactiveRedisTemplate.opsForValue().get(key);
    }

    /**
     * 删除单个对象
     *
     * @param key
     */
    public Mono<Long> deleteObject(final String key)
    {
        return reactiveRedisTemplate.delete(key);
    }
}
