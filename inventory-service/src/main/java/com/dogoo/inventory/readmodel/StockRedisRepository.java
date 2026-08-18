package com.dogoo.inventory.readmodel;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Repository;

import java.time.Duration;
import java.util.Optional;

@Repository
@RequiredArgsConstructor
@Slf4j
public class StockRedisRepository {

    private static final String KEY_PREFIX = "stock:availability:";
    private static final Duration TTL = Duration.ofHours(1);

    private final RedisTemplate<String, StockAvailabilityCache> redisTemplate;

    public Optional<StockAvailabilityCache> findBySku(String sku) {
        String key = KEY_PREFIX + sku;
        StockAvailabilityCache value = redisTemplate.opsForValue().get(key);
        return Optional.ofNullable(value);
    }

    public void save(StockAvailabilityCache cache) {
        String key = KEY_PREFIX + cache.sku();
        redisTemplate.opsForValue().set(key, cache, TTL);
        log.debug("[StockRedisRepository] Saved sku={} qty={}", cache.sku(), cache.quantity());
    }

    public void deleteBySku(String sku) {
        String key = KEY_PREFIX + sku;
        redisTemplate.delete(key);
    }
}
