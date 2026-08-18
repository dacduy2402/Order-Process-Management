package com.dogoo.inventory.config;

import com.dogoo.inventory.readmodel.StockAvailabilityCache;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.Jackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.StringRedisSerializer;

@Configuration
public class RedisConfig {

    @Bean
    public RedisTemplate<String, StockAvailabilityCache> stockRedisTemplate(RedisConnectionFactory connectionFactory) {
        RedisTemplate<String, StockAvailabilityCache> template = new RedisTemplate<>();
        template.setConnectionFactory(connectionFactory);
        template.setKeySerializer(new StringRedisSerializer());
        template.setHashKeySerializer(new StringRedisSerializer());
        template.setValueSerializer(new Jackson2JsonRedisSerializer<>(StockAvailabilityCache.class));
        template.afterPropertiesSet();
        return template;
    }
}
