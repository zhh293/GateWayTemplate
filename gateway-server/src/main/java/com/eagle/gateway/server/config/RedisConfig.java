package com.eagle.gateway.server.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.core.resource.DefaultClientResources;
import org.springframework.boot.autoconfigure.data.redis.LettuceClientConfigurationBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.serializer.GenericJackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import org.springframework.data.redis.serializer.StringRedisSerializer;

@Configuration
public class RedisConfig {

    @Bean(destroyMethod = "shutdown")
    public ClientResources lettuceClientResources(Environment environment) {
        int defaultThreads = Math.max(4, Runtime.getRuntime().availableProcessors());
        int ioThreads = environment.getProperty("app.redis.lettuce.io-threads", Integer.class, 0);
        int computationThreads = environment.getProperty("app.redis.lettuce.computation-threads", Integer.class, 0);
        int effectiveIoThreads = ioThreads > 0 ? ioThreads : defaultThreads;
        int effectiveComputationThreads = computationThreads > 0 ? computationThreads : defaultThreads;

        return DefaultClientResources.builder()
                .ioThreadPoolSize(effectiveIoThreads)
                .computationThreadPoolSize(effectiveComputationThreads)
                .build();
    }

    @Bean
    public LettuceClientConfigurationBuilderCustomizer lettuceClientConfigurationBuilderCustomizer(
            ClientResources clientResources) {
        return builder -> builder.clientResources(clientResources);
    }

    @Bean
    public ReactiveRedisTemplate<String, Object> reactiveRedisTemplate(ReactiveRedisConnectionFactory factory) {
        StringRedisSerializer keySerializer = new StringRedisSerializer();
        GenericJackson2JsonRedisSerializer valueSerializer = new GenericJackson2JsonRedisSerializer(
                buildObjectMapper());

        RedisSerializationContext<String, Object> context = RedisSerializationContext
                .<String, Object>newSerializationContext(keySerializer)
                .value(RedisSerializationContext.SerializationPair.fromSerializer(valueSerializer))
                .hashKey(RedisSerializationContext.SerializationPair.fromSerializer(keySerializer))
                .hashValue(RedisSerializationContext.SerializationPair.fromSerializer(valueSerializer))
                .build();

        return new ReactiveRedisTemplate<>(factory, context);
    }

    @Bean
    public ReactiveStringRedisTemplate reactiveStringRedisTemplate(ReactiveRedisConnectionFactory factory) {
        return new ReactiveStringRedisTemplate(factory);
    }

    private ObjectMapper buildObjectMapper() {
        return new ObjectMapper();
    }
}
