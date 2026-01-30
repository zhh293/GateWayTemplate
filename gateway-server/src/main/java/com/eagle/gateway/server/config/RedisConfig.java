package com.eagle.gateway.server.config;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

import com.eagle.gateway.server.security.session.SessionManager;
import org.springframework.data.redis.serializer.StringRedisSerializer;

@Configuration
public class RedisConfig {

	@Autowired
	private RedisConnectionFactory connectionFactory;

	@Autowired
	private MessageListener messageListener;

	@Bean
	public RedisMessageListenerContainer container() {
		RedisMessageListenerContainer container = new RedisMessageListenerContainer();
		container.setConnectionFactory(connectionFactory);
		container.addMessageListener(messageListener, new ChannelTopic(SessionManager.SESSION_REDIS_TOPIC));
		return container;
	}
	@Bean
	public RedisTemplate<String, Object> redisTemplate(RedisConnectionFactory redisConnectionFactory) {
		RedisTemplate<String, Object> redisTemplate = new RedisTemplate<>();
		redisTemplate.setConnectionFactory(redisConnectionFactory);

		// 核心：设置所有序列化器为StringRedisSerializer
		StringRedisSerializer stringRedisSerializer = new StringRedisSerializer();
		// Key序列化器
		redisTemplate.setKeySerializer(stringRedisSerializer);
		// Value序列化器
		redisTemplate.setValueSerializer(stringRedisSerializer);
		// Hash Key序列化器
		redisTemplate.setHashKeySerializer(stringRedisSerializer);
		// Hash Value序列化器
		redisTemplate.setHashValueSerializer(stringRedisSerializer);

		// 初始化RedisTemplate
		redisTemplate.afterPropertiesSet();
		return redisTemplate;
	}
}
