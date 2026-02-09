package com.eagle.gateway.server.filter.factory;

import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.factory.AbstractGatewayFilterFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;
import com.eagle.gateway.server.enums.ServerErrorCode;
import com.eagle.gateway.server.exception.ServerException;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

import java.net.InetAddress;
import java.util.Arrays;
import java.util.List;

/**
 * 基于Redis的限流过滤器工厂
 * 支持令牌桶算法实现限流
 */
@Slf4j
@Component
public class LimitRateGatewayFilterFactory extends AbstractGatewayFilterFactory<LimitRateGatewayFilterFactory.Config> {

    /**
     * Redis Lua脚本，实现令牌桶算法
     * 1. 获取当前桶中的令牌数
     * 2. 计算距离上次请求的时间差，补充相应令牌数
     * 3. 如果令牌数超过桶容量，则设为桶容量
     * 4. 如果令牌数足够，则扣除请求所需令牌数并返回1，否则返回0
     */
    private static final String LIMIT_SCRIPT = "local key = KEYS[1] " +
            "local capacity = tonumber(ARGV[1]) " +
            "local refillRate = tonumber(ARGV[2]) " +
            "local now = tonumber(ARGV[3]) " +
            "local requestedTokens = tonumber(ARGV[4]) " +
            "local lastRefillTimeKey = key .. ':lastRefillTime' " +
            "local tokensKey = key .. ':tokens' " +
            "local lastRefillTime = tonumber(redis.call('GET', lastRefillTimeKey)) " +
            "if lastRefillTime == nil then " +
            "  lastRefillTime = now " +
            "  redis.call('SET', lastRefillTimeKey, lastRefillTime) " +
            "  redis.call('SET', tokensKey, capacity) " +
            "end " +
            "local tokens = tonumber(redis.call('GET', tokensKey)) " +
            "if tokens == nil then " +
            "  tokens = capacity " +
            "end " +
            "local deltaTime = math.max(0, now - lastRefillTime) " +
            "local newTokens = math.min(capacity, tokens + deltaTime * refillRate) " +
            "if newTokens >= requestedTokens then " +
            "  redis.call('SET', tokensKey, newTokens - requestedTokens) " +
            "  redis.call('SET', lastRefillTimeKey, now) " +
            "  return 1 " +
            "else " +
            "  redis.call('SET', tokensKey, newTokens) " +
            "  redis.call('SET', lastRefillTimeKey, now) " +
            "  return 0 " +
            "end";

    @Autowired
    private ReactiveStringRedisTemplate reactiveRedisTemplate;

    private final RedisScript<Long> redisScript;

    // 网关服务名前缀，避免多服务限流Key冲突（和application.yml中的spring.application.name一致）
    private static final String GATEWAY_PREFIX = "gateway-server:";

    public LimitRateGatewayFilterFactory() {
        super(Config.class);
        this.redisScript = RedisScript.of(LIMIT_SCRIPT, Long.class);
    }

    @Override
    public GatewayFilter apply(Config config) {
        return (exchange, chain) -> {
            // 构建限流key，支持基于IP、用户、API等维度的限流
            String key = buildRateLimitKey(exchange.getRequest(), config);
            log.debug("限流检查，key: {}, 配置: 容量{} | 填充速率{} | 单次消耗{}",
                    key, config.getCapacity(), config.getRefillRate(), config.getRequestedTokens());

            // 获取当前时间戳（秒）
            long now = System.currentTimeMillis() / 1000;

            // 执行Lua脚本进行限流判断
            // 1. reactiveRedisTemplate.execute: 非阻塞执行Lua脚本。
            // 它不会阻塞当前线程等待Redis返回，而是立即返回一个Flux<T>流对象。
            // 当Redis响应时，数据会通过这个流推送到后续的操作链中。
            return reactiveRedisTemplate.execute(
                    redisScript,
                    Arrays.asList(key),
                    Arrays.asList(
                            String.valueOf(config.getCapacity()),
                            String.valueOf(config.getRefillRate()),
                            String.valueOf(now),
                            String.valueOf(config.getRequestedTokens())))
                    // 2. .next(): Lua脚本通常只返回一个结果。
                    // execute返回的是Flux（0-N个元素），next()将其转换为Mono（0-1个元素）。
                    // 它只取流中的第一个元素，非常适合处理单值返回的脚本。
                    .next()
                    // 3. .flatMap: 核心的“异步流转换与衔接”方法。
                    // 作用：
                    // (1) 衔接异步操作：当上一步(Redis脚本)执行完毕并产出结果(allowed)时，自动触发此回调。
                    // (2) 扁平化转换：它要求返回一个新的Mono流（如Mono.error或chain.filter），并将其“展开”合并到当前流中。
                    // 如果使用.map，会得到Mono<Mono<Void>>（嵌套流），而flatMap直接返回Mono<Void>，方便后续处理。
                    // 使用细节：
                    // - 在Lambda中，我们可以拿到上一步的结果(allowed)进行业务判断。
                    // - 必须返回一个Mono对象，不能返回普通值（如void或boolean）。
                    // - 整个过程是非阻塞的，线程不会在此通过wait/sleep等待，而是通过回调机制驱动。
                    .flatMap(allowed -> {
                        // 脚本执行结果空值判断（增加日志，方便排查）
                        if (allowed == null) {
                            log.warn("Lua脚本执行结果为null，放行请求，限流key: {}", key);
                            return chain.filter(exchange);
                        }

                        // 如果返回0表示被限流
                        if (allowed == 0) {
                            log.warn("请求被限流，限流key: {}, 限流维度: {}", key, config.getLimitType());
                            // 4. Mono.error: 返回一个包含错误的Mono流。
                            // 这会触发下游的onErrorResume或直接中断请求，而不是抛出Java异常（避免栈回溯开销）。
                            return Mono.error(new ServerException(ServerErrorCode.REQUEST_FUSE_ERROR, "请求过于频繁，请稍后再试"));
                        }

                        log.debug("限流检查通过，放行请求，限流key: {}", key);
                        // 5. chain.filter: 继续执行过滤器链的下一个环节。
                        // 这也是一个异步操作，返回Mono<Void>。
                        return chain.filter(exchange);
                    })
                    // 6. .onErrorResume: 响应式的“异常捕获”。
                    // 当流中出现错误信号时（如Redis连接失败、脚本错误等），会进入此回调。
                    // 这里实现了“降级策略”：如果Redis挂了，为了不影响业务，默认放行请求。
                    .onErrorResume(e -> {
                        if (e instanceof ServerException) {
                            return Mono.error(e);
                        }
                        // Redis异常处理，避免因限流服务不可用影响主流程
                        log.error("限流检查异常，放行请求", e);
                        // 出现异常时默认放行请求，保证服务可用性
                        return chain.filter(exchange);
                    });
        };
    }

    /**
     * 构建限流使用的Redis key
     * 
     * @param request 当前请求
     * @param config  限流配置
     * @return 限流key
     */
    private String buildRateLimitKey(org.springframework.http.server.reactive.ServerHttpRequest request,
            Config config) {
        StringBuilder keyBuilder = new StringBuilder(GATEWAY_PREFIX).append("rate_limit:");

        // 根据配置选择限流维度
        switch (config.getLimitType()) {
            case IP:
                // 修复：处理request.getRemoteAddress()为null的情况，避免空指针
                InetAddress inetAddress = request.getRemoteAddress() != null ? request.getRemoteAddress().getAddress()
                        : null;
                String remoteAddr = inetAddress != null ? inetAddress.getHostAddress() : "unknown-ip";
                keyBuilder.append("ip:").append(remoteAddr);
                break;
            case API:
                // 拼接API路径，作为限流key
                String apiPath = request.getURI().getPath();
                keyBuilder.append("api:").append(apiPath.replace("/", "_")); // 替换/为_，让Redis Key更友好
                break;
            case USER:
                // 从请求头获取用户标识，需要前置认证过滤器支持
                String userId = request.getHeaders().getFirst("X-User-Id");
                keyBuilder.append("user:").append(userId != null ? userId : "anonymous");
                break;
            default:
                keyBuilder.append("default:unknown");
        }

        return keyBuilder.toString();
    }

    /**
     * 限流配置类
     */
    @Data
    public static class Config {
        /**
         * 令牌桶容量
         */
        private int capacity = 100;

        /**
         * 令牌填充速率（每秒补充的令牌数）
         */
        private int refillRate = 10;

        /**
         * 单次请求消耗的令牌数
         */
        private int requestedTokens = 1;

        /**
         * 限流维度类型
         */
        private LimitType limitType = LimitType.IP;
    }

    /**
     * 限流维度枚举
     */
    public enum LimitType {
        /**
         * 基于IP限流
         */
        IP,

        /**
         * 基于API路径限流
         */
        API,

        /**
         * 基于用户限流
         */
        USER
    }
}