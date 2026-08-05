package com.eagle.gateway.server.filter.factory;

import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.alibaba.fastjson.JSONObject;
import com.eagle.gateway.server.domain.LoginUser;
import com.eagle.gateway.server.domain.RedisCache;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.factory.AbstractGatewayFilterFactory;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;

import com.eagle.gateway.server.enums.ServerErrorCode;
import com.eagle.gateway.server.enums.ServerExchangeKey;
import com.eagle.gateway.server.exception.ServerException;

import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;

import java.util.Base64;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
public class AuthGatewayFilterFactory extends AbstractGatewayFilterFactory<AuthGatewayFilterFactory.Config> {

	@Autowired
	private RedisCache redisCache;

	// session有状态验证
	/*
	 * @Override
	 * public GatewayFilter apply(Config config) {
	 * return (exchange, chain) -> {
	 * log.debug("========进入认证过滤器========");
	 * 
	 * // 过滤白名单
	 * Object isWhitelistUrlFlag =
	 * exchange.getAttribute(ServerExchangeKey.is_whitelist_url.name());
	 * if (null != isWhitelistUrlFlag &&
	 * Boolean.valueOf(isWhitelistUrlFlag.toString()))
	 * return chain.filter(exchange);
	 * 
	 * WebSession webSession = exchange.getSession().block();
	 * if (null == webSession.getAttribute(ServerExchangeKey.gw_user.name()))
	 * throw new ServerException(ServerErrorCode.AUTHENTICATE_FAILED);
	 * 
	 * try {
	 * exchange.getAttributes().put(ServerExchangeKey.appid.name(),
	 * webSession.getAttribute(ServerExchangeKey.appid.name()));
	 * exchange.getAttributes().put(ServerExchangeKey.gw_session.name(),
	 * webSession.getAttribute(ServerExchangeKey.gw_user.name()));
	 * return chain.filter(exchange);
	 * } catch (Exception e) {
	 * log.error(e.getMessage(), e);
	 * throw new ServerException(ServerErrorCode.AUTHENTICATE_FAILED);
	 * }
	 * };
	 * }
	 */
	// token无状态认证
	// AuthGatewayFilterFactory.java
	@Override
	public GatewayFilter apply(Config config) {
		return (exchange, chain) -> {
			// 1. 白名单过滤（逻辑不变）
			Object isWhitelistUrlFlag = exchange.getAttribute(ServerExchangeKey.is_whitelist_url.name());
			if (null != isWhitelistUrlFlag && Boolean.parseBoolean(isWhitelistUrlFlag.toString())) {
				return chain.filter(exchange);
			}

			String path = exchange.getRequest().getPath().toString();
			if (path.contains("/api/user/login") || path.contains("/api/user/register")
					|| path.contains("/api/search/suggest") || path.contains("/api/image")
					|| path.contains("/api/v1/agent/health")
					|| path.contains("/api/v1/agent/ai-search")
					|| path.contains("/api/v1/agent/comment-callback")
					|| path.contains("/api/v1/agent/run")) {
				return chain.filter(exchange);
			}

			// 从请求头获取token
			String token = extractToken(exchange.getRequest());
			if (StrUtil.isBlank(token)) {
				return Mono.error(new ServerException(ServerErrorCode.AUTHENTICATE_FAILED));
			}

			String redisKey = "login:" + token;

			// 验证token有效性并获取用户信息
			// 1. redisCache.hasKey: 发起非阻塞Redis查询。
			// 返回Mono<Boolean>，表示"未来会得到一个布尔值"。
			return redisCache.hasKey(redisKey)
					// 2. flatMap: 链式处理。
					// 当hasKey返回结果后，根据结果决定下一步操作。
					// 如果结果依赖上一步的输出，必须使用flatMap将多个异步操作串联起来。
					.flatMap(hasKey -> {
						if (!hasKey) {
							// 3. Mono.error: 产生一个错误信号。
							// 在响应式流中，不推荐直接throw Exception，而是返回一个Error Mono，
							// 这样可以被下游的onErrorResume捕获。
							log.error("Token is invalid");
							return Mono.error(new ServerException(ServerErrorCode.AUTHENTICATE_FAILED));
						}
						// 继续进行下一个异步操作：获取过期时间
						return redisCache.getExpire(redisKey);
					})
					.flatMap(expire -> {
						// 继续进行下一个异步操作：获取缓存对象
						return redisCache.getCacheObject(redisKey);
					})
					.flatMap(cacheObject -> {
						String loginUserJson = cacheObject instanceof String
								? (String) cacheObject
								: JSONUtil.toJsonStr(cacheObject);
						LoginUser loginUser = JSONUtil.toBean(loginUserJson, LoginUser.class);
						if (loginUser == null || loginUser.getUser() == null) {
							log.error("User is invalid");
							return Mono.error(new ServerException(ServerErrorCode.AUTHENTICATE_FAILED));
						}

						// 将用户信息放入请求头传递给下游服务
						String userId = loginUser.getUser().getId() != null
								? String.valueOf(loginUser.getUser().getId())
								: "";
						String userName = loginUser.getUser().getUserName();
						String userInfo = JSONObject.toJSONString(loginUser);

						ServerHttpRequest mutatedRequest = exchange.getRequest().mutate()
								.header("X-User-Id", userId)
								.header("X-User-Name", userName != null ? userName : "")
								.header("X-User-Info", Base64.getEncoder().encodeToString(userInfo.getBytes()))
								.build();

						// 打印请求头中的内容，看看是否存入
						log.info("X-User-Id: {}", userId);

						// 刷新过期时间
						// 4. .then(...): 忽略上一步(expire)的返回值，只关心它执行完成。
						// 这里表示：等expire操作完成后，再执行chain.filter放行请求。
						// 确保了Redis更新和请求放行是有序的，但整体是非阻塞的。
						return redisCache.expire(redisKey, 30, TimeUnit.MINUTES)
								.then(chain.filter(exchange.mutate().request(mutatedRequest).build()));
					})
					// 5. onErrorResume: 全局异常捕获。
					// 捕获上述链中任何环节（hasKey, getExpire, getCacheObject）抛出的错误信号。
					.onErrorResume(e -> {
						if (e instanceof ServerException) {
							return Mono.error(e);
						}
						log.error("Authentication error", e);
						return Mono.error(new ServerException(ServerErrorCode.AUTHENTICATE_FAILED));
					});
		};
	}

	private String extractToken(ServerHttpRequest request) {
		String token = request.getHeaders().getFirst("Authorization");
		if (token != null) {
			token = token.trim();
			if (token.toLowerCase().startsWith("bearer ")) {
				return token.substring(7).trim();
			}
			return token;
		} else {
			return null;
		}
	}

	public AuthGatewayFilterFactory() {
		super(Config.class);
	}

	public static class Config {

	}

}
