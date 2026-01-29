package com.eagle.gateway.server.filter.factory;

import java.util.concurrent.TimeUnit;

import org.apache.commons.lang.math.NumberUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.factory.AbstractGatewayFilterFactory;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;

import com.eagle.gateway.server.enums.SecurityHeaderKey;
import com.eagle.gateway.server.enums.ServerErrorCode;
import com.eagle.gateway.server.exception.ServerException;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;

import lombok.Data;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
public class ReplayAttackGatewayFilterFactory
		extends AbstractGatewayFilterFactory<ReplayAttackGatewayFilterFactory.Config> {

	private static Cache<String, Boolean> reqidCache;

	@Override
	public GatewayFilter apply(Config config) {
		return (exchange, chain) -> {
			log.debug("========进入重放攻击检测过滤器========");

			if (reqidCache == null) {
				log.info("初始化重放攻击检测过滤器缓存，过期时间：" + config.expiredTime);
				reqidCache = CacheBuilder.newBuilder().expireAfterWrite(config.expiredTime, TimeUnit.SECONDS).build();
			}

			ServerHttpRequest request = exchange.getRequest();
			String reqid = request.getHeaders().getFirst(SecurityHeaderKey.REQID.value());
			String reqtime = request.getHeaders().getFirst(SecurityHeaderKey.REQTIME.value());
			// 作用于设置了reqid和reqtime的客户端
			if (StringUtils.isEmpty(reqid) || StringUtils.isEmpty(reqtime) || !StringUtils.isNumeric(reqtime))
				throw new ServerException(ServerErrorCode.ILLEGAL_SECURITY_HEADER);

			long reqTimeMillis = parseReqTimeMillis(reqtime);
			// 比对是否过期和重复（允许少量时钟偏差）
			if (checkExpired(reqTimeMillis, config.expiredTime, config.allowedSkewSeconds)
					|| reqidCache.getIfPresent(reqid) != null)
				throw new ServerException(ServerErrorCode.REPLAY_ATTACK_ERROR);

			reqidCache.put(reqid, true);
			return chain.filter(exchange);
		};
	}

	public ReplayAttackGatewayFilterFactory() {
		super(Config.class);
	}

	@Data
	public static class Config {
		// 允许的时钟偏差（秒）
		private int allowedSkewSeconds = 2;
		private int expiredTime;
	}

	private boolean checkExpired(long reqTimeMillis, int expiredTimeSeconds, int allowedSkewSeconds) {
		long now = System.currentTimeMillis();
		// 允许客户端时间稍微超前 allowedSkewSeconds
		return now - reqTimeMillis > (expiredTimeSeconds + allowedSkewSeconds) * 1000L;
	}

	private long parseReqTimeMillis(String reqtime) {
		// 13位认为是毫秒，10位认为是秒
		if (reqtime.length() >= 13) {
			return Long.parseLong(reqtime);
		} else {
			return Long.parseLong(reqtime) * 1000L;
		}
	}
}



//
//
//
//		## 类的整体功能
//
//[ReplayAttackGatewayFilterFactory](file:///E:/eagle-gateway/gateway-server/src/main/java/com/eagle/gateway/server/filter/factory/ReplayAttackGatewayFilterFactory.java) 是一个专门用于防范重放攻击(Replay Attack)的网关过滤器工厂类。重放攻击是指攻击者截获网络通信数据后，在稍后的时间重新发送这些数据包以达到欺骗系统的目的。
//
//		## 设计原理与工作流程
//
//### 1. 基本概念
//重放攻击防护通常通过以下机制实现：
//		- **请求唯一性标识**：通过 `x-ca-reqid` 头部提供唯一的请求ID
//- **时间戳验证**：通过 `x-ca-reqtime` 头部提供请求发起时间
//- **请求去重**：使用缓存记录已处理过的请求ID，防止重复处理
//
//### 2. 关键实现机制
//
//#### 请求头部验证
//```java
//String reqid = request.getHeaders().getFirst(SecurityHeaderKey.REQID.value());
//String reqtime = request.getHeaders().getFirst(SecurityHeaderKey.REQTIME.value());
//```
//
//		- 验证客户端是否提供了必需的安全头部
//- [SecurityHeaderKey](file:///E:/eagle-gateway/gateway-server/src/main/java/com/eagle/gateway/server/enums/SecurityHeaderKey.java#L-1) 枚举定义了标准化的安全头部名称 (`x-ca-reqid` 和 `x-ca-reqtime`)
//
//		#### 时间戳处理
//```java
//private long parseReqTimeMillis(String reqtime) {
//	// 13位认为是毫秒，10位认为是秒
//	if (reqtime.length() >= 13) {
//		return Long.parseLong(reqtime);
//	} else {
//		return Long.parseLong(reqtime) * 1000L;
//	}
//}
//```
//
//		- 自动识别时间戳格式（毫秒或秒），提高兼容性
//- 支持标准 Unix 时间戳和 JavaScript 时间戳格式
//
//#### 过期时间检查
//```java
//private boolean checkExpired(long reqTimeMillis, int expiredTimeSeconds, int allowedSkewSeconds) {
//	long now = System.currentTimeMillis();
//	// 允许客户端时间稍微超前 allowedSkewSeconds
//	return now - reqTimeMillis > (expiredTimeSeconds + allowedSkewSeconds) * 1000L;
//}
//```
//
//		- 防止旧的请求包在未来某个时间点被重新使用
//- 考虑到网络延迟和时钟偏差，允许一定的时差容错
//
//#### 请求去重机制
//```java
//if (reqidCache.getIfPresent(reqid) != null)
//		throw new ServerException(ServerErrorCode.REPLAY_ATTACK_ERROR);
//```
//
//		- 使用 Guava Cache 存储已处理的请求ID
//- 一旦发现重复的请求ID，立即拒绝请求
//
//### 3. 配置参数说明
//
//- `allowedSkewSeconds`: 允许的时钟偏差（默认2秒），处理客户端和服务端时间不同步的问题
//- `expiredTime`: 请求的有效期（秒），超过此时间的请求将被拒绝
//
//## 安全防护效果
//
//这个过滤器实现了多层防护：
//1. **时效性验证**：确保请求在合理的时间窗口内到达
//2. **唯一性验证**：确保相同请求不会被重复处理
//3. **完整性验证**：要求客户端提供必需的安全头部
//
//## 应用场景
//
//适用于需要高安全性的API接口，特别是在金融交易、身份验证、支付等敏感场景中，有效防止中间人截获请求后重复提交造成的安全风险。
//
//这种设计体现了Spring Cloud Gateway框架在安全方面的最佳实践，通过轻量级的头部信息实现有效的安全防护机制。