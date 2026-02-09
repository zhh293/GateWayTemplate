package com.eagle.gateway.server.filter.factory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import com.eagle.gateway.server.util.EncodingUtils;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.lang3.StringUtils;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.factory.AbstractGatewayFilterFactory;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;

import com.eagle.gateway.server.enums.ServerErrorCode;
import com.eagle.gateway.server.enums.ServerExchangeKey;
import com.eagle.gateway.server.exception.ServerException;
import com.eagle.gateway.server.prop.SqlInjectProperties;

import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.util.CollectionUtils;
import org.springframework.util.MultiValueMap;
import org.springframework.util.PathMatcher;
import org.springframework.web.util.UriComponents;
import org.springframework.web.util.UriComponentsBuilder;

import reactor.core.publisher.Mono;

@Component
@Slf4j
public class SqlInspectGatewayFilterFactory
        extends AbstractGatewayFilterFactory<SqlInspectGatewayFilterFactory.Config> {

    // 注入配置类（非静态，避免并发问题）
    private final SqlInjectProperties sqlInjectProperties;

    // 提取ObjectMapper为静态常量，避免每次请求创建实例
    private static final ObjectMapper objectMapper = new ObjectMapper();

    private final PathMatcher pathMatcher;

    public SqlInspectGatewayFilterFactory(SqlInjectProperties sqlInjectProperties, PathMatcher pathMatcher) {
        super(Config.class);
        this.sqlInjectProperties = sqlInjectProperties;
        this.pathMatcher = pathMatcher;
    }

    @Override
    public GatewayFilter apply(Config config) {
        return (exchange, chain) -> {
            ServerHttpRequest request = exchange.getRequest();
            String clientIp = getClientIp(request); // 获取客户端IP（用于日志）

            String path = request.getURI().getPath();

            // 检查是否在排除路径中（Ant风格匹配）
            if (config.getExcludePaths().stream().anyMatch(pattern -> pathMatcher.match(pattern, path))) {
                return chain.filter(exchange); // 跳过检测
            }
            // 1. 检测路径参数
            if (config.isIncludePathParams()) {
                Map<String, String> pathParams = exchange
                        .getAttribute(ServerWebExchangeUtils.URI_TEMPLATE_VARIABLES_ATTRIBUTE);
                if (pathParams != null) {
                    for (String value : pathParams.values()) {
                        if (isInject(EncodingUtils.fullDecode(value), clientIp, "path-param")) {
                            return Mono.error(new ServerException(ServerErrorCode.SQL_INJECT_ERROR));
                        }
                    }
                }
            }

            // 2. 检测Query参数（解码后）
            if (config.isIncludeQueryParams()) {
                // 核心修改：从ServerHttpRequest中正确获取查询参数MultiValueMap
                UriComponents uriComponents = UriComponentsBuilder.fromUri(request.getURI()).build();
                MultiValueMap<String, String> queryParams = uriComponents.getQueryParams();

                // 空值保护：无查询参数时直接跳过，避免空指针
                if (queryParams != null && !queryParams.isEmpty()) {
                    for (List<String> values : queryParams.values()) {
                        for (String value : values) {
                            // 保留你原有检测逻辑，不做任何修改
                            if (isInject(EncodingUtils.fullDecode(value), clientIp, "query-param")) {
                                return Mono.error(new ServerException(ServerErrorCode.SQL_INJECT_ERROR));
                            }
                        }
                    }
                }
            }

            // 3. 检测请求头（配置需要检测的头，如User-Agent）
            if (config.isIncludeHeaders() && !CollectionUtils.isEmpty(config.getHeadersToCheck())) {
                HttpHeaders headers = request.getHeaders();
                for (String headerName : config.getHeadersToCheck()) {
                    List<String> values = headers.get(headerName);
                    if (values != null) {
                        for (String value : values) {
                            if (isInject(EncodingUtils.fullDecode(value), clientIp, "header:" + headerName)) {
                                return Mono.error(new ServerException(ServerErrorCode.SQL_INJECT_ERROR));
                            }
                        }
                    }
                }
            }

            // 4. 检测请求体（根据Content-Type解析）
            if (config.isIncludeBody()) {
                String bodyData = exchange.getAttribute(ServerExchangeKey.requestBody.name());
                if (StringUtils.isNotEmpty(bodyData)) {
                    // 解析body（支持JSON/Form/XML等）
                    List<String> bodyValues = parseBody(bodyData, request.getHeaders().getContentType());
                    for (String value : bodyValues) {
                        if (isInject(EncodingUtils.fullDecode(value), clientIp, "body")) {
                            return Mono.error(new ServerException(ServerErrorCode.SQL_INJECT_ERROR));
                        }
                    }
                }
            }

            return chain.filter(exchange);
        };
    }

    // 解析不同类型的body，提取所有字段值
    private List<String> parseBody(String bodyData, MediaType contentType) {
        List<String> values = new ArrayList<>();
        if (contentType == null)
            return values;

        if (MediaType.APPLICATION_JSON.isCompatibleWith(contentType)) {
            // 解析JSON（递归提取所有值）
            values.addAll(parseJson(bodyData));
        } else if (MediaType.APPLICATION_FORM_URLENCODED.isCompatibleWith(contentType)) {
            // 解析表单
            MultiValueMap<String, String> formData = UriComponentsBuilder.newInstance()
                    .query(bodyData)
                    .build()
                    .getQueryParams();
            formData.values().forEach(values::addAll);
        }
        // 可扩展XML、Multipart等类型
        return values;
    }

    // 递归解析JSON，提取所有值
    private List<String> parseJson(String json) {
        List<String> values = new ArrayList<>();
        try {
            JsonNode node = objectMapper.readTree(json);
            extractJsonValues(node, values);
        } catch (Exception e) {
            log.warn("解析JSON失败: {}", e.getMessage());
        }
        return values;
    }

    private void extractJsonValues(JsonNode node, List<String> values) {
        if (node.isObject()) {
            node.fields().forEachRemaining(field -> extractJsonValues(field.getValue(), values));
        } else if (node.isArray()) {
            node.elements().forEachRemaining(element -> extractJsonValues(element, values));
        } else if (node.isValueNode()) {
            values.add(node.asText());
        }
    }

    // 检测是否为注入内容（含日志记录）
    private boolean isInject(String content, String clientIp, String source) {
        if (StringUtils.isEmpty(content))
            return false;
        boolean matched = sqlInjectProperties.match(content);
        if (matched) {
            log.warn("检测到SQL注入尝试: 来源={}, 客户端IP={}, 内容={}", source, clientIp, content);
        }
        return matched;
    }

    // 获取客户端真实IP（处理代理场景）
    private String getClientIp(ServerHttpRequest request) {
        return request.getHeaders().getFirst("X-Forwarded-For") != null
                ? request.getHeaders().getFirst("X-Forwarded-For").split(",")[0].trim()
                : request.getRemoteAddress().getAddress().getHostAddress();
    }

    @Data
    public static class Config {
        private boolean includePathParams = true; // 是否检测路径参数
        private boolean includeQueryParams = true; // 是否检测Query参数
        private boolean includeHeaders = false; // 是否检测请求头
        private List<String> headersToCheck = Arrays.asList("User-Agent", "Referer"); // 需要检测的头
        private boolean includeBody = true; // 是否检测body
        private List<String> excludePaths = new ArrayList<>(); // 排除的路径（Ant风格）
        private List<String> excludeParams = new ArrayList<>(); // 排除的参数名
    }
}

/*
 * app:
 * sql-inject:
 * regex: >
 * (\b(select|insert|update|delete|drop|truncate|alter|exec|union|create|grant|
 * revoke|declare|fetch|load_file|into|from|where|group by|order
 * by|having|join|like|in|exists|between)\b)|
 * (['";\\/\(\)\[\]\{\}])|
 * (--|#|\/\*.*\*\/)
 * 
 */
