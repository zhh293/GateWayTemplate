#!/bin/bash
# Docker 环境下启动网关服务的脚本

# 设置环境变量
export NACOS_SERVER_ADDR="nacos:8848"
export REDIS_HOST="redis"

# 构建并启动服务
echo "正在启动网关服务..."

# 使用 docker run 方式启动（适用于已有镜像的情况）
docker run -d \
  --name gateway-server \
  --network gateway-network \
  -p 9000:9000 \
  -e SPRING_PROFILES_ACTIVE=dev \
  -e NACOS_SERVER_ADDR=$NACOS_SERVER_ADDR \
  -e REDIS_HOST=$REDIS_HOST \
  gateway-server:latest

echo "网关服务已启动，访问端口: 9000"