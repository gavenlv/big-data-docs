# RabbitMQ 本地Docker Compose部署

## 目录说明

```
deploy/
├── docker-compose.yaml          # 单节点部署
├── docker-compose-ha.yaml      # 高可用集群部署（3节点）
├── conf/
│   ├── rabbitmq.conf           # 主配置文件
│   ├── enabled_plugins         # 启用的插件
│   └── definitions.json         # 预定义的交换器、队列、用户等
├── plugins/
│   └── rabbitmq_delayed_message_exchange-3.12.0.ez  # 延迟消息插件
└── scripts/
    ├── init.sh                 # 初始化脚本
    └── cluster-join.sh         # 集群加入脚本
```

## 快速开始

### 1. 单节点部署

```bash
# 进入部署目录
cd d:/workspace/github/big-data-docs/rabbitmq/deploy

# 启动单节点RabbitMQ
docker-compose -f docker-compose.yaml up -d

# 查看容器状态
docker ps | grep rabbitmq

# 查看日志
docker logs -f rabbitmq

# 访问管理界面
# http://localhost:15672
# 用户名: admin
# 密码: admin123
```

### 2. 高可用集群部署

```bash
# 启动3节点集群
docker-compose -f docker-compose-ha.yaml up -d

# 等待所有节点启动完成（约30秒）
sleep 30

# 检查集群状态
docker exec rabbitmq1 rabbitmqctl cluster_status

# 查看节点列表
docker exec rabbitmq1 rabbitmqctl status
```

### 3. 验证部署

```bash
# 测试AMQP连接
docker exec rabbitmq rabbitmqctl status

# 测试管理界面
curl -u admin:admin123 http://localhost:15672/api/overview

# 创建测试队列
docker exec rabbitmq rabbitmqadmin declare queue \
  --username=admin --password=admin123 \
  name=test-queue durable=true

# 发送测试消息
docker exec rabbitmq rabbitmqadmin publish \
  --username=admin --password=admin123 \
  --routing-key=test \
  --payload="Hello RabbitMQ!"

# 消费测试消息
docker exec rabbitmq rabbitmqadmin get \
  --username=admin --password=admin123 \
  --queue=test-queue
```

## 集群节点说明

### 节点信息

| 节点 | 主机名 | AMQP端口 | 管理界面端口 |
|------|--------|----------|--------------|
| node1 | rmq1 | 5672 | 15672 |
| node2 | rmq2 | 5672 | - |
| node3 | rmq3 | 5672 | - |

### 集群架构

```
┌─────────────────────────────────────────────────────────────┐
│                    RabbitMQ 集群架构                        │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────┐   ┌─────────┐   ┌─────────┐                  │
│  │ RabbitMQ│   │ RabbitMQ│   │ RabbitMQ│                  │
│  │  Node1  │◀─▶│  Node2  │◀─▶│  Node3  │                  │
│  │(Master) │   │ (Slave) │   │ (Slave) │                  │
│  └────┬────┘   └─────────┘   └─────────┘                  │
│       │                                                  │
│       └────────────────┬─────────────────┘                │
│                        ▼                                  │
│              ┌─────────────────┐                          │
│              │   负载均衡器    │                          │
│              │  (客户端配置)   │                          │
│              └─────────────────┘                          │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

## 配置说明

### 环境变量

| 变量名 | 默认值 | 说明 |
|--------|--------|------|
| RABBITMQ_DEFAULT_USER | admin | 默认用户名 |
| RABBITMQ_DEFAULT_PASS | admin123 | 默认密码 |
| RABBITMQ_ERLANG_COOKIE | - | 集群通信密钥 |

### 端口映射

| 端口 | 协议 | 说明 |
|------|------|------|
| 5672 | AMQP | 消息通信端口 |
| 15672 | HTTP | 管理界面端口 |
| 25672 | - | 集群内部通信 |
| 4369 | - | EPMD端口 |

## 常用命令

### 容器管理

```bash
# 停止服务
docker-compose -f docker-compose.yaml down

# 停止并删除数据
docker-compose -f docker-compose.yaml down -v

# 重启服务
docker-compose -f docker-compose.yaml restart

# 进入容器
docker exec -it rabbitmq /bin/bash
```

### RabbitMQ管理

```bash
# 查看集群状态
docker exec rabbitmq1 rabbitmqctl cluster_status

# 创建用户
docker exec rabbitmq1 rabbitmqctl add_user username password

# 设置用户角色
docker exec rabbitmq1 rabbitmqctl set_user_tags username administrator

# 设置用户权限
docker exec rabbitmq1 rabbitmqctl set_permissions -p / username ".*" ".*" ".*"

# 查看队列
docker exec rabbitmq1 rabbitmqctl list_queues name messages consumers

# 查看连接
docker exec rabbitmq1 rabbitmqctl list_connections

# 开启追踪
docker exec rabbitmq1 rabbitmqctl trace_on

# 停止追踪
docker exec rabbitmq1 rabbitmqctl trace_off
```

### 日志查看

```bash
# 查看容器日志
docker logs -f rabbitmq

# 查看RabbitMQ日志
docker exec rabbitmq tail -f /var/log/rabbitmq/rabbit@rabbitmq.log

# 实时跟踪所有日志
docker exec rabbitmq rabbitmqctl log_tail -t 100
```

## 数据持久化

部署的数据存储在以下目录：

```
deploy/
├── data/                    # RabbitMQ数据目录
│   ├── mnesia/             # 节点数据
│   └── rabbit@rabbitmq/    # 特定节点数据
├── log/                     # 日志目录
└── rabbitmq.conf           # 配置文件
```

**重要**：生产环境请务必配置数据持久化，避免数据丢失。

## 故障排除

### 1. 容器启动失败

```bash
# 查看详细错误
docker-compose -f docker-compose.yaml logs

# 检查端口占用
netstat -an | grep 5672
netstat -an | grep 15672
```

### 2. 集群节点无法通信

```bash
# 检查Erlang Cookie是否一致
docker exec rabbitmq1 cat /var/lib/rabbitmq/.erlang.cookie
docker exec rabbitmq2 cat /var/lib/rabbitmq/.erlang.cookie

# 重置并重新加入集群
docker exec rabbitmq2 rabbitmqctl stop_app
docker exec rabbitmq2 rabbitmqctl reset
docker exec rabbitmq2 rabbitmqctl join_cluster rabbit@rmq1
docker exec rabbitmq2 rabbitmqctl start_app
```

### 3. 磁盘空间不足

```bash
# 查看磁盘使用
docker exec rabbitmq df -h

# 清理日志
docker exec rabbitmq rabbitmqctl rotate_logs

# 清理旧消息
docker exec rabbitmq rabbitmqctl purge_queue queue_name
```

## 卸载

```bash
# 停止所有服务
docker-compose -f docker-compose.yaml down
docker-compose -f docker-compose-ha.yaml down

# 删除数据目录
rm -rf data/ log/

# 删除Docker镜像
docker rmi rabbitmq:3.12-management
```
