# RabbitMQ监控和管理

## 本章导学

**学完本章后，你将能够：**

- 掌握Management插件的使用和配置
- 学会集成Prometheus进行指标监控
- 理解RabbitMQ日志管理
- 掌握集群健康检查方法
- 学会性能调优和常见问题诊断

---

# 第一部分：Management插件

## 1.1 Management插件概述

### 1.1.1 功能特性

```
RabbitMQ Management 插件：

┌─────────────────────────────────────────────────────────────────┐
│              Management 插件功能                                 │
└─────────────────────────────────────────────────────────────────┘

1. Web 管理界面
   ├── 节点状态监控
   ├── 队列/交换机/绑定管理
   ├── 用户和权限管理
   ├── 连接和通道监控
   └── 消息预览和测试

2. REST API
   ├── 所有 Web 功能都有对应的 API
   ├── 可用于自动化管理
   ├── 支持监控和告警集成

3. 指标导出
   ├── 内置指标
   ├── 可被 Prometheus 抓取

默认端口：15672

访问地址：
- 本地: http://localhost:15672
- 默认用户: admin / admin123
```

### 1.1.2 启用插件

```
启用 Management 插件：

1. 容器启动时启用 (通过 enabled_plugins)

# enabled_plugins 文件内容
[rabbitmq_management,rabbitmq_prometheus,rabbitmq_management_agent].

2. 命令行启用

rabbitmq-plugins enable rabbitmq_management
rabbitmq-plugins enable rabbitmq_prometheus

3. 验证插件状态

rabbitmq-plugins list
# 应该看到 [E] 标记的插件

Enabled plugins:
 * rabbitmq_management
 * rabbitmq_prometheus
 * rabbitmq_management_agent
```

---

## 1.2 Management API

### 1.2.1 API概览

```
Management API 端点：

┌─────────────────────────────────────────────────────────────────┐
│                    常用 API 端点                                  │
└─────────────────────────────────────────────────────────────────┘

# 概览和统计
GET /api/overview                          # 集群概览
GET /api/nodes                             # 节点列表
GET /api/health/checks/up                  # 健康检查

# 队列管理
GET /api/queues                            # 所有队列
GET /api/queues/{vhost}/{name}             # 特定队列
POST /api/queues/{vhost}                   # 创建队列
DELETE /api/queues/{vhost}/{name}          # 删除队列

# 交换机管理
GET /api/exchanges                         # 所有交换机
POST /api/exchanges/{vhost}                # 创建交换机

# 绑定管理
GET /api/bindings/{vhost}                 # 所有绑定
POST /api/bindings/{vhost}                # 创建绑定

# 用户管理
GET /api/users                             # 所有用户
POST /api/users                           # 创建用户
DELETE /api/users/{username}               # 删除用户

# 连接和通道
GET /api/connections                       # 所有连接
GET /api/channels                          # 所有通道

# 消息操作
POST /api/exchanges/{vhost}/{name}/publish # 发布消息
GET /api/queues/{vhost}/{name}/get        # 获取消息

# 定义导入导出
GET /api/definitions                       # 导出所有定义
POST /api/definitions                      # 导入定义
```

### 1.2.2 API调用示例

```
Management API 调用示例：

1. 基本认证
# 用户名: admin
# 密码: admin123
# Base64: YWRtaW46YWRtaW4xMjM=

curl -u admin:admin123 http://localhost:15672/api/overview

2. 获取集群概览

curl -s -u admin:admin123 http://localhost:15672/api/overview | jq .

输出示例：
{
  "rabbitmq_version": "3.12.14",
  "erlang_version": "25.3.2.15",
  "cluster_name": "rabbit@rabbitmq-server-0",
  "queue_totals": {
    "messages": 42,
    "messages_ready": 40,
    "messages_unacknowledged": 2
  }
}

3. 获取所有队列

curl -s -u admin:admin123 http://localhost:15672/api/queues | jq '.[] | {name, messages, durable}'

4. 创建队列

curl -s -u admin:admin123 -X PUT \
  -H "content-type:application/json" \
  http://localhost:15672/api/queues/%2F/test_queue \
  -d '{"durable":true}'

5. 发布消息

curl -s -u admin:admin123 -X POST \
  -H "content-type:application/json" \
  http://localhost:15672/api/exchanges/%2F/direct_exchange/publish \
  -d '{"routing_key":"test","properties":{},"payload":"Hello World","payload_encoding":"string"}'

6. 获取消息

curl -s -u admin:admin123 -X POST \
  -H "content-type:application/json" \
  http://localhost:15672/api/queues/%2F/test_queue/get \
  -d '{"count":10,"ackmode":"ack_requeue_false","encoding":"auto"}'

7. 导出定义

curl -s -u admin:admin123 http://localhost:15672/api/definitions > definitions.json

8. 导入定义

curl -s -u admin:admin123 -X POST \
  -H "content-type:application/json" \
  --data-binary @definitions.json \
  http://localhost:15672/api/definitions
```

### 1.2.3 Kubernetes中的API调用

```
在 Kubernetes 中调用 Management API：

方法1：端口转发

kubectl port-forward -n rabbitmq-system svc/rabbitmq 15672:15672
# 然后本地调用
curl -u admin:admin123 http://localhost:15672/api/overview

方法2：Exec into Pod

kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  curl -u admin:admin123 http://localhost:15672/api/overview

方法3：创建专用 Service

apiVersion: v1
kind: Service
metadata:
  name: rabbitmq-mgmt
  namespace: rabbitmq-system
spec:
  type: ClusterIP
  selector:
    app: rabbitmq
  ports:
    - name: management
      port: 15672
      targetPort: 15672

# 然后从集群内部调用
kubectl run -it --rm debug --image=curlimages/curl --restart=Never -- \
  curl -u admin:admin123 http://rabbitmq-mgmt:15672/api/overview
```

---

# 第二部分：Prometheus监控

## 2.1 Prometheus插件配置

### 2.1.1 启用Prometheus插件

```
启用 Prometheus 插件：

rabbitmq.conf 配置：

# 启用 Prometheus exporter
prometheus.enabled = true
prometheus.port = 15692
prometheus.tcp_opts = #{keepalive => true}

enabled_plugins：

[rabbitmq_management,rabbitmq_prometheus,rabbitmq_management_agent].

验证：
rabbitmq-plugins list | grep prometheus
# [E] rabbitmq_prometheus
```

### 2.1.2 Prometheus抓取配置

```
Prometheus 配置：

# prometheus.yml

scrape_configs:
  - job_name: 'rabbitmq'
    static_configs:
      - targets: ['rabbitmq:15692']
    metrics_path: '/metrics'
    scrape_interval: 15s
```

Kubernetes 中的 ServiceMonitor：

```yaml
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: rabbitmq
  namespace: rabbitmq-system
spec:
  selector:
    matchLabels:
      app: rabbitmq
  endpoints:
    - port: prometheus
      path: /metrics
      interval: 15s
```

---

## 2.2 关键指标

### 2.2.1 核心指标列表

```
RabbitMQ Prometheus 指标：

┌─────────────────────────────────────────────────────────────────┐
│                    消息指标                                       │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│  rabbitmq_messages_total                                        │
│  - 队列中的消息总数                                             │
│  - 标签: queue, vhost                                          │
│                                                                 │
│  rabbitmq_messages_ready                                        │
│  - 等待消费的消息数                                             │
│  - 关键告警: > 10000                                            │
│                                                                 │
│  rabbitmq_messages_unacked                                      │
│  - 已投递但未确认的消息数                                        │
│  - 关键告警: 持续增长                                           │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                    连接指标                                       │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│  rabbitmq_connections                                           │
│  - 当前打开的连接数                                             │
│  - 标签: node                                                   │
│                                                                 │
│  rabbitmq_channels                                              │
│  - 当前打开的通道数                                             │
│  - 标签: node, connection                                       │
│                                                                 │
│  注意: 连接数过多会影响性能，建议监控连接创建速率                   │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                    内存和磁盘指标                                  │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│  rabbitmq_resident_memory_bytes                                 │
│  - RabbitMQ 进程占用的内存                                       │
│  - 标签: node                                                   │
│                                                                 │
│  rabbitmq_disk_space_available_bytes                            │
│  - 可用磁盘空间                                                 │
│  - 关键告警: < 5GB                                              │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                    文件描述符指标                                  │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│  rabbitmq_process_open_fds                                       │
│  - 打开的文件描述符数量                                          │
│  - 标签: node                                                   │
│                                                                 │
│  rabbitmq_process_max_fds                                        │
│  - 最大文件描述符限制                                            │
│                                                                 │
│  注意: 文件描述符耗尽会导致连接失败                                │
└─────────────────────────────────────────────────────────────────┘
```

### 2.2.2 重要告警规则

```
Prometheus AlertManager 告警规则：

groups:
  - name: rabbitmq
    rules:
      # 队列消息堆积
      - alert: RabbitMQQueueHighMessages
        expr: rabbitmq_messages_ready > 10000
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "RabbitMQ queue has high message count"
          description: "Queue {{ $labels.queue }} has {{ $value }} messages waiting"

      # 队列消息严重堆积
      - alert: RabbitMQQueueCriticalMessages
        expr: rabbitmq_messages_ready > 50000
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "RabbitMQ queue has critical message count"
          description: "Queue {{ $labels.queue }} has {{ $value }} messages - possible consumer issue"

      # 磁盘空间不足
      - alert: RabbitMQDiskSpaceLow
        expr: rabbitmq_disk_space_available_bytes < 5 * 1024 * 1024 * 1024
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "RabbitMQ disk space is low"
          description: "Available disk space is {{ $value | humanize1024 }}"

      # 连接数过多
      - alert: RabbitMQHighConnections
        expr: rabbitmq_connections > 1000
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "RabbitMQ has high connection count"
          description: "RabbitMQ has {{ $value }} connections"

      # 内存使用过高
      - alert: RabbitMQHighMemoryUsage
        expr: rabbitmq_resident_memory_bytes > 4 * 1024 * 1024 * 1024
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "RabbitMQ high memory usage"
          description: "Memory usage is {{ $value | humanize1024 }}"
```

---

# 第三部分：日志管理

## 3.1 日志配置

### 3.1.1 日志级别

```
日志级别配置：

rabbitmq.conf：

# 控制台日志级别
log.console.level = info

# 文件日志级别
log.file.level = info

日志级别选项：
┌──────────┬──────────────────────────────────────────────────────┐
│   级别    │                    说明                              │
├──────────┼──────────────────────────────────────────────────────┤
│  debug   │ 详细信息（调试用）                                    │
│  info    │ 一般信息（默认）                                     │
│  warning  │ 警告信息                                             │
│  error   │ 错误信息                                             │
│  none    │ 关闭日志                                             │
└──────────┴──────────────────────────────────────────────────────┘

分类日志：
# 只记录连接相关的日志
log.connection.level = info

# 只记录通道相关的日志
log.channel.level = info

# 只记录队列相关的日志
log.queue.level = info
```

### 3.1.2 日志输出

```
日志输出配置：

rabbitmq.conf：

# 控制台输出
log.console = true
log.console.formatter = json  # JSON 格式便于日志收集

# 文件输出
log.file = true
log.file.path = /var/log/rabbitmq
log.file.name = rabbitmq.log

# syslog 输出 (容器环境常用)
log.syslog = true
log.syslog.formatter = json
log.syslog.level = info

Kubernetes 日志收集建议：

┌─────────────────────────────────────────────────────────────────┐
│              日志收集架构                                         │
└─────────────────────────────────────────────────────────────────┘

RabbitMQ Pod ←── Fluentd/Fluent Bit ←── Elasticsearch ←── Kibana
                        │
                        └──► Prometheus (指标)

推荐使用 Fluent Bit 以 sidecar 方式收集日志：
```yaml
# sidecar 配置示例
- name: fluent-bit
  image: fluent/fluent-bit:1.9
  volumeMounts:
    - name: logs
      mountPath: /var/log/rabbitmq
  env:
    - name: FLUENTD_ELASTICSEARCH_HOST
      value: "elasticsearch.logging"
```
```

---

## 3.2 日志分析

### 3.2.1 常用日志分析

```
常用日志分析命令：

1. 查看连接日志
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  tail -f /var/log/rabbitmq/rabbitmq.log | grep "connection"

2. 查看通道日志
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  tail -f /var/log/rabbitmq/rabbitmq.log | grep "channel"

3. 查看队列日志
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  tail -f /var/log/rabbitmq/rabbitmq.log | grep "queue"

4. 查看错误日志
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  grep "error" /var/log/rabbitmq/rabbitmq.log

5. 查看集群相关日志
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  grep "cluster" /var/log/rabbitmq/rabbitmq.log

6. 查看分区相关日志
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  grep "partition" /var/log/rabbitmq/rabbitmq.log
```

### 3.2.2 常见日志信息

```
常见日志信息解读：

┌─────────────────────────────────────────────────────────────────┐
│                    连接相关日志                                   │
└─────────────────────────────────────────────────────────────────┘

# 新连接
=INFO REPORT==== 2024-01-01 12:00:00 ====
accepting AMQP connection <0.123.0> (10.1.0.1:54321 -> 10.1.0.2:5672)

# 连接关闭
=INFO REPORT==== 2024-01-01 12:01:00 ====
closing AMQP connection <0.123.0> (10.1.0.1:54321 -> 10.1.0.2:5672)

┌─────────────────────────────────────────────────────────────────┐
│                    队列相关日志                                   │
└─────────────────────────────────────────────────────────────────┘

# 队列创建
=INFO REPORT==== 2024-01-01 12:00:00 ====
started queue 'test_queue' in vhost '/'

# 队列删除
=INFO REPORT==== 2024-01-01 12:01:00 ====
stopped queue 'test_queue' in vhost '/'

┌─────────────────────────────────────────────────────────────────┐
│                    集群相关日志                                   │
└─────────────────────────────────────────────────────────────────┘

# 节点加入集群
=INFO REPORT==== 2024-01-01 12:00:00 ====
rabbit on node 'rabbit@rabbitmq-server-1' up

# 分区检测
=WARNING REPORT==== 2024-01-01 12:00:00 ====
rabbit on node 'rabbit@rabbitmq-server-0' detected network partition

┌─────────────────────────────────────────────────────────────────┐
│                    错误日志                                       │
└─────────────────────────────────────────────────────────────────┘

# 连接被拒绝
=ERROR REPORT==== 2024-01-01 12:00:00 ====
closing AMQP connection <0.123.0>: authentication failure

# 资源不足
=ERROR REPORT==== 2024-01-01 12:00:00 ====
Mnesia( rabbit@rabbitmq-server-0): ** ERROR ** mnesia_monitor got unexpected nodedown
```

---

# 第四部分：健康检查

## 4.1 健康检查配置

### 4.1.1 健康检查类型

```
RabbitMQ 健康检查类型：

┌─────────────────────────────────────────────────────────────────┐
│                    健康检查端点                                   │
└─────────────────────────────────────────────────────────────────┘

1. /api/health/checks/up
   - 检查 RabbitMQ 是否运行
   - 最基础的检查

2. /api/health/checks/alarms
   - 检查是否有告警（内存/磁盘）
   - 生产环境推荐

3. /api/health/checks/local_alarms
   - 检查本地节点告警

4. /api/health/checks/port_connectivity
   - 检查端口连通性
   - 用于 Kubernetes 探针

5. /api/health/checks/s穿孔
   - 检查虚拟主机

命令行检查：

# 健康检查
rabbitmq-diagnostics check_running

# 端口连通性
rabbitmq-diagnostics check_port_connectivity

# 详细检查
rabbitmq-diagnostics check_all
```

### 4.1.2 Kubernetes探针配置

```
Kubernetes 健康检查配置：

┌─────────────────────────────────────────────────────────────────┐
│              探针配置示例                                         │
└─────────────────────────────────────────────────────────────────┘

readinessProbe:
  exec:
    command: ["rabbitmq-diagnostics", "check_port_connectivity"]
  initialDelaySeconds: 30
  periodSeconds: 10
  timeoutSeconds: 5
  failureThreshold: 3

livenessProbe:
  exec:
    command: ["rabbitmq-diagnostics", "check_running"]
  initialDelaySeconds: 60
  periodSeconds: 30
  timeoutSeconds: 10
  failureThreshold: 3

startupProbe:
  exec:
    command: ["rabbitmq-diagnostics", "check_running"]
  initialDelaySeconds: 30
  periodSeconds: 10
  failureThreshold: 30
```

---

## 4.2 集群状态检查

### 4.2.1 集群状态命令

```
集群状态检查命令：

1. 查看集群状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status

输出示例：
Cluster name: rabbit@rabbitmq-server-0

Disk Nodes
rabbit@rabbitmq-server-0
rabbit@rabbitmq-server-1
rabbit@rabbitmq-server-2

Running Nodes
rabbit@rabbitmq-server-0
rabbit@rabbitmq-server-1
rabbit@rabbitmq-server-2

Versions
rabbit@rabbitmq-server-0: RabbitMQ 3.12.14
rabbit@rabbitmq-server-1: RabbitMQ 3.12.14
rabbit@rabbitmq-server-2: RabbitMQ 3.12.14

2. 检查节点类型
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl eval 'rabbit_nodes:parts().'

3. 检查集群完整性
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl await_startup

4. 检查分区状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl status | grep partition
```

### 4.2.2 验证命令清单

```
RabbitMQ 验证命令清单：

# 1. 节点状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl status

# 2. 集群状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status

# 3. 用户列表
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl list_users

# 4. 队列列表
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl list_queues

# 5. 交换机列表
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl list_exchanges

# 6. 绑定列表
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl list_bindings

# 7. 连接列表
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl list_connections

# 8. 通道列表
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl list_channels

# 9. 消费者列表
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl list_consumers

# 10. 资源使用
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl status | grep -E "memory|disk"

# 11. 健康检查
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  curl -s localhost:15672/api/health/checks/alarms -u admin:admin123

# 12. 策略列表
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl list_policies
```

---

# 第五部分：性能调优

## 5.1 内存调优

### 5.1.1 内存配置

```
内存配置参数：

rabbitmq.conf：

# 内存高水位 (相对值)
# 默认: 0.4 (40%)
vm_memory_high_watermark.relative = 0.6

# 内存高水位 (绝对值)
# 优先级高于 relative
# vm_memory_high_watermark.absolute = 4GB

# 内存超过高水位时的行为
# 默认: panic - 拒绝新连接
vm_memory_high_watermark.behavior = pause

# 内存计算方式
# solid: 保守计算 (推荐)
# used: 使用 RSS 内存
vm_memory_high_watermark.used_as_of_now = true

调优建议：

┌─────────────────────────────────────────────────────────────────┐
│              内存配置建议                                         │
└─────────────────────────────────────────────────────────────────┘

开发环境:
vm_memory_high_watermark.relative = 0.4

生产环境:
vm_memory_high_watermark.relative = 0.6

Kubernetes 资源限制配合：
# StatefulSet 中的 memory limit
resources:
  limits:
    memory: 4Gi

# rabbitmq.conf 中的 vm_memory_high_watermark
# 应该低于 Kubernetes memory limit
vm_memory_high_watermark.relative = 0.5
# 4Gi * 0.5 = 2Gi (RabbitMQ 认为可用 2Gi)

注意：Kubernetes limit 4Gi，RabbitMQ 0.5 = 2Gi 可用
      剩余 2Gi 留给系统和其他开销
```

### 5.1.2 内存监控

```
内存监控：

1. 查看当前内存使用
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl status | grep -A5 "memory"

2. 查看详细内存信息
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl eval 'rabbit_memory_monitor:get_memory_usage().'

3. Prometheus 指标
rabbitmq_resident_memory_bytes{node="rabbit@rabbitmq-server-0"}

4. 内存告警检查
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  curl -s localhost:15672/api/alarms -u admin:admin123

5. 查看内存使用排名
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl eval 'supervisor:which_children(rabbit_sup_sup).'
```

---

## 5.2 连接调优

### 5.2.1 连接配置

```
连接配置参数：

rabbitmq.conf：

# 最大连接数
max_connections = 2000

# 每连接最大通道数
max_channels_per_connection = 16

# TCP 缓冲大小
# tcp_listen_options.buffer = 16KB

# TCP keepalive
tcp_listen_options.keepalive = true

# Nagle 算法 (低延迟)
tcp_listen_options.nodelay = true

调优建议：

┌─────────────────────────────────────────────────────────────────┐
│              连接配置建议                                         │
└─────────────────────────────────────────────────────────────────┘

高并发场景:
max_connections = 5000
max_channels_per_connection = 32

低延迟场景:
tcp_listen_options.nodelay = true
tcp_listen_options.backlog = 128

注意：
- 文件描述符限制会影响连接数
- 需要同时调整 ulimit 和 Kubernetes resources
```

### 5.2.2 文件描述符限制

```
文件描述符限制：

Linux 系统限制：
# 检查当前限制
ulimit -n

# 查看系统最大限制
cat /proc/sys/fs/file-max

Kubernetes 配置：

# Pod 级别限制
resources:
  limits:
    nofile: 65536

# 或者 SecurityContext
securityContext:
  fsGroup: 999

rabbitmq.conf：

# 设置 RabbitMQ 内部限制
# 注意：需要大于 Kubernetes nofile limit
vm_args:
  -env ERL_MAX_PORTS 65536

建议：
┌─────────────────────────────────────────────────────────────────┐
│  Kubernetes nofile limit     →  65536                         │
│  RabbitMQ vm_memory_high_watermark →  50000                     │
│  预留: 15000 用于日志、协议等                                   │
└─────────────────────────────────────────────────────────────────┘
```

---

## 5.3 队列性能

### 5.3.1 队列配置

```
队列性能配置：

rabbitmq.conf：

# 队列索引缓存大小
queue_index_embed_msgs_below = 4096

# 消息预取数量 (消费者)
# 可在客户端或策略中配置
# basic.qos/prefetch_count = 100

# 队列超时设置
queue_master_locator = min-masters

Mirrored Queue vs Quorum Queue：

┌─────────────────────────────────────────────────────────────────┐
│              队列类型选择                                         │
└─────────────────────────────────────────────────────────────────┘

Mirrored Queue (传统):
- 适合：需要传统镜像队列的场景
- 性能：略高
- 一致性：最终一致

Quorum Queue (推荐):
- 适合：需要强一致性的关键业务
- 性能：略低
- 一致性：强一致 (Raft)

Quorum Queue 配置：
# 在队列声明时指定
x-queue-type: quorum

# 全局默认策略
rabbitmqctl set_policy ha-quorum "^ quorum\." \
  '{"ha-mode":"quorum","ha-sync-mode":"automatic"}'
```

### 5.3.2 性能监控

```
队列性能监控：

关键指标：

1. 消息速率
rabbitmq_queue_messages{queue="test",vhost="/"}

2. 消息消费速率
rabbitmq_queue_messages_ready{queue="test",vhost="/"}

3. 确认延迟
rabbitmq_channel_messages_unacked{channel="test"}

4. 队列深度
rabbitmq_queue_messages_published{queue="test"}

诊断慢队列：

kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl eval '[ Supervisor:which_children(Srv) || {rabbitmq_queue_sup_sup, Srv} <- supervisor:which_children(rabbit_sup_sup) ], Srv ! {status, self()}, receive {status, S, M} -> io:format(\"~p~n\", [M]) end.'

检查消费者：

kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_consumers queue_name
```

---

# 第六部分：常见问题诊断

## 6.1 性能问题

### 6.1.1 消息堆积

```
问题：队列消息持续堆积

诊断步骤：

1. 检查消费者数量
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_consumers queue_name | grep -c my_queue

2. 检查消费者详情
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_consumers queue_name

3. 检查消息速率
rabbitmq_queue_messages_published_total - rabbitmq_queue_messages_consumed_total

4. 检查消费者 prefetch
rabbitmq_channel_prefetch_count

解决方案：

┌─────────────────────────────────────────────────────────────────┐
│  可能原因和解决方案：                                             │
│                                                                 │
│  1. 消费者数量为0                                               │
│     → 启动消费者                                                │
│                                                                 │
│  2. 消费者处理慢                                                │
│     → 增加消费者数量                                             │
│     → 优化处理逻辑                                              │
│     → 增加 prefetch                                             │
│                                                                 │
│  3. 消费者抛出异常                                              │
│     → 检查消费者日志                                            │
│     → 实现重试机制                                              │
│                                                                 │
│  4. 网络问题                                                     │
│     → 检查网络延迟                                              │
│     → 检查连接质量                                              │
└─────────────────────────────────────────────────────────────────┘
```

### 6.1.2 连接数过多

```
问题：连接数过多导致性能下降

诊断步骤：

1. 检查连接数
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_connections | wc -l

2. 查看连接来源
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_connections node host

3. 检查连接状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_connections state

解决方案：

┌─────────────────────────────────────────────────────────────────┐
│  解决方案：                                                       │
│                                                                 │
│  1. 实现连接池复用                                               │
│  2. 使用长连接代替短连接                                          │
│  3. 限制单客户端连接数                                           │
│  4. 检查是否有连接泄漏                                           │
│  5. 增加 max_connections                                         │
│                                                                 │
│  连接泄漏排查：                                                   │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \         │
│    rabbitmqctl list_connections | grep -v running                │
└─────────────────────────────────────────────────────────────────┘
```

## 6.2 可用性问题

### 6.2.1 节点故障

```
节点故障处理：

1. 检测故障
kubectl get pods -n rabbitmq-system -o wide

2. 查看故障原因
kubectl describe pod -n rabbitmq-system rabbitmq-server-0
kubectl logs -n rabbitmq-system rabbitmq-server-0 --previous

3. 常见故障原因：
   - OOM (内存不足)
   - 磁盘空间不足
   - 网络分区
   - 配置文件错误

故障恢复：

# 如果是临时故障，Pod 会自动重启
kubectl delete pod -n rabbitmq-system rabbitmq-server-0

# 如果 Pod 无法恢复，检查 PVC
kubectl describe pvc data-rabbitmq-server-0 -n rabbitmq-system

# 如果需要重新加入集群
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl stop_app
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl reset
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl join_cluster rabbit@rabbitmq-server-0
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl start_app
```

### 6.2.2 网络分区

```
网络分区处理：

1. 检测分区
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl cluster_status | grep partition

2. 分区处理策略 (rabbitmq.conf)
cluster_partition_handling = pause_minority

3. 手动恢复
# 确认网络恢复后
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl await_startup

4. 检查数据一致性
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl eval 'mnesia:info().'

警告：
┌─────────────────────────────────────────────────────────────────┐
│  网络分区期间可能会丢失消息！                                     │
│  建议使用 Quorum Queue 减少数据丢失风险                          │
└─────────────────────────────────────────────────────────────────┘
```

---

## 本章总结

```
核心要点：

1. Management 插件
   ├── Web UI: http://localhost:15672
   ├── REST API: /api/* 端点
   └── 启用: rabbitmq_management

2. Prometheus 监控
   ├── 指标端口: 15692
   ├── 关键指标: messages_total, connections, memory
   └── 告警规则: 队列堆积、磁盘空间、内存

3. 日志管理
   ├── 日志级别: log.console.level
   ├── 日志格式: JSON 便于收集
   └── 收集方案: Fluent Bit sidecar

4. 健康检查
   ├── 探针: readiness/liveness/startupProbe
   ├── 检查命令: rabbitmq-diagnostics
   └── API: /api/health/checks/alarms

5. 性能调优
   ├── 内存: vm_memory_high_watermark
   ├── 连接: max_connections
   └── 队列: Quorum Queue

6. 常见问题
   ├── 消息堆积: 检查消费者
   ├── 连接过多: 连接池复用
   ├── 节点故障: 自动恢复或手动干预
   └── 网络分区: 按策略处理
```
