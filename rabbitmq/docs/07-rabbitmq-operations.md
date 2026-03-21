# RabbitMQ集群管理、维护、规划与升级

## 本章导学

**学完本章后，你将能够：**

- 掌握RabbitMQ集群的日常管理操作
- 学会规划和评估集群容量
- 掌握集群升级的正确流程
- 理解集群维护的最佳实践
- 学会处理集群变更和故障恢复

---

# 第一部分：集群管理

## 1.1 日常管理操作

### 1.1.1 节点管理

```
节点管理命令：

1. 查看集群状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status

2. 查看节点详细信息
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl status

3. 停止节点应用（保留Erlang VM）
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl stop_app

4. 启动节点应用
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl start_app

5. 重启节点
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl restart

6. 完全关闭节点（慎用）
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl shutdown

节点生命周期：
┌─────────────────────────────────────────────────────────────────┐
│  start_app → running → stop_app → stopped → start_app          │
│                                                                 │
│  stop_app:  仅停止 RabbitMQ 应用，Erlang VM 继续运行              │
│  shutdown: 完全关闭 Erlang VM                                   │
└─────────────────────────────────────────────────────────────────┘
```

### 1.1.2 用户管理

```
用户管理操作：

1. 创建用户
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl add_user app_user secure_password

2. 设置用户标签
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl set_user_tags app_user administrator

# 可用标签: administrator, monitoring, policymaker, management

3. 设置用户权限
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl set_permissions -p /vhost app_user ".*" ".*" ".*"
#                                           配置    写    读

4. 查看用户权限
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_user_permissions app_user

5. 修改密码
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl change_password app_user new_secure_password

6. 清除密码（禁用用户）
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl clear_password app_user

7. 删除用户
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl delete_user app_user

8. 列出所有用户
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_users

生产环境用户创建脚本：
┌─────────────────────────────────────────────────────────────────┐
│  #!/bin/bash                                                    │
│  # 创建应用用户                                                  │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \         │
│    rabbitmqctl add_user ${APP_USER} ${APP_PASSWORD}             │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \         │
│    rabbitmqctl set_user_tags ${APP_USER} management             │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \         │
│    rabbitmqctl set_permissions -p / ${APP_USER} ".*" ".*" ".*"   │
└─────────────────────────────────────────────────────────────────┘
```

### 1.1.3 虚拟主机管理

```
虚拟主机管理操作：

1. 创建虚拟主机
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl create_vhost /prod

2. 列出虚拟主机
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_vhosts

3. 删除虚拟主机
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl delete_vhost /prod

4. 设置虚拟主机参数
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl set_vhost_limits /prod '{"max-connections": 1000}'

5. 查看虚拟主机信息
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl status

虚拟主机配额配置：
┌─────────────────────────────────────────────────────────────────┐
│  # 限制连接数                                                    │
│  {"max-connections": 1000}                                     │
│                                                                 │
│  # 限制连接数和队列数                                            │
│  {"max-connections": 1000, "max-queues": 500}                  │
│                                                                 │
│  # 无限制                                                       │
│  "{}"                                                          │
└─────────────────────────────────────────────────────────────────┘
```

### 1.1.4 资源限制管理

```
资源限制配置：

1. 设置全局连接限制
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl set_vm_memory_high_watermark 0.6

2. 设置磁盘空间限制
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl set_disk_free_limit 5GB

3. 查看当前限制
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl status | grep -E "vm_memory|disk"

4. 设置最大连接数
# 需要在 rabbitmq.conf 中配置
max_connections = 2000

Kubernetes 资源配额：

apiVersion: v1
kind: ResourceQuota
metadata:
  name: rabbitmq-quota
  namespace: rabbitmq-system
spec:
  hard:
    requests.cpu: "12"
    requests.memory: "24Gi"
    limits.cpu: "24"
    limits.memory: "48Gi"
    pods: "10"
```

---

## 1.2 队列和交换机管理

### 1.2.1 队列管理

```
队列管理操作：

1. 列出所有队列
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_queues name durable messages

2. 列出特定虚拟主机的队列
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_queues -p /prod name messages consumers

3. 查看队列详情
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_queues name durable auto_delete

4. 删除空队列
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl delete_queue queue_name

5. 清空队列消息
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqadmin purge queue name=queue_name

6. 同步队列（仅mirrored queue）
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl sync_queue queue_name

7. 取消队列同步
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl cancel_sync_queue queue_name

批量清理脚本：
┌─────────────────────────────────────────────────────────────────┐
│  #!/bin/bash                                                    │
│  # 清理所有测试队列                                              │
│  for queue in $(kubectl exec -n rabbitmq-system \               │
│    rabbitmq-server-0 -- rabbitmqctl list_queues name \          │
│    | grep test_); do                                          │
│    echo "Deleting queue: $queue"                               │
│    kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \       │
│      rabbitmqctl delete_queue $queue                            │
│  done                                                          │
└─────────────────────────────────────────────────────────────────┘
```

### 1.2.2 交换机管理

```
交换机管理操作：

1. 列出所有交换机
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_exchanges name type durable

2. 创建交换机
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl declare_exchange exchange_name direct durable

3. 删除交换机
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl delete_exchange exchange_name

4. 列出绑定关系
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_bindings source_name destination_name routing_key

常用交换机类型：
┌─────────────────────────────────────────────────────────────────┐
│  direct    │ 精确路由键匹配                                     │
│  fanout    │ 广播到所有绑定队列                                 │
│  topic     │ 通配符路由键匹配                                  │
│  headers   │ 基于Headers属性匹配                               │
└─────────────────────────────────────────────────────────────────┘
```

### 1.2.3 策略管理

```
策略管理操作：

1. 创建镜像队列策略
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl set_policy ha-all "^ha\." '{"ha-mode":"all"}' \
  --priority 1 --apply-to queues

2. 创建Quorum队列策略
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl set_policy ha-quorum "^quorum\." \
  '{"ha-mode":"quorum","ha-sync-mode":"automatic"}' \
  --priority 1 --apply-to queues

3. 创建消息TTL策略
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl set_policy message-ttl "^test\." \
  '{"message-ttl":60000}' --apply-to queues

4. 列出所有策略
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_policies

5. 删除策略
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl clear_policy policy_name

策略匹配优先级：
┌─────────────────────────────────────────────────────────────────┐
│  1. 优先级高的策略优先生效                                       │
│  2. 相同优先级时，按名称字母顺序生效                              │
│  3. 队列名称匹配多个策略时，所有策略都会生效                      │
└─────────────────────────────────────────────────────────────────┘
```

---

## 1.3 连接和通道管理

### 1.3.1 连接管理

```
连接管理操作：

1. 列出所有连接
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_connections

2. 列出详细连接信息
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_connections node address port state

3. 关闭特定连接
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl close_connection <connection_pid> "原因描述"

4. 列出连接的用户
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_connections user

5. 统计连接数
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_connections | wc -l

连接信息字段：
┌─────────────────────────────────────────────────────────────────┐
│  字段        │                    说明                          │
├──────────────┼──────────────────────────────────────────────────┤
│  node       │ 连接所在的节点                                     │
│  address    │ 客户端地址                                        │
│  port       │ 客户端端口                                        │
│  state      │ 连接状态: running, blocking, closed               │
│  user       │ 连接使用的用户名                                   │
│  channels   │ 该连接的通道数                                    │
│  frame_max  │ 最大帧大小                                        │
│  heartbeat  │ 心跳间隔                                          │
└──────────────┴──────────────────────────────────────────────────┘
```

### 1.3.2 通道管理

```
通道管理操作：

1. 列出所有通道
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_channels

2. 列出详细通道信息
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_channels pid number user

3. 列出通道的消费者
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_channels pid number consumers

4. 统计通道数
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_channels | wc -l

通道信息字段：
┌─────────────────────────────────────────────────────────────────┐
│  字段          │                    说明                          │
├────────────────┼──────────────────────────────────────────────────┤
│  pid           │ 通道进程ID                                      │
│  number        │ 通道编号                                        │
│  user          │ 通道所属用户                                    │
│  consumer_count│ 消费者数量                                      │
│  messages_unacked│ 未确认消息数                                 │
│  confirm       │ 是否启用发布确认                               │
│  transaction   │ 是否在事务模式                                 │
└────────────────┴──────────────────────────────────────────────────┘
```

---

# 第二部分：维护

## 2.1 日常维护任务

### 2.1.1 定期维护检查清单

```
日常维护检查清单：

┌─────────────────────────────────────────────────────────────────┐
│                    每日检查                                       │
└─────────────────────────────────────────────────────────────────┘

1. 集群健康状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl cluster_status

2. 节点运行状态
kubectl get pods -n rabbitmq-system -o wide

3. 资源使用情况
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl status | grep -E "memory|disk|file descriptors"

4. 队列状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_queues name messages messages_ready

5. 告警检查
curl -s -u admin:admin123 http://localhost:15672/api/alarms

┌─────────────────────────────────────────────────────────────────┐
│                    每周检查                                       │
└─────────────────────────────────────────────────────────────────┘

1. 连接趋势分析
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_connections | wc -l

2. 消息速率分析
# 通过 Prometheus 指标分析

3. 磁盘空间增长趋势
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  df -h /var/lib/rabbitmq

4. 日志审查
kubectl logs -n rabbitmq-system rabbitmq-server-0 --since=168h

┌─────────────────────────────────────────────────────────────────┐
│                    每月检查                                       │
└─────────────────────────────────────────────────────────────────┘

1. 用户权限审查
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_users

2. 策略审查
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_policies

3. 备份恢复测试
# 执行备份恢复演练

4. 性能基线更新
# 更新性能基准数据
```

### 2.1.2 日志维护

```
日志维护操作：

1. 查看日志位置
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl status | grep -A2 "Logging"

2. 清理旧日志
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  find /var/log/rabbitmq -name "*.log" -mtime +30 -delete

3. 压缩日志
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  sh -c "find /var/log/rabbitmq -name '*.log' -mtime +7 -exec gzip {} \;"

4. 日志轮转配置
rabbitmq.conf:
log.file = true
log.file.rotation = true
log.file.rotation.max_size = 10485760  # 10MB
log.file.rotation.max_age = 30

Kubernetes 日志收集：
┌─────────────────────────────────────────────────────────────────┐
│  # 使用 Fluent Bit 收集日志到 Elasticsearch                      │
│                                                                 │
│  apiVersion: v1                                                 │
│  kind: ConfigMap                                                │
│  metadata:                                                       │
│    name: fluent-bit-config                                       │
│  data:                                                           │
│    fluent-bit.conf: |                                            │
│      [INPUT]                                                     │
│          Name tail                                               │
│          Path /var/log/rabbitmq/*.log                           │
│          Parser json                                             │
│                                                                 │
│      [OUTPUT]                                                    │
│          Name es                                                  │
│          Match rabbitmq.*                                        │
│          Host elasticsearch.logging                               │
│          Port 9200                                               │
└─────────────────────────────────────────────────────────────────┘
```

### 2.1.3 存储维护

```
存储维护操作：

1. 检查存储使用
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  df -h /var/lib/rabbitmq

2. 检查 PVC 使用率
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  df -h /var/lib/rabbitmq/mnesia

3. 查看存储分布
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  du -sh /var/lib/rabbitmq/*

4. 清理过期消息
# 通过策略设置消息TTL自动过期

5. 清理孤立队列
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_queues name durable | grep false | awk '{print $1}'

存储使用分析脚本：
┌─────────────────────────────────────────────────────────────────┐
│  #!/bin/bash                                                    │
│  # 分析存储使用情况                                               │
│                                                                 │
│  for pod in $(kubectl get pods -n rabbitmq-system \             │
│    -l app=rabbitmq -o jsonpath='{.items[*].metadata.name}');  │
│  do                                                             │
│    echo "=== $pod ==="                                          │
│    kubectl exec -n rabbitmq-system $pod -- \                    │
│      df -h /var/lib/rabbitmq                                    │
│    kubectl exec -n rabbitmq-system $pod -- \                    │
│      du -sh /var/lib/rabbitmq/*                                 │
│  done                                                           │
└─────────────────────────────────────────────────────────────────┘
```

---

## 2.2 故障恢复

### 2.2.1 单节点故障恢复

```
单节点故障处理流程：

┌─────────────────────────────────────────────────────────────────┐
│                    故障检测                                       │
└─────────────────────────────────────────────────────────────────┘

1. 检测节点故障
kubectl get pods -n rabbitmq-system
# 输出: rabbitmq-server-0   0/1     Running   0          10m

2. 查看事件
kubectl describe pod -n rabbitmq-system rabbitmq-server-0
# 查看 Last State 和 Reason

┌─────────────────────────────────────────────────────────────────┐
│                    故障诊断                                       │
└─────────────────────────────────────────────────────────────────┘

1. 查看详细日志
kubectl logs -n rabbitmq-system rabbitmq-server-0 --previous

2. 查看资源使用
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl status

3. 常见故障原因
# - OOMKilled: 内存不足
# - CrashLoopBackOff: 配置错误或启动失败
# - Error: 存储或网络问题

┌─────────────────────────────────────────────────────────────────┐
│                    恢复操作                                       │
└─────────────────────────────────────────────────────────────────┘

1. 删除故障Pod（触发重建）
kubectl delete pod -n rabbitmq-system rabbitmq-server-0

2. 如果PVC有问题，删除PVC（会丢失数据）
kubectl delete pvc data-rabbitmq-server-0 -n rabbitmq-system

3. 检查集群状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl cluster_status

4. 验证服务
curl -s -u admin:admin123 http://localhost:15672/api/health/checks/alarms
```

### 2.2.2 集群级故障恢复

```
集群级故障处理流程：

场景1：多数节点同时故障

┌─────────────────────────────────────────────────────────────────┐
│  3节点集群中2个节点故障                                          │
│  剩余1个节点成为少数派                                           │
│  根据分区策略处理                                               │
└─────────────────────────────────────────────────────────────────┘

处理步骤：

1. 检查当前状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl cluster_status

2. 如果节点已暂停（pause_minority策略）
# 恢复网络后节点会自动恢复
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl await_startup

3. 重建失败节点
kubectl delete pod -n rabbitmq-system rabbitmq-server-1
kubectl delete pod -n rabbitmq-system rabbitmq-server-2

场景2：需要重建整个集群

┌─────────────────────────────────────────────────────────────────┐
│  所有数据丢失，需要重新初始化                                    │
└─────────────────────────────────────────────────────────────────┘

重建步骤：

1. 删除所有资源
kubectl delete -f . -n rabbitmq-system

2. 删除所有PVC
kubectl delete pvc -n rabbitmq-system --all

3. 重新部署
kubectl apply -f .

4. 恢复定义（从备份）
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqadmin import /tmp/definitions.json
```

### 2.2.3 数据恢复

```
从备份恢复数据：

1. 获取最新备份
# 备份通常存储在 S3/GCS 或本地存储

2. 停止所有节点的RabbitMQ应用
for i in 0 1 2; do
  kubectl exec -n rabbitmq-system rabbitmq-server-$i -- \
    rabbitmqctl stop_app
done

3. 备份现有数据（以防万一）
for i in 0 1 2; do
  kubectl exec -n rabbitmq-system rabbitmq-server-$i -- \
    mv /var/lib/rabbitmq/mnesia /var/lib/rabbitmq/mnesia.bak
done

4. 恢复数据到主节点
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  tar -xzf /path/to/backup/rabbitmq-data-$(date +%Y%m%d).tar.gz \
  -C /var/lib/rabbitmq/

5. 设置正确权限
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  chown -R 999:999 /var/lib/rabbitmq/mnesia

6. 启动主节点
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl start_app

7. 验证主节点状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl cluster_status

8. 如果需要，手动加入其他节点
for i in 1 2; do
  kubectl exec -n rabbitmq-system rabbitmq-server-$i -- \
    rabbitmqctl reset
  kubectl exec -n rabbitmq-system rabbitmq-server-$i -- \
    rabbitmqctl join_cluster rabbit@rabbitmq-server-0
  kubectl exec -n rabbitmq-system rabbitmq-server-$i -- \
    rabbitmqctl start_app
done
```

---

## 2.3 备份策略

### 2.3.1 备份内容

```
备份内容清单：

┌─────────────────────────────────────────────────────────────────┐
│                    完整备份内容                                   │
└─────────────────────────────────────────────────────────────────┘

1. definitions.json (最重要)
   - 用户和权限
   - 虚拟主机
   - 交换机定义
   - 队列定义
   - 绑定关系
   - 策略定义

2. mnesia/ 目录
   - 元数据
   - 持久化消息（如果队列是durable）

3. .erlang.cookie
   - 集群认证Cookie
   - 恢复时需要

4. 配置文件
   - rabbitmq.conf
   - enabled_plugins

备份优先级：
┌─────────────────────────────────────────────────────────────────┐
│  高: definitions.json (用户/队列/交换机配置)                      │
│  高: mnesia/ (消息数据)                                         │
│  中: .erlang.cookie (集群认证)                                  │
│  低: 配置文件 (可从ConfigMap恢复)                               │
└─────────────────────────────────────────────────────────────────┘
```

### 2.3.2 备份脚本

```
自动化备份脚本：

#!/bin/bash
# RabbitMQ 备份脚本

NAMESPACE=rabbitmq-system
BACKUP_DIR=/path/to/backups
DATE=$(date +%Y%m%d_%H%M%S)
POD=rabbitmq-server-0

# 创建备份目录
mkdir -p ${BACKUP_DIR}/${DATE}

# 1. 导出定义
kubectl exec -n ${NAMESPACE} ${POD} -- \
  curl -s -u admin:admin123 http://localhost:15672/api/definitions \
  > ${BACKUP_DIR}/${DATE}/definitions.json

# 2. 备份Cookie
kubectl exec -n ${NAMESPACE} ${POD} -- \
  cat /var/lib/rabbitmq/.erlang.cookie \
  > ${BACKUP_DIR}/${DATE}/.erlang.cookie

# 3. 备份Mnesia数据（可选，根据数据量决定）
kubectl exec -n ${NAMESPACE} ${POD} -- \
  tar -czf /tmp/mnesia_backup.tar.gz /var/lib/rabbitmq/mnesia
kubectl cp ${NAMESPACE}/${POD}:/tmp/mnesia_backup.tar.gz \
  ${BACKUP_DIR}/${DATE}/mnesia_backup.tar.gz

# 4. 上传到对象存储
# aws s3 cp ${BACKUP_DIR}/${DATE} s3://bucket/rabbitmq-backups/ --recursive
# gcloud cp ${BACKUP_DIR}/${DATE} gs://bucket/rabbitmq-backups/ --recursive

# 5. 清理30天前的备份
find ${BACKUP_DIR} -type d -mtime +30 -exec rm -rf {} \;

echo "Backup completed: ${DATE}"
```

### 2.3.3 定时备份配置

```
Kubernetes CronJob 备份：

apiVersion: batch/v1
kind: CronJob
metadata:
  name: rabbitmq-backup
  namespace: rabbitmq-system
spec:
  schedule: "0 2 * * *"  # 每天凌晨2点
  successfulJobsHistoryLimit: 7
  jobTemplate:
    spec:
      template:
        spec:
          serviceAccountName: rabbitmq-backup
          containers:
          - name: backup
            image: curlimages/curl:latest
            env:
            - name: BACKUP_BUCKET
              value: "gs://my-bucket/rabbitmq-backups"
            command:
            - /bin/sh
            - -c
            - |
              DATE=$(date +%Y%m%d_%H%M%S)
              POD=rabbitmq-server-0

              # 导出定义
              kubectl exec -n rabbitmq-system ${POD} -- \
                curl -s -u admin:admin123 http://localhost:15672/api/definitions \
                > /tmp/definitions.json

              # 上传到对象存储
              gsutil cp /tmp/definitions.json \
                ${BACKUP_BUCKET}/${DATE}/definitions.json
          restartPolicy: OnFailure
```

---

# 第三部分：容量规划

## 3.1 资源评估

### 3.1.1 容量规划因素

```
容量规划考虑因素：

┌─────────────────────────────────────────────────────────────────┐
│                    影响因素                                     │
└─────────────────────────────────────────────────────────────────┘

1. 消息吞吐量
   - 每秒消息数 (publish rate)
   - 每秒消费消息数 (consume rate)
   - 消息大小

2. 连接数
   - 最大并发连接数
   - 每个连接的通道数

3. 队列数量
   - 队列总数
   - 每队列平均消费者数

4. 消息保留
   - 平均消息大小
   - 消息保留时间
   - 消息堆积预期

5. 高可用要求
   - 是否需要镜像队列
   - Quorum Queue 副本数

容量计算公式：

┌─────────────────────────────────────────────────────────────────┐
│  内存需求 = 基础内存 + (队列数 × 每队列开销) + (连接数 × 每连接开销)  │
│                                                                 │
│  磁盘需求 = (消息大小 × 保留消息数) + 元数据 + 日志空间            │
│                                                                 │
│  CPU需求 = (消息速率 × 每消息处理成本)                            │
└─────────────────────────────────────────────────────────────────┘
```

### 3.1.2 资源配置建议

```
资源配置建议：

┌─────────────────────────────────────────────────────────────────┐
│                    小型集群 (3节点)                               │
│                    适用于：开发/测试/小规模生产                   │
└─────────────────────────────────────────────────────────────────┘

每节点配置：
- CPU: 2 cores
- Memory: 4 GB
- Storage: 50 GB SSD

集群总容量：
- 最大连接数: ~3000
- 消息吞吐量: ~5000 msg/s
- 队列数: ~500

┌─────────────────────────────────────────────────────────────────┐
│                    中型集群 (3节点)                               │
│                    适用于：中等规模生产                           │
└─────────────────────────────────────────────────────────────────┘

每节点配置：
- CPU: 4 cores
- Memory: 16 GB
- Storage: 200 GB SSD

集群总容量：
- 最大连接数: ~10000
- 消息吞吐量: ~20000 msg/s
- 队列数: ~2000

┌─────────────────────────────────────────────────────────────────┐
│                    大型集群 (5节点)                               │
│                    适用于：大规模生产                             │
└─────────────────────────────────────────────────────────────────┘

每节点配置：
- CPU: 8 cores
- Memory: 32 GB
- Storage: 500 GB SSD

集群总容量：
- 最大连接数: ~50000
- 消息吞吐量: ~100000 msg/s
- 队列数: ~10000
```

### 3.1.3 扩缩容规划

```
扩缩容规划：

扩容触发条件：
┌─────────────────────────────────────────────────────────────────┐
│  指标              │  扩容阈值           │  说明               │
├────────────────────┼────────────────────┼─────────────────────┤
│  内存使用率        │  > 80% 持续 10分钟  │  考虑增加节点       │
│  CPU 使用率        │  > 70% 持续 30分钟  │  考虑升级规格       │
│  磁盘使用率        │  > 70%              │  清理或扩容存储     │
│  连接数            │  > 80% 最大值        │  增加节点或限制     │
│  消息堆积          │  > 10000 持续 5分钟  │  增加消费者或扩容   │
└─────────────────────────────────────────────────────────────────┘

扩容步骤：

1. 评估当前容量
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl status

2. 增加StatefulSet副本数
kubectl scale statefulset rabbitmq-server -n rabbitmq-system --replicas=4

3. 等待新节点加入
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl cluster_status

4. 验证镜像队列配置
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl list_policies

5. 更新相关配置
- 调整负载均衡器
- 更新监控告警阈值
```

---

## 3.2 性能基准

### 3.2.1 性能测试方法

```
性能测试工具：

1. rabbitmq-bench
rabbitmq-bench -h localhost -p 5672 -u user -s password \
  -x 10 -y 100 -z 1000

2. PerfTest (推荐)
java -jarPerfTest.jar \
  -h localhost \
  -p 5672 \
  -u "test" -s "test" \
  -s 1000  # 1000条消息/秒

3. 官方基准测试指南
https://rabbitmq.com/perf-test.html

测试场景：

┌─────────────────────────────────────────────────────────────────┐
│                    基准测试场景                                   │
└─────────────────────────────────────────────────────────────────┘

1. 纯发布测试
   - 测试消息发布速率
   - 测试网络带宽

2. 纯消费测试
   - 测试消息消费速率
   - 测试ACK处理能力

3. 发布+消费测试
   - 测试端到端延迟
   - 测试真实场景性能

4. 镜像队列测试
   - 测试高可用性能影响
   - 测试故障转移时间

5. 连接压力测试
   - 测试最大连接数
   - 测试连接创建速率
```

### 3.2.2 性能基线

```
RabbitMQ 4.2 性能基线（单节点）：

┌─────────────────────────────────────────────────────────────────┐
│                    消息处理基线                                   │
└─────────────────────────────────────────────────────────────────┘

场景1：简单消息 (128 bytes)
├── 发布速率: ~50,000 msg/s
├── 消费速率: ~50,000 msg/s
└── 延迟: < 1ms P99

场景2：持久化消息 (1KB)
├── 发布速率: ~10,000 msg/s
├── 消费速率: ~15,000 msg/s
└── 延迟: < 5ms P99

场景3：事务模式 (不推荐)
├── 发布速率: ~2,000 msg/s
└── 延迟: > 10ms

┌─────────────────────────────────────────────────────────────────┐
│                    集群性能影响                                   │
└─────────────────────────────────────────────────────────────────┘

镜像队列开销：
- 同步开销: -15% 到 -30% 吞吐量
- Quorum Queue: -10% 到 -20% 吞吐量

网络延迟影响：
- 同机房: 性能损失 < 5%
- 跨机房: 性能损失 20-50%

Kubernetes 开销：
- 网络: -5% 到 -10%
- 存储: -10% 到 -30% (取决于存储类型)
```

---

# 第四部分：升级

## 4.1 升级策略

### 4.1.1 升级前准备

```
升级前检查清单：

┌─────────────────────────────────────────────────────────────────┐
│                    升级前准备                                    │
└─────────────────────────────────────────────────────────────────┘

1. 阅读发布说明
   - 访问 https://www.rabbitmq.com/changelog.html
   - 确认新版本已知问题
   - 检查是否有破坏性变更

2. 测试环境验证
   - 在测试环境完整测试升级
   - 验证应用兼容性
   - 测试故障恢复

3. 备份
   - 导出 definitions.json
   - 备份 Mnesia 数据（可选）
   - 记录当前配置

4. 通知相关方
   - 告知升级时间窗口
   - 准备回滚计划
   - 安排值班人员

5. 检查资源
   - 确保有足够资源完成升级
   - 检查存储空间
   - 验证网络连通性
```

### 4.1.2 滚动升级流程

```
滚动升级步骤：

┌─────────────────────────────────────────────────────────────────┐
│                    滚动升级流程                                   │
└─────────────────────────────────────────────────────────────────┘

Phase 1: 升级准备 (0/3 节点)
┌─────────────────────────────────────────────────────────────────┐
│  1. 记录当前集群状态                                             │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \        │
│    rabbitmqctl cluster_status > /tmp/pre-upgrade-status.txt    │
│                                                                 │
│  2. 导出定义                                                     │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \        │
│    curl -s -u admin:admin123 http://localhost:15672/api/definitions \  │
│    > /tmp/pre-upgrade-definitions.json                          │
│                                                                 │
│  3. 验证健康状态                                                 │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \        │
│    rabbitmqctl await_startup                                    │
└─────────────────────────────────────────────────────────────────┘

Phase 2: 逐节点升级 (1/3 → 2/3 → 3/3)
┌─────────────────────────────────────────────────────────────────┐
│  对每个节点执行：                                                 │
│                                                                 │
│  1. 禁用Pod自动重建 (通过annotation)                            │
│  kubectl annotate pod rabbitmq-server-0 \                       │
│    rabbitmq.com/down=http://rabbitmq.com                        │
│                                                                 │
│  2. 停止节点应用                                                 │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \        │
│    rabbitmqctl stop_app                                         │
│                                                                 │
│  3. 更新镜像版本                                                 │
│  kubectl set image statefulset/rabbitmq-server \               │
│    rabbitmq=rabbitmq:4.2.0-management -n rabbitmq-system       │
│                                                                 │
│  4. 等待新Pod运行                                                │
│  kubectl rollout status statefulset/rabbitmq-server \          │
│    -n rabbitmq-system                                           │
│                                                                 │
│  5. 启动应用                                                     │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \        │
│    rabbitmqctl start_app                                        │
│                                                                 │
│  6. 等待健康                                                     │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \        │
│    rabbitmqctl await_startup                                    │
│                                                                 │
│  7. 验证集群状态                                                 │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \        │
│    rabbitmqctl cluster_status                                  │
│                                                                 │
│  8. 等待60秒观察                                                 │
│  sleep 60                                                       │
└─────────────────────────────────────────────────────────────────┘

Phase 3: 验证
┌─────────────────────────────────────────────────────────────────┐
│  1. 检查所有节点版本                                             │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \        │
│    rabbitmqctl status | grep RabbitMQ                          │
│                                                                 │
│  2. 验证队列可用                                                 │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \        │
│    rabbitmqctl list_queues                                      │
│                                                                 │
│  3. 测试消息发布和消费                                           │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \        │
│    rabbitmqadmin publish routing_key=test payload="upgrade test"│
└─────────────────────────────────────────────────────────────────┘
```

### 4.1.3 升级命令参考

```
升级命令参考：

1. 查看当前版本
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl status | grep RabbitMQ

2. 更新镜像版本 (Kubernetes)
kubectl set image statefulset/rabbitmq-server \
  rabbitmq=rabbitmq:4.2.0-management \
  -n rabbitmq-system

3. 验证滚动更新进度
kubectl rollout status statefulset/rabbitmq-server \
  -n rabbitmq-system --timeout=600s

4. 回滚到上一版本
kubectl rollout undo statefulset/rabbitmq-server \
  -n rabbitmq-system

5. 回滚到指定版本
kubectl rollout undo statefulset/rabbitmq-server \
  -n rabbitmq-system --to-revision=3

版本兼容性：
┌─────────────────────────────────────────────────────────────────┐
│  RabbitMQ 版本兼容性规则：                                        │
│                                                                 │
│  - 3.12 → 4.0: 完全兼容                                       │
│  - 4.0 → 4.1: 完全兼容                                       │
│  - 4.1 → 4.2: 完全兼容                                       │
│  - Erlang 版本必须匹配                                          │
│  - 配置文件格式兼容                                              │
│                                                                 │
│  降级风险：                                                      │
│  - 新功能可能依赖新配置                                          │
│  - 运行时创建的对象可能使用新格式                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## 4.2 版本迁移

### 4.2.1 Erlang版本升级

```
Erlang 版本要求：

┌─────────────────────────────────────────────────────────────────┐
│  RabbitMQ 版本与 Erlang 版本对应关系                              │
└─────────────────────────────────────────────────────────────────┘

┌──────────────────┬──────────────────────────────────────────────┐
│  RabbitMQ 版本   │  最低 Erlang 版本  │  最高 Erlang 版本       │
├──────────────────┼──────────────────────────────────────────────┤
│  4.2.x          │  27.2              │  27.x                   │
│  4.1.x          │  26.2              │  27.x                   │
│  4.0.x          │  26.2              │  27.x                   │
│  3.12.x         │  25.3.2           │  27.x                   │
│  3.11.x         │  24.3.4          │  26.x                   │
│  3.10.x         │  23.2            │  25.x                   │
│  3.9.x          │  23.2            │  24.x                   │
│  3.8.x          │  21.3            │  23.x                   │
└──────────────────┴──────────────────────────────────────────────┘

Erlang 升级注意事项：
- RabbitMQ 4.2 需要 Erlang 27.2+
- 升级 Erlang 前先升级 RabbitMQ
- 使用 rabbitmq-upgrade-preparation 插件辅助

Erlang 降级风险：
- 不支持降级 Erlang 版本
- 必须同时降级 RabbitMQ 版本
```

### 4.2.2 配置迁移

```
配置文件迁移检查：

1. 检查已废弃配置
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl eval 'rabbitmq_lagers:which_files().'

2. 验证新版本配置格式
# rabbitmq.conf 格式已统一为 sysctl 风格

旧格式 (已废弃):
vm_args_style.key = value

新格式:
key = value

3. 迁移步骤

# 3.1 导出当前配置
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  cat /etc/rabbitmq/rabbitmq.conf

# 3.2 检查配置兼容性
# 参考 https://rabbitmq.com/docs/upgrade

# 3.3 更新 ConfigMap
kubectl edit configmap rabbitmq-configmap -n rabbitmq-system

# 3.4 滚动更新
kubectl rollout restart statefulset/rabbitmq-server -n rabbitmq-system
```

---

## 4.3 回滚计划

### 4.3.1 回滚触发条件

```
回滚触发条件：

┌─────────────────────────────────────────────────────────────────┐
│                    需要回滚的情况                                │
└─────────────────────────────────────────────────────────────────┘

1. 健康检查失败
   - 节点无法启动
   - 集群无法形成
   - 大量连接断开

2. 功能问题
   - 原有功能不可用
   - API 返回错误
   - 消息丢失

3. 性能问题
   - 吞吐量下降 > 50%
   - 延迟增加 > 10x
   - CPU/内存使用异常

4. 应用兼容问题
   - 客户端连接失败
   - 认证失败
   - 消息格式不兼容
```

### 4.3.2 回滚操作

```
回滚操作步骤：

┌─────────────────────────────────────────────────────────────────┐
│                    回滚流程                                      │
└─────────────────────────────────────────────────────────────────┘

1. 立即停止升级
# 停止滚动更新
kubectl rollout stop statefulset/rabbitmq-server -n rabbitmq-system

2. 评估当前状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl cluster_status

kubectl logs -n rabbitmq-system rabbitmq-server-0 --tail=100

3. 回滚镜像版本
kubectl rollout undo statefulset/rabbitmq-server -n rabbitmq-system

4. 等待 Pod 恢复
kubectl rollout status statefulset/rabbitmq-server -n rabbitmq-system

5. 验证集群健康
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl cluster_status

kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqctl await_startup

6. 验证功能
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqadmin list queues

7. 如果需要，恢复 definitions
# 谨慎使用，可能引入新版本创建的对象
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqadmin import /tmp/pre-upgrade-definitions.json

回滚后检查：
┌─────────────────────────────────────────────────────────────────┐
│  # 确认版本已回滚                                                 │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \        │
│    rabbitmqctl status | grep RabbitMQ                           │
│                                                                 │
│  # 确认集群完整                                                   │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \        │
│    rabbitmqctl cluster_status | grep -E "Running|Nodes"         │
│                                                                 │
│  # 测试消息功能                                                   │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \        │
│    rabbitmqadmin publish routing_key=test payload="rollback test"│
└─────────────────────────────────────────────────────────────────┘
```

---

# 第五部分：最佳实践

## 5.1 运维最佳实践

### 5.1.1 部署最佳实践

```
部署最佳实践：

1. 使用专用命名空间
   apiVersion: v1
   kind: Namespace
   metadata:
     name: rabbitmq-system
     labels:
       app: rabbitmq

2. 资源限制
   resources:
     requests:
       cpu: 500m
       memory: 1Gi
     limits:
       cpu: 2000m
       memory: 4Gi

3. 存储配置
   volumeClaimTemplates:
     - spec:
         storageClassName: standard-rwo  # GCP
         resources:
           requests:
             storage: 50Gi

4. 高可用配置
   - 至少3个节点
   - 配置镜像队列或Quorum Queue
   - 设置合理的PodDisruptionBudget

5. 安全配置
   - 使用RBAC
   - 配置NetworkPolicy
   - 使用Secret存储敏感信息
   - 定期轮换密码
```

### 5.1.2 监控最佳实践

```
监控最佳实践：

1. 关键指标监控
   - 队列消息数
   - 连接数
   - 内存使用
   - 磁盘空间
   - 节点健康

2. 告警配置
   ┌─────────────────────────────────────────────────────────────┐
   │  告警名称              │  条件           │  严重性            │
   ├────────────────────────┼────────────────┼────────────────────┤
   │  QueueBacklog         │  messages > 10K │  warning            │
   │  QueueCriticalBacklog │  messages > 50K │  critical          │
   │  HighMemory           │  memory > 80%   │  warning            │
   │  LowDiskSpace         │  disk < 5GB    │  critical          │
   │  NodeDown             │  节点不可用     │  critical          │
   │  HighConnectionCount  │  conns > 1000  │  warning            │
   └─────────────────────────────────────────────────────────────┘

3. 日志收集
   - 收集所有节点的日志
   - 使用结构化日志格式 (JSON)
   - 集中存储便于查询
   - 设置合理的日志级别

4. 定期审查
   - 每周审查告警
   - 每月审查监控覆盖率
   - 季度性能基线更新
```

### 5.1.3 安全最佳实践

```
安全最佳实践：

1. 认证和授权
   - 禁用 guest 用户远程登录 (loopback_users.guest = false)
   - 使用强密码策略
   - 定期轮换密码
   - 遵循最小权限原则

2. 网络安全
   - 使用NetworkPolicy隔离
   - 生产环境禁用非TLS连接
   - 限制EPMD端口访问
   - 使用Ingress TLS终止

3. 密钥管理
   - 使用Kubernetes Secret
   - 生产环境使用外部密钥管理 (GCP Secret Manager)
   - 定期轮换Erlang Cookie

4. 审计
   - 启用RabbitMQ审计日志
   - 记录所有管理操作
   - 定期审查日志

5. 合规
   - 数据加密存储
   - 网络传输加密 (TLS)
   - 敏感信息脱敏
```

---

## 5.2 故障处理流程

### 5.2.1 故障响应流程

```
故障响应标准流程：

┌─────────────────────────────────────────────────────────────────┐
│                    故障响应流程                                   │
└─────────────────────────────────────────────────────────────────┘

事件 → 检测 → 评估 → 响应 → 解决 → 复盘

1. 事件检测
   - 告警触发
   - 用户报告
   - 自动发现

2. 初步评估
   - 影响范围
   - 严重程度
   - 紧急程度

3. 快速响应
   - 止血措施
   - 隔离问题
   - 启动应急预案

4. 问题解决
   - 根本原因分析
   - 解决方案实施
   - 验证修复

5. 事后复盘
   - 问题总结
   - 改进措施
   - 文档更新

常用止血命令：
┌─────────────────────────────────────────────────────────────────┐
│  # 隔离问题节点                                                  │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \         │
│    rabbitmqctl set_vm_memory_high_watermark 0.5                │
│                                                                 │
│  # 关闭所有连接                                                  │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \        │
│    rabbitmqctl close_all_connections "Maintenance mode"        │
│                                                                 │
│  # 启用维护模式                                                  │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \        │
│    rabbitmqctl enable_feature_flag maintenance_mode             │
└─────────────────────────────────────────────────────────────────┘
```

### 5.2.2 应急预案模板

```
应急预案模板：

┌─────────────────────────────────────────────────────────────────┐
│                    应急预案                                      │
└─────────────────────────────────────────────────────────────────┘

【预案名称】RabbitMQ 集群节点故障应急预案

【适用范围】RabbitMQ 3节点集群

【触发条件】
- 任意节点连续3次健康检查失败
- 集群无法形成 quorum
- 消息堆积超过阈值

【等级定义】
- P0: 集群级故障 (2+节点不可用)
- P1: 单节点故障 (1节点不可用)
- P2: 功能异常 (性能下降但可用)

【应急步骤】

P0 应急：
1. 确认故障范围
2. 通知相关团队
3. 评估是否需要切换流量
4. 准备数据恢复
5. 逐步恢复节点

P1 应急：
1. 检查故障节点原因
2. 尝试自动恢复 (Pod重启)
3. 如果失败，手动介入
4. 验证集群完整性

P2 应急：
1. 收集诊断信息
2. 分析性能瓶颈
3. 实施优化措施
4. 观察效果

【恢复验证】
- 集群状态正常
- 所有队列可用
- 消息功能正常
- 性能达标

【联系人】
- 值班: @oncall
- 负责人: @team-lead
```

---

## 本章总结

```
核心要点：

1. 集群管理
   ├── 节点: start_app/stop_app/cluster_status
   ├── 用户: add_user/set_permissions
   ├── 队列: list_queues/delete_queue
   └── 策略: set_policy/list_policies

2. 维护
   ├── 定期检查: 每日/每周/每月
   ├── 日志维护: 轮转/压缩/清理
   ├── 存储维护: 监控/清理
   └── 备份恢复: definitions + mnesia

3. 容量规划
   ├── 评估因素: 吞吐量/连接数/队列数
   ├── 配置建议: 小型/中型/大型集群
   └── 扩缩容: 触发条件 + 流程

4. 升级
   ├── 升级前: 备份/测试/通知
   ├── 滚动升级: 逐节点升级
   ├── 版本迁移: Erlang版本要求
   └── 回滚: 触发条件 + 操作

5. 最佳实践
   ├── 部署: 资源限制/高可用/安全
   ├── 监控: 关键指标/告警/审计
   ├── 安全: 认证/网络/密钥
   └── 故障处理: 响应流程/应急预案
```
