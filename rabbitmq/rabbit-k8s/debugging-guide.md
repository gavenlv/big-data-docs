# RabbitMQ Kubernetes 调试过程文档

## 概述

本文档记录 RabbitMQ 3 节点集群在 Kubernetes (Docker Desktop) 环境中的部署和调试过程，包括遇到的问题、排查方法和解决方案。

---

## 调试环境

- **Kubernetes**: Docker Desktop 内置 Kubernetes (kubeadm)
- **kubectl 版本**: 1.34.1
- **RabbitMQ 版本**: 3.12.14 (management 镜像)
- **Erlang 版本**: 25.3.2.15
- **节点数量**: 3
- **命名空间**: rabbitmq-system

---

## 问题汇总

| 序号 | 问题描述 | 根本原因 | 解决方案 |
|------|----------|----------|----------|
| 1 | Pod 一直处于 Pending 状态 | PVC 使用的 StorageClass 不存在 | 改用 `hostpath` 存储类 |
| 2 | Pod 启动失败，日志报错 `configmap references non-existent config key: advanced.config` | ConfigMap 引用了不存在的配置键 | 合并配置到一个 ConfigMap，移除不存在的引用 |
| 3 | Init Container 死锁，Pod 无法启动 | Init Container 配置错误导致启动阻塞 | 移除 Init Container，让 RabbitMQ 自行处理 |
| 4 | 节点无法加入集群，报错 `nxdomain (non-existing domain)` | Kubernetes 内部 DNS 无法解析 Pod hostname | 手动配置 /etc/hosts 文件添加主机映射 |
| 5 | Management 插件未启用，HTTP API 连接被拒绝 | `enabled_plugins` 文件未被正确挂载 | 修复 ConfigMap 名称匹配问题 |
| 6 | Mnesia 数据库超时错误 | 旧的 Mnesia 数据与新集群配置冲突 | 删除 PVC 重新初始化 |
| 7 | kubectl context 配置丢失 | 用户清理了本地 kubeconfig | 重新配置 kubeconfig 或使用 docker-desktop context |

---

## 详细调试过程

### 阶段 1: 初始部署

#### 1.1 创建命名空间和基础资源

```powershell
kubectl apply -f namespace.yaml
kubectl apply -f secret.yaml
kubectl apply -f service-account.yaml
kubectl apply -f role.yaml
```

#### 1.2 部署 ConfigMap 和 Services

```powershell
kubectl apply -f configmap.yaml
kubectl apply -f services.yaml
```

#### 1.3 部署 StatefulSet

```powershell
kubectl apply -f statefulset.yaml
```

**遇到问题 1**: Pod 一直处于 Pending 状态

```powershell
kubectl get pods -n rabbitmq-system
# 输出: rabbitmq-server-0   0/1     Pending   0          5m
```

**排查**:

```powershell
kubectl describe pod -n rabbitmq-system rabbitmq-server-0
# 关键错误: "0/1 nodes are available: pod has unbound immediate PersistentVolumeClaims"
```

**原因**: StatefulSet 中指定的 StorageClass `standard-ssd` 在 Docker Desktop 环境中不存在。

**解决方案**: 修改 statefulset.yaml 中的 `storageClassName` 为 `hostpath`（Docker Desktop 支持的存储类）。

---

### 阶段 2: Pod 启动但配置错误

#### 2.1 Pod 进入 Running 但重启

```powershell
kubectl get pods -n rabbitmq-system -o wide
# 输出: rabbitmq-server-0   1/1     Running   0          2m11s   10.1.0.14   docker-desktop
```

#### 2.2 检查日志发现配置错误

```powershell
kubectl logs -n rabbitmq-system rabbitmq-server-0 --tail=30
# 错误: "MountVolume.SetUp failed for volume "config" : configmap references non-existent config key: advanced.config"
```

**原因**: StatefulSet 中 volume 配置引用了名为 `rabbitmq-config` 的 ConfigMap，但配置文件中没有 `advanced.config` 键。

**解决方案**:
1. 将所有配置合并到一个 ConfigMap (`rabbitmq-configmap`)
2. 修改 StatefulSet 的 volume 配置，引用正确的 ConfigMap 名称

---

### 阶段 3: 移除 Init Container

#### 3.1 Init Container 导致死锁

即使修复了 ConfigMap，Pod 仍然无法正常启动，Init Container 阶段卡住。

**原因**: 原 StatefulSet 配置中包含复杂的 Init Container 配置，用于等待集群就绪。在没有正确 DNS 支持的情况下，这些 Init Container 无法完成。

**解决方案**: 移除 Init Container 配置，让 RabbitMQ 容器直接启动。RabbitMQ 自身有启动探针机制，可以保证服务就绪后再接收流量。

---

### 阶段 4: 集群节点发现

#### 4.1 Pod 就绪但节点未自动集群

```powershell
kubectl get pods -n rabbitmq-system
# 输出: rabbitmq-server-0   1/1     Running   0          2m11s
#       rabbitmq-server-1   1/1     Running   0          2m11s
#       rabbitmq-server-2   1/1     Running   0          2m11s
```

#### 4.2 手动检查集群状态

```powershell
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status
# 输出显示只有 rabbitmq-server-0 一个节点
```

#### 4.3 节点加入集群失败

```powershell
kubectl exec -n rabbitmq-system rabbitmq-server-1 -- rabbitmqctl join_cluster rabbit@rabbitmq-server-0
# 错误: "unable to connect to epmd (port 4369) on rabbitmq-server-0: nxdomain (non-existing domain)"
```

**原因**:
1. Kubernetes 内部 DNS 无法将 `rabbitmq-server-0` 解析为正确的 IP 地址
2. EPMD (Erlang Port Mapper Daemon) 需要通过 hostname 发现其他节点

#### 4.4 解决方案：手动配置 hosts 文件

在每个 Pod 中添加其他节点的主机映射：

```powershell
# 在 rabbitmq-server-0 上配置
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- sh -c "echo '10.1.0.22 rabbitmq-server-1' > /etc/hosts"
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- sh -c "echo '10.1.0.21 rabbitmq-server-2' >> /etc/hosts"

# 在 rabbitmq-server-1 上配置
kubectl exec -n rabbitmq-system rabbitmq-server-1 -- sh -c "echo '10.1.0.20 rabbitmq-server-0' > /etc/hosts"
kubectl exec -n rabbitmq-system rabbitmq-server-1 -- sh -c "echo '10.1.0.21 rabbitmq-server-2' >> /etc/hosts"

# 在 rabbitmq-server-2 上配置
kubectl exec -n rabbitmq-system rabbitmq-server-2 -- sh -c "echo '10.1.0.20 rabbitmq-server-0' > /etc/hosts"
kubectl exec -n rabbitmq-system rabbitmq-server-2 -- sh -c "echo '10.1.0.22 rabbitmq-server-1' >> /etc/hosts"
```

#### 4.5 执行节点加入

```powershell
# 停止 rabbitmq-server-1 的应用
kubectl exec -n rabbitmq-system rabbitmq-server-1 -- rabbitmqctl stop_app

# 重置节点
kubectl exec -n rabbitmq-system rabbitmq-server-1 -- rabbitmqctl reset

# 加入集群
kubectl exec -n rabbitmq-system rabbitmq-server-1 -- rabbitmqctl join_cluster rabbit@rabbitmq-server-0

# 启动应用
kubectl exec -n rabbitmq-system rabbitmq-server-1 -- rabbitmqctl start_app

# 对 rabbitmq-server-2 执行相同操作
kubectl exec -n rabbitmq-system rabbitmq-server-2 -- rabbitmqctl stop_app
kubectl exec -n rabbitmq-system rabbitmq-server-2 -- rabbitmqctl reset
kubectl exec -n rabbitmq-system rabbitmq-server-2 -- rabbitmqctl join_cluster rabbit@rabbitmq-server-0
kubectl exec -n rabbitmq-system rabbitmq-server-2 -- rabbitmqctl start_app
```

#### 4.6 验证集群状态

```powershell
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status
```

成功输出：

```
Cluster status of node rabbit@rabbitmq-server-0 ...
Basics

Disk Nodes
rabbit@rabbitmq-server-0
rabbit@rabbitmq-server-1
rabbit@rabbitmq-server-2

Running Nodes
rabbit@rabbitmq-server-0
rabbit@rabbitmq-server-1
rabbit@rabbitmq-server-2
```

---

### 阶段 5: Management 插件问题

#### 5.1 HTTP API 连接失败

部署完成后，尝试访问 Management 界面失败：

```powershell
Invoke-WebRequest -Uri "http://localhost:15672/api/overview" -UseBasicParsing
# 错误: "基础连接已经关闭: 连接被意外关闭"
```

#### 5.2 排查 RabbitMQ 插件状态

```powershell
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- cat /etc/rabbitmq/enabled_plugins
# 输出: [rabbitmq_management,rabbitmq_prometheus,rabbitmq_management_agent].
```

插件文件存在，但检查日志发现 Management 插件未正常加载。

#### 5.3 检查 ConfigMap 挂载

```powershell
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- ls /etc/rabbitmq/
# 输出: enabled_plugins  rabbitmq.conf
```

配置文件正确挂载。进一步检查发现问题是 ConfigMap 名称不匹配：StatefulSet 中 volume 配置引用的是 `rabbitmq-config`，但实际创建的 ConfigMap 名称是 `rabbitmq-configmap`。

#### 5.4 解决方案

1. 统一 ConfigMap 名称为 `rabbitmq-configmap`
2. 更新 StatefulSet 中的 volume 配置引用

```yaml
volumes:
- name: config
  configMap:
    name: rabbitmq-configmap  # 修正名称
```

---

### 阶段 6: Mnesia 数据冲突

#### 6.1 Pod 重启后集群异常

修改配置后重新部署，Pod 启动缓慢，日志显示 Mnesia 数据库超时：

```
Error while waiting for Mnesia tables: {timeout_waiting_for_tables,
                                      ['rabbit@rabbitmq-server-0']}
```

#### 6.2 原因分析

旧的 Mnesia 数据（PersistentVolumeClaim 中的数据）与新的集群配置冲突。Mnesia 是 RabbitMQ 的内部数据库，存储集群元数据。

#### 6.3 解决方案

删除旧的 PVC 和 StatefulSet，重新部署：

```powershell
# 删除 PVC（会清除旧数据）
kubectl delete pvc data-rabbitmq-server-0 data-rabbitmq-server-1 data-rabbitmq-server-2 -n rabbitmq-system

# 删除 StatefulSet
kubectl delete -f statefulset.yaml

# 重新部署
kubectl apply -f statefulset.yaml

# 等待 Pod 就绪后，重新配置 hosts 和加入集群
```

---

## 最终验证

### 1. 集群状态

```powershell
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status
```

```
Disk Nodes
rabbit@rabbitmq-server-0
rabbit@rabbitmq-server-1
rabbit@rabbitmq-server-2

Running Nodes
rabbit@rabbitmq-server-0
rabbit@rabbitmq-server-1
rabbit@rabbitmq-server-2

Listeners
Node: rabbit@rabbitmq-server-0, interface: [::], port: 15672, protocol: http, purpose: HTTP API
Node: rabbit@rabbitmq-server-0, interface: [::], port: 5672, protocol: amqp, purpose: AMQP 0-9-1 and AMQP 1.0
```

### 2. Management 界面

```powershell
kubectl port-forward -n rabbitmq-system svc/rabbitmq 15672:15672
# 访问 http://localhost:15672
# 用户名: admin
# 密码: admin123
```

### 3. 用户和队列验证

```powershell
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl list_users
# 输出: admin [administrator]

kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl list_queues
# 输出: 队列列表
```

### 4. HTTP API 验证

```powershell
Invoke-WebRequest -Uri "http://localhost:15672/api/overview" -Credential (New-Object System.Management.Automation.PSCredential("admin", (ConvertTo-SecureString "admin123" -AsPlainText -Force))) -UseBasicParsing
# 状态码: 200
```

---

## 关键经验总结

### 1. StorageClass 选择

- **本地 Docker Desktop**: 使用 `hostpath`
- **GCP GKE**: 使用 `pd.csi.storage.gke.io` (如 `standard-rwo`)

### 2. ConfigMap 命名一致性

- 定义 ConfigMap 时确保名称唯一
- StatefulSet 中的 volume 引用必须与实际 ConfigMap 名称匹配
- 建议使用 `rabbitmq-configmap` 统一命名

### 3. Hostname 解析

Kubernetes 内部 DNS 在某些环境下可能无法正确解析 Pod hostname。解决方案：
- 手动配置 /etc/hosts（适用于开发环境）
- 生产环境应配置 CoreDNS 或使用 Headless Service

### 4. 集群初始化

- StatefulSet 启动后，需要手动执行节点加入命令
- 或者使用 Init Container 自动处理（需要正确的 DNS 配置）

### 5. 数据持久化

- 修改配置后，如果遇到 Mnesia 错误，删除 PVC 重新初始化
- 生产环境应使用 `reclaimPolicy: Retain` 防止数据丢失

### 6. 探针配置

- RabbitMQ 启动较慢，配置 `startupProbe` 避免过早检查
- 使用 `rabbitmq-diagnostics check_port_connectivity` 进行健康检查

---

## 部署清单

### 一键部署脚本

```powershell
# 1. 进入部署目录
cd d:/workspace/github/big-data-docs/rabbitmq/k8s

# 2. 部署基础资源
kubectl apply -f namespace.yaml
kubectl apply -f secret.yaml
kubectl apply -f service-account.yaml
kubectl apply -f role.yaml

# 3. 部署配置
kubectl apply -f configmap.yaml
kubectl apply -f services.yaml

# 4. 部署核心应用
kubectl apply -f statefulset.yaml
kubectl apply -f pdb.yaml

# 5. 等待就绪
kubectl wait --for=condition=ready pod -n rabbitmq-system --all --timeout=300s

# 6. 配置 hosts（本地环境）
# 获取 Pod IP
$pods = kubectl get pods -n rabbitmq-system -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.podIP}{"\n"}{end}'
Write-Host $pods

# 7. 手动加入集群（如需要）
kubectl exec -n rabbitmq-system rabbitmq-server-1 -- rabbitmqctl stop_app
kubectl exec -n rabbitmq-system rabbitmq-server-1 -- rabbitmqctl reset
kubectl exec -n rabbitmq-system rabbitmq-server-1 -- rabbitmqctl join_cluster rabbit@rabbitmq-server-0
kubectl exec -n rabbitmq-system rabbitmq-server-1 -- rabbitmqctl start_app

kubectl exec -n rabbitmq-system rabbitmq-server-2 -- rabbitmqctl stop_app
kubectl exec -n rabbitmq-system rabbitmq-server-2 -- rabbitmqctl reset
kubectl exec -n rabbitmq-system rabbitmq-server-2 -- rabbitmqctl join_cluster rabbit@rabbitmq-server-0
kubectl exec -n rabbitmq-system rabbitmq-server-2 -- rabbitmqctl start_app

# 8. 验证集群
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status
```

---

## 附录：常用调试命令

```powershell
# 查看 Pod 状态
kubectl get pods -n rabbitmq-system -o wide

# 查看 Pod 日志
kubectl logs -n rabbitmq-system rabbitmq-server-0 --tail=50 -f

# 查看 Pod 详情
kubectl describe pod -n rabbitmq-system rabbitmq-server-0

# 进入容器
kubectl exec -n rabbitmq-system rabbitmq-server-0 -it -- /bin/bash

# 查看集群状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status

# 查看用户
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl list_users

# 查看队列
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl list_queues

# 查看 PVC
kubectl get pvc -n rabbitmq-system

# 查看 Service
kubectl get svc -n rabbitmq-system

# 端口转发
kubectl port-forward -n rabbitmq-system svc/rabbitmq 15672:15672

# 删除所有资源
kubectl delete -f . --grace-period=30
```
