# RabbitMQ存储和持久化配置

## 本章导学

**学完本章后，你将能够：**

- 理解Kubernetes存储机制的核心概念
- 掌握PersistentVolumeClaim的工作原理
- 学会在不同环境中配置合适的存储
- 理解数据持久化的重要性
- 掌握备份和恢复策略

---

# 第一部分：存储核心概念

## 1.1 存储体系架构

### 1.1.1 Kubernetes存储模型

```
Kubernetes 存储体系：

┌─────────────────────────────────────────────────────────────────┐
│              Kubernetes 存储架构                                 │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                        用户视角                                   │
│                                                                 │
│  Pod → PVC (PersistentVolumeClaim) → StorageClass              │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                        Kubernetes 层面                          │
│                                                                 │
│  PVC → PV (PersistentVolume) → 存储后端                         │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                        存储提供商                                │
│                                                                 │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐      │
│  │ 本地磁盘  │  │  网络存储  │  │   NFS    │  │   云存储   │      │
│  │ (hostPath)│  │ (Cinder) │  │  (NFS)   │  │ (PD/GCE)  │      │
│  └──────────┘  └──────────┘  └──────────┘  └──────────┘      │
└─────────────────────────────────────────────────────────────────┘

核心概念：

1. PV (PersistentVolume)
   - 集群层面的存储资源
   - 由管理员或 StorageClass 自动创建
   - 生命周期独立于 Pod

2. PVC (PersistentVolumeClaim)
   - 用户对存储的请求
   - 声明所需的存储大小和访问模式
   - 自动绑定到合适的 PV

3. StorageClass
   - 存储类型抽象
   - 定义 provisioner (存储供应器)
   - 动态创建 PV

4. Volume
   - Pod 中的存储卷
   - 与 Pod 生命周期关联
   - 通过 PVC 或直接挂载
```

### 1.1.2 存储访问模式

```
访问模式 (Access Modes)：

┌──────────────────┬──────────────────────────────────────────────┐
│      模式         │                    说明                        │
├──────────────────┼──────────────────────────────────────────────┤
│  ReadWriteOnce   │ 单节点读写 (RWO) - 最常用                      │
│  ReadOnlyMany    │ 多节点只读 (ROX) - 某些块存储支持             │
│  ReadWriteMany   │ 多节点读写 (RWX) - NFS 等支持                 │
│  ReadWriteOncePod│ 单Pod独占 (RWOP) - Kubernetes 1.22+         │
└──────────────────┴──────────────────────────────────────────────┘

RabbitMQ 存储要求：
┌─────────────────────────────────────────────────────────────────┐
│  RabbitMQ 只需要 ReadWriteOnce 模式！                            │
│                                                                 │
│  原因：                                                          │
│  - 每个队列主节点只在一个Pod中                                    │
│  - 镜像队列同步通过 RabbitMQ 协议，不是存储共享                   │
│  - 不需要多节点同时读写同一存储                                   │
└─────────────────────────────────────────────────────────────────┘

StorageClass 选择：
┌──────────────────┬──────────────────────────────────────────────┐
│    存储类型       │              支持的访问模式                   │
├──────────────────┼──────────────────────────────────────────────┤
│  hostPath        │  ReadWriteOnce                              │
│  local PV        │  ReadWriteOnce                              │
│  AWS EBS         │  ReadWriteOnce                              │
│  GCP PD          │  ReadWriteOnce                              │
│  Azure Disk      │  ReadWriteOnce                              │
│  NFS             │  ReadWriteMany, ReadOnlyMany                │
└──────────────────┴──────────────────────────────────────────────┘
```

---

## 1.2 VolumeClaimTemplate

### 1.2.1 什么是VolumeClaimTemplate？

```
VolumeClaimTemplate (PVC模板)：

┌─────────────────────────────────────────────────────────────────┐
│              StatefulSet 中的 VolumeClaimTemplate                │
└─────────────────────────────────────────────────────────────────┘

作用：
- 为 StatefulSet 中的每个 Pod 创建独立的 PVC
- 每个 PVC 与 Pod 序号对应
- Pod 删除后 PVC 保留（取决于 reclaimPolicy）

工作流程：

StatefulSet 创建时：
┌─────────────────────────────────────────────────────────────────┐
│  StatefulSet: rabbitmq-server                                  │
│                                                                 │
│  replicas: 3                                                    │
│                                                                 │
│  volumeClaimTemplates:                                          │
│    - name: data                                                 │
│      spec:                                                      │
│        storageClassName: hostpath                               │
│        resources:                                                │
│          requests:                                              │
│            storage: 10Gi                                        │
└─────────────────────────────────────────────────────────────────┘

自动创建：

┌─────────────────────────────────────────────────────────────────┐
│  Pod 名称                    PVC 名称                           │
│  ────────────────────────────────────────────────────────       │
│  rabbitmq-server-0     →    data-rabbitmq-server-0             │
│  rabbitmq-server-1     →    data-rabbitmq-server-1             │
│  rabbitmq-server-2     →    data-rabbitmq-server-2             │
└─────────────────────────────────────────────────────────────────┘

命名规则：
┌─────────────────────────────────────────────────────────────────┐
│  PVC名称 = <volumeClaimTemplate.name>-<statefulset.name>-<pod序号> │
│                                                                 │
│  例如: data-rabbitmq-server-0                                   │
│       ├── volumeClaimTemplate.name = data                       │
│       ├── statefulset.name = rabbitmq-server                    │
│       └── pod序号 = 0                                           │
└─────────────────────────────────────────────────────────────────┘
```

### 1.2.2 VolumeClaimTemplate配置

```yaml
spec:
  serviceName: rabbitmq-cluster
  replicas: 3
  
  volumeClaimTemplates:
    - metadata:
        name: data  # 模板名称
      spec:
        accessModes:
          - ReadWriteOnce  # 单节点读写
        storageClassName: hostpath  # 存储类
        resources:
          requests:
            storage: 10Gi  # 请求存储大小
```

---

## 1.3 StorageClass详解

### 1.3.1 StorageClass组件

```
StorageClass 组成：

┌─────────────────────────────────────────────────────────────────┐
│              StorageClass 配置                                  │
└─────────────────────────────────────────────────────────────────┘

apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: standard-rwo
provisioner: pd.csi.storage.gke.io  # 存储供应器

parameters:  # 供应器特定参数
  type: pd-standard
  replication-type: regional-pd

volumeBindingMode: WaitForFirstConsumer  # 绑定时机

reclaimPolicy: Retain  # 回收策略

allowVolumeExpansion: true  # 允许扩容
```

### 1.3.2 供应器 (Provisioner)

```
常见存储供应器：

┌──────────────────┬──────────────────────────────────────────────┐
│    供应器         │                    说明                      │
├──────────────────┼──────────────────────────────────────────────┤
│  kubernetes.io/gce-pd  │ GCP PD 传统供应器                   │
│  pd.csi.storage.gke.io │ GCP PD CSI 供应器 (推荐)            │
│  kubernetes.io/aws-ebs  │ AWS EBS 供应器                     │
│  kubernetes.io/azure-disk │ Azure Disk 供应器                │
│  kubernetes.io/hostpath  │ 本地 hostPath 供应器               │
│  docker.io/hostpath    │ Docker Desktop hostPath            │
│  nfs.csi.k8s.io        │ NFS CSI 供应器                      │
└──────────────────┴──────────────────────────────────────────────┘

CSI vs 传统供应器：

┌──────────────────┬──────────────────────────────────────────────┐
│      CSI         │                传统供应器                     │
├──────────────────┼──────────────────────────────────────────────┤
│  Container Storage Interface | In-tree 插件                      │
│  标准化接口                           绑定在核心代码中            │
│  厂商独立开发                          依赖 Kubernetes 版本       │
│  功能丰富（新特性）                    功能受限                    │
│  推荐使用                              不推荐                      │
└──────────────────┴──────────────────────────────────────────────┘
```

### 1.3.3 绑定模式

```
volumeBindingMode 选项：

┌─────────────────────────────────────────────────────────────────┐
│  Immediate - 立即绑定                                           │
└─────────────────────────────────────────────────────────────────┘

Pod 创建时立即创建 PVC 和 PV：

Timeline:
Pod 创建 → PVC 创建 → PV 创建 → 绑定

问题：
- Pod 可能调度到与 PV 不同的可用区
- 跨区访问延迟增加

适用：本地存储 or 单节点集群

┌─────────────────────────────────────────────────────────────────┐
│  WaitForFirstConsumer - 等待第一个消费者                         │
└─────────────────────────────────────────────────────────────────┘

Pod 调度后再创建 PVC 和 PV：

Timeline:
Pod 创建 → (等待调度) → PVC 创建 → PV 创建 → 绑定 → Pod 调度

优势：
- PV 和 Pod 在同一可用区
- 减少跨区延迟
- 调度更灵活

适用：网络存储 (GCP PD, AWS EBS) - 推荐生产使用
```

### 1.3.4 回收策略

```
reclaimPolicy 选项：

┌─────────────────────────────────────────────────────────────────┐
│  Retain - 保留 (生产推荐)                                       │
└─────────────────────────────────────────────────────────────────┘

删除 PVC 后：
- PV 状态变为 "Released"
- 数据保留
- 需要手动删除 PV 和数据

优点：防止误删数据
缺点：需要手动清理

┌─────────────────────────────────────────────────────────────────┐
│  Delete - 删除 (不推荐)                                         │
└─────────────────────────────────────────────────────────────────┘

删除 PVC 后：
- PV 自动删除
- 存储数据永久删除

风险：
- 误删无法恢复
- 不适合生产环境

┌─────────────────────────────────────────────────────────────────┐
│  Recycle - 回收 (已废弃)                                        │
└─────────────────────────────────────────────────────────────────┘

删除 PVC 后：
- 数据被清除
- PV 变为 Available

已废弃，建议使用动态供应
```

---

# 第二部分：环境配置

## 2.1 本地环境配置

### 2.1.1 Docker Desktop hostPath

```
Docker Desktop StorageClass：

┌─────────────────────────────────────────────────────────────────┐
│  为什么使用 hostpath？                                          │
└─────────────────────────────────────────────────────────────────┘

- Docker Desktop 是单节点 Kubernetes
- 使用主机的文件系统作为存储
- 简单，适合开发测试

配置：

# 不需要手动创建，使用内置的 default StorageClass
kubectl get storageclass

# 或者手动创建
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: hostpath
provisioner: docker.io/hostpath
volumeBindingMode: Immediate
reclaimPolicy: Delete
```

### 2.1.2 Minikube hostPath

```
Minikube StorageClass：

apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: standard
provisioner: k8s.io/minikube-hostpath
volumeBindingMode: WaitForFirstConsumer
reclaimPolicy: Delete
```

---

## 2.2 GCP环境配置

### 2.2.1 GCP PD StorageClass

```
GCP Persistent Disk StorageClass：

┌─────────────────────────────────────────────────────────────────┐
│  标准盘 (pd-standard)                                           │
└─────────────────────────────────────────────────────────────────┘

apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: standard-rwo
  labels:
    app: rabbitmq
provisioner: pd.csi.storage.gke.io
parameters:
  type: pd-standard
  replication-type: regional-pd  # 区域持久化
volumeBindingMode: WaitForFirstConsumer
reclaimPolicy: Retain
allowVolumeExpansion: true

┌─────────────────────────────────────────────────────────────────┐
│  SSD盘 (pd-ssd) - 高性能                                        │
└─────────────────────────────────────────────────────────────────┘

apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: pd-ssd
  labels:
    app: rabbitmq
provisioner: pd.csi.storage.gke.io
parameters:
  type: pd-ssd
  replication-type: regional-pd
volumeBindingMode: WaitForFirstConsumer
reclaimPolicy: Retain
allowVolumeExpansion: true

参数说明：
┌─────────────────────┬───────────────────────────────────────────┐
│       参数           │                   说明                     │
├─────────────────────┼───────────────────────────────────────────┤
│  type               │ pd-standard (标准) 或 pd-ssd (SSD)        │
│  replication-type   │ regional-pd (区域) 或 none ( regional      │
│                     │ 只读)                                      │
│  volumeBindingMode   │ WaitForFirstConsumer (推荐)               │
└─────────────────────┴───────────────────────────────────────────┘
```

### 2.2.2 区域持久化说明

```
区域持久化 (Regional Persistent Disk)：

┌─────────────────────────────────────────────────────────────────┐
│              Regional PD 工作原理                                 │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                        可用区 A                                  │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  Pod: rabbitmq-server-0                                  │  │
│  │  PV: pd-ssd (primary)                                    │  │
│  └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
                          ↕ 同步复制
┌─────────────────────────────────────────────────────────────────┐
│                        可用区 B                                  │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │  PV: pd-ssd (replica)                                   │  │
│  └──────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────┘

优势：
- 数据在两个可用区间同步复制
- 一个可用区故障不影响数据可用性
- 适合生产环境

注意：
- 价格是标准盘的两倍
- 需要 GKE 集群启用副本区域功能
```

---

# 第三部分：RabbitMQ存储

## 3.1 存储目录结构

### 3.1.1 RabbitMQ数据目录

```
RabbitMQ 存储目录：

┌─────────────────────────────────────────────────────────────────┐
│              /var/lib/rabbitmq/                                │
└─────────────────────────────────────────────────────────────────┘

├── mnesia/                    # 核心数据目录
│   ├── rabbit@hostname/       # 节点数据
│   │   ├── cluster_nodes.config
│   │   ├── msg_stores/       # 消息存储
│   │   │   ├── 0/            # 队列消息
│   │   │   └── 1/
│   │   ├── schema.DCD        # Mnesia Schema (磁盘副本)
│   │   └── schema.DCL        # Mnesia Schema (日志)
│   ├── rabbit@other-node/
│   └── ...
│
├── log/                       # 日志目录
│   └── rabbit@hostname.log
│
├── config/                    # 配置 (可能符号链接)
│   ├── enabled_plugins
│   └── rabbitmq.conf
│
└── .erlang.cookie            # Erlang Cookie (集群认证)
```

### 3.1.2 Mnesia数据库

```
Mnesia 存储内容：

┌─────────────────────────────────────────────────────────────────┐
│              Mnesia 数据库存储内容                                │
└─────────────────────────────────────────────────────────────────┘

rabbit@hostname/ 目录包含：

1. schema.DCD (Schema Data Continuous)
   - Mnesia Schema 定义
   - 用户、VHost、Queue 等元数据
   - 磁盘持久化

2. schema.DCL (Schema Data Log)
   - Schema 更新日志
   - 用于恢复

3. cluster_nodes.config
   - 集群节点信息

4. msg_stores/
   - 队列消息内容
   - durable=true 的消息会持久化

注意：
┌─────────────────────────────────────────────────────────────────┐
│  Mnesia ≠ 队列消息！                                            │
│                                                                 │
│  Mnesia 存储元数据                                              │
│  队列消息存储在 msg_stores/                                    │
│                                                                 │
│  两者都需要持久化才能保证数据不丢失                              │
└─────────────────────────────────────────────────────────────────┘
```

---

## 3.2 持久化配置

### 3.2.1 完整持久化要求

```
RabbitMQ 完整持久化配置：

┌─────────────────────────────────────────────────────────────────┐
│              持久化层级                                          │
└─────────────────────────────────────────────────────────────────┘

┌─────────────┬───────────────────────────────────────────────────┐
│    层级      │                    说明                           │
├─────────────┼───────────────────────────────────────────────────┤
│  Exchange   │ durable=true → 交换机定义持久化                    │
│  Queue      │ durable=true → 队列定义持久化                      │
│  Message    │ delivery_mode=2 → 消息内容持久化                   │
│  Storage    │ PVC with StorageClass → 存储持久化                 │
└─────────────┴───────────────────────────────────────────────────┘

Exchange 持久化：
# 声明时设置 durable
channel.exchange_declare(exchange='my_exchange', exchange_type='direct', durable=True)

Queue 持久化：
# 声明时设置 durable
channel.queue_declare(queue='my_queue', durable=True)

Message 持久化：
# 发布时设置 delivery_mode
properties = pika.BasicProperties(delivery_mode=2)  # 持久化
channel.basic_publish(exchange='', routing_key='my_queue', body=msg, properties=properties)

Storage 持久化：
# StatefulSet PVC 配置
volumeClaimTemplates:
  - metadata:
      name: data
    spec:
      storageClassName: hostpath
      resources:
        requests:
          storage: 10Gi
```

### 3.2.2 Kubernetes存储配置

```yaml
# StatefulSet 中的存储配置
spec:
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        # 访问模式
        accessModes:
          - ReadWriteOnce
        
        # 存储类
        storageClassName: "hostpath"  # 本地环境
        # storageClassName: "standard-rwo"  # GCP环境
        
        # 资源请求
        resources:
          requests:
            storage: 10Gi
```

---

## 3.3 存储容量规划

### 3.3.1 容量计算

```
RabbitMQ 存储容量计算：

┌─────────────────────────────────────────────────────────────────┐
│              影响容量的因素                                       │
└─────────────────────────────────────────────────────────────────┘

1. 消息大小
   - 平均消息大小 × 每天消息数 × 保留天数

2. 队列数量
   - 每个队列有独立的存储开销

3. 连接和通道
   - 元数据开销

4. 镜像队列
   - 副本数 × 主队列存储

5. 日志和统计
   - 日志文件大小

计算公式：

┌─────────────────────────────────────────────────────────────────┐
│  总容量 = (消息存储 + 元数据 + 日志 + 预留) × 副本系数            │
└─────────────────────────────────────────────────────────────────┘

示例：
- 每天 100 万条消息
- 平均消息大小 1KB
- 保留 3 天
- 3 副本镜像

计算：
- 消息存储: 1KB × 1,000,000 × 3天 = 3GB
- 元数据: 500MB
- 日志: 1GB
- 预留: 20%
- 副本: 3x

总容量 ≈ (3GB + 0.5GB + 1GB) × 1.2 × 3 ≈ 16GB

建议配置：50GB 存储
```

### 3.3.2 存储监控

```
存储使用监控：

┌─────────────────────────────────────────────────────────────────┐
│              检查存储使用                                        │
└─────────────────────────────────────────────────────────────────┘

# kubectl 查看 PVC
kubectl get pvc -n rabbitmq-system

# kubectl 描述 PVC
kubectl describe pvc data-rabbitmq-server-0 -n rabbitmq-system

# 在 Pod 内查看
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- df -h /var/lib/rabbitmq

# 查看具体目录大小
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- du -sh /var/lib/rabbitmq/*
```

---

## 3.4 存储扩容

### 3.4.1 在线扩容

```
Kubernetes 存储扩容 (1.24+)：

┌─────────────────────────────────────────────────────────────────┐
│              存储扩容配置                                        │
└─────────────────────────────────────────────────────────────────┘

StorageClass 必须启用扩容：

apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: standard-rwo
allowVolumeExpansion: true  # 必须为 true

扩容步骤：

1. 编辑 PVC
kubectl edit pvc data-rabbitmq-server-0 -n rabbitmq-system

2. 修改 storage 请求
spec:
  resources:
    requests:
      storage: 20Gi  # 从 10Gi 改为 20Gi

3. 验证扩容
kubectl get pvc data-rabbitmq-server-0 -n rabbitmq-system

GCP PD 扩容限制：
- 只支持扩容，不支持缩容
- 扩容需要几分钟时间
- 扩容期间 Pod 正常运行
```

### 3.4.2 扩容注意事项

```
扩容注意事项：

┌─────────────────────────────────────────────────────────────────┐
│              扩容前检查                                          │
└─────────────────────────────────────────────────────────────────┘

1. 检查 StorageClass 是否支持扩容
   kubectl get storageclass standard-rwo -o jsonpath='{.allowVolumeExpansion}'

2. 检查当前存储使用
   kubectl exec -n rabbitmq-system rabbitmq-server-0 -- df -h /var/lib/rabbitmq

3. 预留足够时间
   - GCP PD 扩容可能需要 1-5 分钟
   - 期间监控 Pod 状态

扩容后验证：
┌─────────────────────────────────────────────────────────────────┐
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- df -h     │
│                                                                 │
│  # 应该看到新的存储大小                                          │
└─────────────────────────────────────────────────────────────────┘
```

---

# 第四部分：备份和恢复

## 4.1 备份策略

### 4.1.1 备份内容

```
RabbitMQ 备份内容：

┌─────────────────────────────────────────────────────────────────┐
│              需要备份的数据                                       │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────┬───────────────────────────────────────────┐
│       数据           │              说明                         │
├─────────────────────┼───────────────────────────────────────────┤
│  mnesia/            │ 元数据 + 持久化消息                        │
│  .erlang.cookie     │ 集群认证 Cookie                           │
│  config/            │ 配置文件                                   │
│  enabled_plugins    │ 启用的插件列表                            │
│  definitions.json   │ 导出定义（用户/队列/交换机）               │
└─────────────────────┴───────────────────────────────────────────┘

备份优先级：
┌─────────────────────────────────────────────────────────────────┐
│  高优先级：definitions.json, .erlang.cookie, mnesia/            │
│  低优先级：配置文件（可从 ConfigMap 恢复）                       │
└─────────────────────────────────────────────────────────────────┘
```

### 4.1.2 定义导出

```
导出 RabbitMQ 定义：

# 使用 Management API 导出
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  curl -s -u admin:admin123 http://localhost:15672/api/definitions > /tmp/definitions.json

# 或使用 rabbitmqadmin
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqadmin export /tmp/definitions.json

# 复制到本地
kubectl cp rabbitmq-system/rabbitmq-server-0:/tmp/definitions.json ./definitions.json

导入定义：
# 复制到 Pod
kubectl cp ./definitions.json rabbitmq-system/rabbitmq-server-0:/tmp/definitions.json

# 导入
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
  rabbitmqadmin import /tmp/definitions.json
```

---

## 4.2 恢复策略

### 4.2.1 数据恢复流程

```
恢复流程：

┌─────────────────────────────────────────────────────────────────┐
│              数据恢复步骤                                        │
└─────────────────────────────────────────────────────────────────┘

1. 停止所有 Pod
   kubectl scale statefulset rabbitmq-server -n rabbitmq-system --replicas=0

2. 等待 Pod 终止
   kubectl wait --for=delete pod -n rabbitmq-system -l app=rabbitmq --timeout=120s

3. 备份现有数据（以防万一）
   # 可以通过 PVC 快照或手动复制

4. 恢复数据
   # 方法A: 从 PVC 快照恢复
   # 方法B: 从备份文件恢复

5. 重新启动 Pod
   kubectl scale statefulset rabbitmq-server -n rabbitmq-system --replicas=3

6. 验证集群状态
   kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status

7. 导入定义（如果需要）
   kubectl exec -n rabbitmq-system rabbitmq-server-0 -- \
     rabbitmqadmin import /tmp/definitions.json
```

### 4.2.2 从备份恢复 Mnesia

```
从备份恢复 Mnesia 数据：

1. 进入 Pod
kubectl exec -n rabbitmq-system rabbitmq-server-0 -it -- /bin/bash

2. 停止 RabbitMQ
rabbitmqctl stop_app

3. 备份现有数据
cd /var/lib/rabbitmq
mv mnesia mnesia.bak

4. 恢复备份
# 从备份复制到当前目录
cp -r /path/to/backup/mnesia .

5. 修改权限
chown -R rabbitmq:rabbitmq mnesia

6. 启动 RabbitMQ
rabbitmqctl start_app

7. 验证
rabbitmqctl cluster_status
rabbitmqctl list_queues
```

---

# 第五部分：常见问题

## 5.1 PVC Pending

```
问题：PVC 一直处于 Pending 状态

排查步骤：

1. 检查 StorageClass 是否存在
   kubectl get storageclass

2. 检查 StorageClass 的 provisioner
   kubectl get storageclass <name> -o jsonpath='{.provisioner}'

3. 检查 PVC 详情
   kubectl describe pvc <name> -n rabbitmq-system

4. 常见原因：
   - StorageClass 不存在
   - provisioner 未安装
   - 配额不足
   - 等待 VolumeBindingMode (WaitForFirstConsumer)

解决方案（本地环境）：
┌─────────────────────────────────────────────────────────────────┐
│  如果使用 Docker Desktop，确保 StorageClass 为 hostpath          │
│                                                                 │
│  apiVersion: storage.k8s.io/v1                                  │
│  kind: StorageClass                                             │
│  metadata:                                                       │
│    name: hostpath                                                │
│  provisioner: docker.io/hostpath                                │
└─────────────────────────────────────────────────────────────────┘
```

## 5.2 存储权限问题

```
问题：Pod 无法写入存储

排查：

kubectl describe pod -n rabbitmq-system rabbitmq-server-0
# 查看 Events 部分是否有权限错误

解决方案：

1. 检查 PV/PVC 所有权
   kubectl exec -n rabbitmq-system rabbitmq-server-0 -- ls -la /var/lib/rabbitmq

2. 修改 SecurityContext
   securityContext:
     runAsUser: 999
     runAsGroup: 999
     fsGroup: 999

3. 或者使用 initContainer 修改权限
   initContainers:
     - name: fix-permissions
       image: busybox
       command: ["sh", "-c"]
       args:
         - |
           chown -R 999:999 /var/lib/rabbitmq
       volumeMounts:
         - name: data
           mountPath: /var/lib/rabbitmq
```

---

## 本章总结

```
核心要点：

1. 存储体系
   ├── PV: 集群层面的存储资源
   ├── PVC: 用户对存储的请求
   ├── StorageClass: 存储类型抽象
   └── VolumeClaimTemplate: StatefulSet 的 PVC 模板

2. StorageClass 配置
   ├── provisioner: 存储供应器
   ├── volumeBindingMode: 绑定时机
   └── reclaimPolicy: 回收策略

3. 环境差异
   ├── 本地 (Docker Desktop): hostpath
   └── GCP: pd.csi.storage.gke.io

4. RabbitMQ 持久化
   ├── mnesia/: 元数据 + 消息
   ├── durable: Exchange/Queue/Message
   └── PVC: 存储卷声明

5. 备份恢复
   ├── 导出 definitions.json
   ├── 备份 mnesia/
   └── 从备份恢复

6. 常见问题
   ├── PVC Pending: 检查 StorageClass
   └── 权限问题: 检查 SecurityContext
```
