# RabbitMQ Kubernetes部署配置

## 本章导学

**学完本章后，你将能够：**

- 理解为什么RabbitMQ在Kubernetes中必须使用StatefulSet
- 掌握RabbitMQ所有Kubernetes资源的配置原理
- 学会在不同环境（本地/GCP）中调整配置
- 理解RBAC在RabbitMQ中的最佳实践
- 掌握健康检查和资源限制的配置

---

# 第一部分：核心概念

## 1.1 为什么使用StatefulSet？

### 1.1.1 Deployment的局限性

```
Deployment vs StatefulSet：

┌─────────────────────────────────────────────────────────────────┐
│              Deployment 适合无状态应用                           │
└─────────────────────────────────────────────────────────────────┘

Deployment特点：
┌─────────────────────────────────────────────────────────────────┐
│  Pod模板                                                       │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │ spec:                                                       │ │
│  │   replicas: 3                                               │ │
│  │   selector:                                                 │ │
│  │     matchLabels:                                           │ │
│  │       app: nginx                                           │ │
│  │   template:                                                 │ │
│  │     metadata:                                               │ │
│  │       labels:                                               │ │
│  │         app: nginx                                         │ │
│  └─────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘

问题分析：

1. Pod名称随机
   ├── web-7d8c7b4b6c-abc12
   ├── web-7d8c7b4b6c-def34
   └── web-7d8c7b4b6c-ghi56

2. 存储不稳定
   ├── 所有Pod共享一个PVC
   └── Pod重新调度后存储可能丢失

3. 启动顺序不确定
   ├── Pod并发启动
   └── 无法保证顺序

4. 网络标识不稳定
   ├── 每次调度IP都变化
   └── 无法固定hostname
```

### 1.1.2 StatefulSet的优势

```
StatefulSet 适合有状态应用：

┌─────────────────────────────────────────────────────────────────┐
│              StatefulSet 核心特性                                │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│  稳定的网络标识                                                 │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │  Pod名称: rabbitmq-server-0, -1, -2 (固定序号)         │    │
│  │  DNS: rabbitmq-server-0.rabbitmq-cluster (稳定)        │    │
│  │  Pod IP: 可能变化，但DNS名称不变                        │    │
│  └─────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│  稳定的存储                                                     │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │  PVC: data-rabbitmq-server-0, -1, -2 (独立存储)         │    │
│  │  每个Pod有独立的PV                                       │    │
│  │  Pod重新调度后，存储仍然绑定到原PVC                      │    │
│  └─────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│  有序的部署和扩缩容                                             │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │  部署顺序: server-0 → server-1 → server-2              │    │
│  │  扩容顺序: server-0 → server-1 → server-2              │    │
│  │  缩容顺序: server-2 → server-1 → server-0              │    │
│  │  每个Pod等待前一个Pod就绪后再操作                       │    │
│  └─────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────┘

对比表格：

┌──────────────────┬─────────────────────┬─────────────────────────┐
│      特性        │      Deployment      │      StatefulSet        │
├──────────────────┼─────────────────────┼─────────────────────────┤
│     Pod名称      │       随机           │        固定序号          │
│     存储         │       共享           │        独立绑定          │
│     DNS          │       无             │     稳定可预测           │
│     部署顺序     │       并发           │        顺序              │
│     扩缩顺序     │       并发           │        顺序              │
│     适用场景     │     无状态应用       │      有状态应用          │
└──────────────────┴─────────────────────┴─────────────────────────┘
```

---

## 1.2 StatefulSet配置详解

### 1.2.1 完整配置示例

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: rabbitmq-server
  namespace: rabbitmq-system
spec:
  # 必须与Headless Service名称一致
  serviceName: rabbitmq-cluster
  
  replicas: 3
  
  # Pod选择器
  selector:
    matchLabels:
      app: rabbitmq
  
  # Pod模板
  template:
    metadata:
      labels:
        app: rabbitmq
        version: "3.12"
    spec:
      # 服务账号
      serviceAccountName: rabbitmq
      
      # 初始化容器（如需要）
      initContainers:
        - name: init
          image: rabbitmq:3.12
          command: ["sh", "-c"]
          args:
            - |
              # 初始化逻辑
      
      # 主容器
      containers:
        - name: rabbitmq
          image: rabbitmq:3.12-management
          
          ports:
            - name: amqp
              containerPort: 5672
            - name: management
              containerPort: 15672
            - name: epmd
              containerPort: 4369
            - name: cluster
              containerPort: 25672
          
          env:
            - name: RABBITMQ_DEFAULT_USER
              value: admin
            - name: RABBITMQ_DEFAULT_PASS
              valueFrom:
                secretKeyRef:
                  name: rabbitmq-secret
                  key: RABBITMQ_DEFAULT_PASS
          
          resources:
            requests:
              cpu: 500m
              memory: 1Gi
            limits:
              cpu: 2000m
              memory: 4Gi
          
          # 健康检查
          readinessProbe:
            exec:
              command: ["rabbitmq-diagnostics", "check_port_connectivity"]
            initialDelaySeconds: 30
            periodSeconds: 10
          
          livenessProbe:
            exec:
              command: ["rabbitmq-diagnostics", "check_port_connectivity"]
            initialDelaySeconds: 60
            periodSeconds: 30
          
          volumeMounts:
            - name: data
              mountPath: /var/lib/rabbitmq
            - name: config
              mountPath: /etc/rabbitmq
      
      # 存储卷
      volumes:
        - name: config
          configMap:
            name: rabbitmq-configmap
  
  # 存储卷声明模板
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes: ["ReadWriteOnce"]
        storageClassName: "hostpath"
        resources:
          requests:
            storage: 10Gi
```

### 1.2.2 serviceName的作用

```
serviceName 的关键作用：

┌─────────────────────────────────────────────────────────────────┐
│              serviceName 必须与 Headless Service 名称一致！     │
└─────────────────────────────────────────────────────────────────┘

工作原理：

1. StatefulSet 控制器创建 Pod 时
   └── 检查 serviceName 是否指向存在的 Headless Service

2. Headless Service 配置
   └── clusterIP: None
   └── 不分配 ClusterIP，通过 DNS 直接解析 Pod

3. Pod DNS 名称生成
   └── <pod-name>.<service-name>.<namespace>.svc.cluster.local
   └── 例如: rabbitmq-server-0.rabbitmq-cluster.rabbitmq-system.svc.cluster.local

示例：

StatefulSet:
  name: rabbitmq-server
  serviceName: rabbitmq-cluster  ← 必须与下方Service名称一致

Headless Service:
  name: rabbitmq-cluster
  spec:
    clusterIP: None  ← 关键配置

DNS解析结果：
rabbitmq-server-0.rabbitmq-cluster.rabbitmq-system.svc.cluster.local → Pod IP
rabbitmq-server-1.rabbitmq-cluster.rabbitmq-system.svc.cluster.local → Pod IP
rabbitmq-server-2.rabbitmq-cluster.rabbitmq-system.svc.cluster.local → Pod IP
```

---

## 1.3 ConfigMap配置

### 1.3.1 ConfigMap结构

```
ConfigMap 配置结构：

┌─────────────────────────────────────────────────────────────────┐
│              RabbitMQ ConfigMap                                  │
└─────────────────────────────────────────────────────────────────┘

apiVersion: v1
kind: ConfigMap
metadata:
  name: rabbitmq-configmap
  namespace: rabbitmq-system
data:
  # 主配置文件
  rabbitmq.conf: |
    # RabbitMQ 配置项
  
  # 启用的插件
  enabled_plugins: |
    [rabbitmq_management].

挂载后容器内文件：
/etc/rabbitmq/
├── rabbitmq.conf     ← 主配置文件
└── enabled_plugins   ← 插件列表
```

### 1.3.2 rabbitmq.conf 配置项

```ini
# =============================================================================
# 用户认证配置
# =============================================================================

# 允许 guest 用户从任意 IP 登录（仅用于开发环境）
loopback_users.guest = false

# =============================================================================
# 网络和连接配置
# =============================================================================

# 默认端口
listeners.tcp.default = 5672
management.tcp.port = 15672

# SSL 配置（生产环境启用）
# ssl.listeners.tcp.default = 5671
# ssl.cacertfile = /path/to/ca_certificate.pem
# ssl.certfile = /path/to/server_certificate.pem
# ssl.keyfile = /path/to/server_key.pem

# 最大连接数
max_connections = 2000

# =============================================================================
# 集群配置
# =============================================================================

# 集群节点列表（静态配置）
# cluster_formation.peer_discovery_backend = rabbit_peer_discovery_classic_config
# cluster_nodes.0 = rabbit@rabbitmq-server-0
# cluster_nodes.1 = rabbit@rabbitmq-server-1
# cluster_nodes.2 = rabbit@rabbitmq-server-2

# 集群形成方式
cluster_formation.peer_discovery_backend = rabbit_peer_discovery_k8s

# Kubernetes API 配置
cluster_formation.k8s.host = kubernetes.default.svc.cluster.local
cluster_formation.k8s.port = 443
cluster_formation.k8s.namespace = rabbitmq-system
cluster_formation.k8s.service_name = rabbitmq-cluster
cluster_formation.k8s.address_type = hostname

# =============================================================================
# 内存和磁盘配置
# =============================================================================

# 内存阈值（相对上限的百分比）
vm_memory_high_watermark.relative = 0.6

# 磁盘空间阈值
disk_space_free_limit.absolute = 5GB

# =============================================================================
# 分区处理策略
# =============================================================================

# pause_minority: 少数派节点暂停
# autoheal: 自动恢复
# ignore: 忽略
cluster_partition_handling = pause_minority

# =============================================================================
# 日志配置
# =============================================================================

# 日志级别: debug, info, warning, error
log.console.level = info

# 日志输出
log.console = true
```

### 1.3.3 enabled_plugins 配置

```erlang
% 启用的插件列表
% 格式: Erlang列表 [plugin1, plugin2].

[
  rabbitmq_management,
  rabbitmq_prometheus,
  rabbitmq_management_agent
].
```

---

## 1.4 Secret配置

### 1.4.1 Secret结构

```
Secret 配置：

┌─────────────────────────────────────────────────────────────────┐
│              RabbitMQ Secret                                    │
└─────────────────────────────────────────────────────────────────┘

apiVersion: v1
kind: Secret
metadata:
  name: rabbitmq-secret
  namespace: rabbitmq-system
type: Opaque
stringData:
  # Erlang Cookie - 集群认证密钥
  RABBITMQ_ERLANG_COOKIE: mySuperSecretErlangCookie2024
  
  # 默认用户密码
  RABBITMQ_DEFAULT_PASS: admin123

环境变量注入：
┌─────────────────────────────────────────────────────────────────┐
│  容器内环境变量                                                │
│                                                                 │
│  RABBITMQ_ERLANG_COOKIE=mySuperSecretErlangCookie2024          │
│  RABBITMQ_DEFAULT_PASS=admin123                                │
└─────────────────────────────────────────────────────────────────┘

为什么使用Secret？
- Cookie和密码是敏感信息
- Secret比ConfigMap更安全
- 支持加密存储（静态加密）
```

### 1.4.2 Secret最佳实践

```
生产环境Secret管理：

1. 使用强随机Cookie
   # 生成32位随机Cookie
   openssl rand -hex 32

2. Kubernetes Secret加密
   # 启用静态加密
   kubectl create secret generic rabbitmq-secret \
     --from-literal=RABBITMQ_ERLANG_COOKIE=$(openssl rand -hex 32) \
     --from-literal=RABBITMQ_DEFAULT_PASS=$(openssl rand -base64 24)

3. 使用外部Secret管理
   # GCP Secret Manager
   # HashiCorp Vault
   # AWS Secrets Manager

4. 定期轮换
   - 定期更换Cookie和密码
   - 轮换时需要重启集群
   - 建议使用蓝绿部署方式
```

---

## 1.5 Service配置

### 1.5.1 多Service架构

```
RabbitMQ 多 Service 设计：

┌─────────────────────────────────────────────────────────────────┐
│              RabbitMQ Service 架构                              │
└─────────────────────────────────────────────────────────────────┘

                    ┌─────────────────────┐
                    │   External Traffic   │
                    └──────────┬──────────┘
                               │
                    ┌──────────┴──────────┐
                    │   LoadBalancer      │
                    │   Service           │
                    │   (rabbitmq)       │
                    └──────────┬──────────┘
                               │
              ┌────────────────┼────────────────┐
              │                │                │
              ▼                ▼                ▼
     ┌────────────┐    ┌────────────┐    ┌────────────┐
     │  rabbitmq-0│    │  rabbitmq-1│    │  rabbitmq-2│
     │  (Pod)    │    │  (Pod)    │    │  (Pod)    │
     └────────────┘    └────────────┘    └────────────┘
              ▲                ▲                ▲
              │                │                │
              └────────────────┼────────────────┘
                               │
                    ┌──────────┴──────────┐
                    │   Headless Service  │
                    │   (rabbitmq-cluster)│
                    └─────────────────────┘

Service类型：
1. Headless Service (rabbitmq-cluster)
   - 用于集群内部节点发现
   - clusterIP: None
   - 直接DNS解析Pod IP

2. LoadBalancer Service (rabbitmq)
   - 用于外部客户端访问
   - 自动配置云负载均衡器
   - 端口: 5672 (AMQP), 15672 (Management)
```

### 1.5.2 Headless Service配置

```yaml
# Headless Service - 集群内部通信
apiVersion: v1
kind: Service
metadata:
  name: rabbitmq-cluster
  namespace: rabbitmq-system
spec:
  # 关键：clusterIP: None 创建 Headless Service
  clusterIP: None
  
  # 端口定义（可选，用于服务发现）
  ports:
    - name: epmd
      port: 4369
      targetPort: 4369
    - name: amqp
      port: 5672
      targetPort: 5672
    - name: management
      port: 15672
      targetPort: 15672
  
  # 选择带 app: rabbitmq 标签的 Pod
  selector:
    app: rabbitmq
  
  # 保持 Pod 名称稳定
  publishNotReadyAddresses: true
```

### 1.5.3 LoadBalancer Service配置

```yaml
# LoadBalancer Service - 外部访问
apiVersion: v1
kind: Service
metadata:
  name: rabbitmq
  namespace: rabbitmq-system
  labels:
    app: rabbitmq
spec:
  type: LoadBalancer
  
  selector:
    app: rabbitmq
  
  ports:
    # AMQP 端口
    - name: amqp
      protocol: TCP
      port: 5672
      targetPort: 5672
    
    # Management 端口
    - name: management
      protocol: TCP
      port: 15672
      targetPort: 15672
    
    # EPMD 端口 (集群发现)
    - name: epmd
      protocol: TCP
      port: 4369
      targetPort: 4369
    
    # 集群内部通信
    - name: cluster
      protocol: TCP
      port: 25672
      targetPort: 25672
  
  # 会话亲和性
  sessionAffinity: ClientIP
```

---

## 1.6 RBAC权限配置

### 1.6.1 为什么需要RBAC？

```
RBAC (Role-Based Access Control) 必要性：

┌─────────────────────────────────────────────────────────────────┐
│              Kubernetes API 访问控制                             │
└─────────────────────────────────────────────────────────────────┘

RabbitMQ Pod 需要访问 Kubernetes API 的场景：
1. 服务发现 - 查询 Endpoints 获取集群节点
2. 节点调度 - 查看节点资源
3. 配置管理 - 读写 ConfigMap
4. 健康检查 - 查看 Pod 状态

最小权限原则：
┌─────────────────────────────────────────────────────────────────┐
│  不使用 default ServiceAccount（权限过大）                       │
│                                                                 │
│  使用专用 ServiceAccount + Role/ClusterRole                      │
│  只授予必需的权限                                                │
└─────────────────────────────────────────────────────────────────┘

对比：

┌──────────────────┬──────────────────────────────────────────────┐
│   ServiceAccount │                  权限范围                     │
├──────────────────┼──────────────────────────────────────────────┤
│   default        │  默认权限，仅能访问基本API                    │
│   rabbitmq       │  自定义最小权限                               │
└──────────────────┴──────────────────────────────────────────────┘
```

### 1.6.2 RBAC配置详解

```yaml
# Role - 命名空间内权限
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: rabbitmq
  namespace: rabbitmq-system
rules:
  # 读取 Endpoints (服务发现)
  - apiGroups: [""]
    resources: ["endpoints"]
    verbs: ["get"]

  # ConfigMap 管理
  - apiGroups: [""]
    resources: ["configmaps"]
    verbs: ["get", "list", "watch", "create", "update"]

  # Pod 访问 (日志查看)
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["get", "list"]
  - apiGroups: [""]
    resources: ["pods/log"]
    verbs: ["get"]

---
# ClusterRole - 集群范围权限
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: rabbitmq
rules:
  # 节点发现
  - apiGroups: [""]
    resources: ["nodes"]
    verbs: ["get", "list"]
  - apiGroups: [""]
    resources: ["services"]
    verbs: ["get", "list", "watch"]

---
# RoleBinding - 绑定 Role 到 ServiceAccount
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: rabbitmq
  namespace: rabbitmq-system
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: rabbitmq
subjects:
  - kind: ServiceAccount
    name: rabbitmq
    namespace: rabbitmq-system

---
# ClusterRoleBinding - 绑定 ClusterRole 到 ServiceAccount
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: rabbitmq
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: rabbitmq
subjects:
  - kind: ServiceAccount
    name: rabbitmq
    namespace: rabbitmq-system
```

---

## 1.7 Pod中断预算

### 1.7.1 PDB作用

```
Pod 中断预算 (PodDisruptionBudget)：

┌─────────────────────────────────────────────────────────────────┐
│              高可用保障                                          │
└─────────────────────────────────────────────────────────────────┘

问题场景：
- 节点维护 (kubectl drain)
- 集群滚动更新
- 节点故障

如果没有 PDB：
┌─────────────────────────────────────────────────────────────────┐
│  3节点集群                                                      │
│  同时重启2个节点                                                │
│  → 只有1个节点服务                                              │
│  → 可能造成服务中断                                              │
└─────────────────────────────────────────────────────────────────┘

配置 PDB 后：
┌─────────────────────────────────────────────────────────────────┐
│  3节点集群 + maxUnavailable: 1                                 │
│  最多同时不可用1个节点                                          │
│  → 至少2个节点服务                                              │
│  → 服务不中断                                                   │
└─────────────────────────────────────────────────────────────────┘
```

### 1.7.2 PDB配置

```yaml
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: rabbitmq-pdb
  namespace: rabbitmq-system
spec:
  # 最多1个Pod不可用
  maxUnavailable: 1
  
  selector:
    matchLabels:
      app: rabbitmq
```

---

## 1.8 健康检查配置

### 1.8.1 探针类型

```
Kubernetes 探针类型：

┌─────────────────────────────────────────────────────────────────┐
│              探针对比                                           │
└─────────────────────────────────────────────────────────────────┘

┌──────────────────┬─────────────────────┬─────────────────────────┐
│      探针        │        用途          │        行为              │
├──────────────────┼─────────────────────┼─────────────────────────┤
│ readinessProbe   │ 是否接收流量        │ 失败: 从Service移除      │
│ livenessProbe    │ 是否需要重启        │ 失败: 重启容器           │
│ startupProbe     │ 是否启动完成        │ 成功前禁用其他探针       │
└──────────────────┴─────────────────────┴─────────────────────────┘

时机：
┌─────────────────────────────────────────────────────────────────┐
│  startupProbe (启动探针)                                       │
│      ↓ 成功后启用                                                │
│  livenessProbe (存活探针) ←── 持续执行                          │
│      ↓ 成功后启用                                                │
│  readinessProbe (就绪探针) ←── 持续执行                          │
└─────────────────────────────────────────────────────────────────┘
```

### 1.8.2 RabbitMQ探针配置

```yaml
containers:
  - name: rabbitmq
    image: rabbitmq:3.12-management
    
    # 启动探针 - RabbitMQ启动较慢
    startupProbe:
      exec:
        command: ["rabbitmq-diagnostics", "check_port_connectivity"]
      initialDelaySeconds: 30
      periodSeconds: 10
      failureThreshold: 30  # 30 * 10 = 300秒启动时间
    
    # 存活探针 - 检查是否需要重启
    livenessProbe:
      exec:
        command: ["rabbitmq-diagnostics", "check_port_connectivity"]
      initialDelaySeconds: 60
      periodSeconds: 30
      timeoutSeconds: 10
      failureThreshold: 3
    
    # 就绪探针 - 检查是否接收流量
    readinessProbe:
      exec:
        command: ["rabbitmq-diagnostics", "check_port_connectivity"]
      initialDelaySeconds: 30
      periodSeconds: 10
      timeoutSeconds: 5
      failureThreshold: 3
```

---

## 1.9 资源限制配置

### 1.9.1 资源配置

```
资源请求 vs 资源限制：

┌─────────────────────────────────────────────────────────────────┐
│              Kubernetes 资源模型                                 │
└─────────────────────────────────────────────────────────────────┘

资源请求 (requests)：
├── 调度依据：Pod调度的最低资源要求
├── 调度算法：节点可用内存 >= Pod请求内存
└── 用途：保证Pod能获得所需资源

资源限制 (limits)：
├── 上限：Pod能使用的最大资源
├── 超过处理：内存超限被Kill，CPU超限被throttle
└── 用途：防止Pod耗尽节点资源

推荐配置：

┌─────────────────────────────────────────────────────────────────┐
│  RabbitMQ 资源配置建议                                           │
└─────────────────────────────────────────────────────────────────┘

requests:
  cpu: 500m      # 0.5 CPU核心
  memory: 1Gi    # 1GB 内存

limits:
  cpu: 2000m    # 2 CPU核心
  memory: 4Gi   # 4GB 内存

内存限制注意事项：
┌─────────────────────────────────────────────────────────────────┐
│  vm_memory_high_watermark 配置应低于内存限制                     │
│                                                                 │
│  例如：memory limit = 4Gi                                      │
│       vm_memory_high_watermark.relative = 0.6                  │
│       → RabbitMQ 认为可用内存 = 4Gi * 0.6 = 2.4Gi              │
└─────────────────────────────────────────────────────────────────┘
```

### 1.9.2 完整资源配额

```yaml
# ResourceQuota - 命名空间级别资源配额
apiVersion: v1
kind: ResourceQuota
metadata:
  name: rabbitmq-quota
  namespace: rabbitmq-system
spec:
  hard:
    # 总体资源限制
    requests.cpu: "6"
    requests.memory: "12Gi"
    limits.cpu: "12"
    limits.memory: "24Gi"
    # Pod数量限制
    pods: "10"

---
# LimitRange - Pod/Container级别默认限制
apiVersion: v1
kind: LimitRange
metadata:
  name: rabbitmq-limits
  namespace: rabbitmq-system
spec:
  limits:
    - type: Container
      default:
        cpu: 1000m
        memory: 2Gi
      defaultRequest:
        cpu: 500m
        memory: 1Gi
      max:
        cpu: 4000m
        memory: 8Gi
      min:
        cpu: 100m
        memory: 256Mi
```

---

# 第二部分：环境差异

## 2.1 本地 vs GCP 配置差异

```
本地环境 (Docker Desktop) vs GCP (GKE)：

┌──────────────────┬─────────────────────┬─────────────────────────┐
│      配置项       │     本地环境         │       GCP 环境           │
├──────────────────┼─────────────────────┼─────────────────────────┤
│  StorageClass    │     hostpath         │   standard-rwo/pd-ssd   │
│  Service type    │   NodePort/port-fwd  │   LoadBalancer          │
│  Ingress         │       无             │   Cloud LB + Ingress    │
│  外部访问         │   localhost:15672   │   <EXTERNAL_IP>:15672  │
│  网络策略         │      可选            │       必须               │
│  Secret管理      │   K8s Secret        │   Secret Manager        │
│  节点数          │       1-3           │       3-5+              │
└──────────────────┴─────────────────────┴─────────────────────────┘
```

## 2.2 StorageClass选择

```
StorageClass 选择：

本地环境 (Docker Desktop):
┌─────────────────────────────────────────────────────────────────┐
│  # 不需要创建，使用内置的 hostpath                             │
│  storageClassName: hostpath                                    │
│                                                                 │
│  # 如果需要手动创建                                            │
│  provisioner: docker.io/hostpath                               │
│  volumeBindingMode: Immediate                                  │
└─────────────────────────────────────────────────────────────────┘

GCP 环境 (GKE):
┌─────────────────────────────────────────────────────────────────┐
│  # 标准盘 - 普通存储                                            │
│  storageClassName: standard-rwo                                │
│  provisioner: pd.csi.storage.gke.io                          │
│  parameters:                                                   │
│    type: pd-standard                                           │
│    replication-type: regional-pd                              │
│  volumeBindingMode: WaitForFirstConsumer                       │
│  reclaimPolicy: Retain                                         │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│  # SSD盘 - 高性能存储                                           │
│  storageClassName: pd-ssd                                       │
│  provisioner: pd.csi.storage.gke.io                          │
│  parameters:                                                   │
│    type: pd-ssd                                                │
│    replication-type: regional-pd                              │
│  volumeBindingMode: WaitForFirstConsumer                       │
│  reclaimPolicy: Retain                                         │
└─────────────────────────────────────────────────────────────────┘

WaitForFirstConsumer 优势：
- 等待 Pod 调度后再创建 PV
- 确保 PV 和 Pod 在同一可用区
- 减少跨区访问延迟
```

---

# 第三部分：部署验证

## 3.1 部署流程

```powershell
# 1. 进入部署目录
cd d:/workspace/github/big-data-docs/rabbitmq/k8s

# 2. 部署顺序
# 命名空间
kubectl apply -f namespace.yaml

# 配置资源
kubectl apply -f storageclass.yaml
kubectl apply -f configmap.yaml
kubectl apply -f secret.yaml

# RBAC 资源
kubectl apply -f service-account.yaml
kubectl apply -f role.yaml

# 网络资源
kubectl apply -f services.yaml

# 核心应用（最后部署）
kubectl apply -f statefulset.yaml
kubectl apply -f pdb.yaml

# 3. 一键部署（简化）
kubectl apply -f namespace.yaml
kubectl apply -f configmap.yaml
kubectl apply -f secret.yaml
kubectl apply -f service-account.yaml
kubectl apply -f role.yaml
kubectl apply -f services.yaml
kubectl apply -f statefulset.yaml
kubectl apply -f pdb.yaml
```

## 3.2 状态检查

```powershell
# 检查命名空间
kubectl get namespace rabbitmq-system

# 检查所有资源
kubectl get all -n rabbitmq-system

# 检查 Pod 状态
kubectl get pods -n rabbitmq-system -o wide

# 检查 PVC
kubectl get pvc -n rabbitmq-system

# 检查 Service
kubectl get svc -n rabbitmq-system

# 查看 Pod 日志
kubectl logs -n rabbitmq-system rabbitmq-server-0 -f

# 查看 Pod 描述
kubectl describe pod -n rabbitmq-system rabbitmq-server-0
```

## 3.3 集群验证

```powershell
# 进入容器
kubectl exec -n rabbitmq-system rabbitmq-server-0 -it -- /bin/bash

# 检查集群状态
rabbitmqctl cluster_status

# 检查用户
rabbitmqctl list_users

# 检查队列
rabbitmqctl list_queues

# 检查插件
rabbitmq-plugins list

# 退出容器
exit

# 端口转发
kubectl port-forward -n rabbitmq-system svc/rabbitmq 15672:15672
# 访问 http://localhost:15672
```

---

## 本章总结

```
核心要点：

1. StatefulSet vs Deployment
   ├── StatefulSet 提供稳定的网络标识和存储
   ├── 适合 RabbitMQ 这类有状态应用
   └── serviceName 必须与 Headless Service 匹配

2. ConfigMap 和 Secret
   ├── rabbitmq.conf: 主配置文件
   ├── enabled_plugins: 插件列表
   └── Erlang Cookie: 集群认证密钥

3. Service 配置
   ├── Headless Service: 集群内部节点发现
   ├── LoadBalancer Service: 外部客户端访问
   └── 多端口配置

4. RBAC
   ├── ServiceAccount: Pod 身份
   ├── Role/ClusterRole: 权限定义
   └── 最小权限原则

5. 高可用保障
   ├── PodDisruptionBudget: 控制并发不可用数
   ├── 健康检查: readiness/liveness/startupProbe
   └── 资源限制: requests/limits

6. 环境差异
   ├── 本地: hostpath StorageClass
   └── GCP: pd.csi.storage.gke.io
```

### 下章预告

下一章我们将深入讲解 **RabbitMQ存储和持久化配置**，包括：
- PersistentVolumeClaim 原理
- 不同存储类型的对比
- 数据备份和恢复策略
- 存储扩容配置
