# RabbitMQ网络和服务配置

## 本章导学

**学完本章后，你将能够：**

- 理解RabbitMQ各端口的用途和配置原理
- 掌握Kubernetes Service配置的不同类型
- 学会在不同环境中暴露服务的最佳实践
- 理解网络策略在生产环境中的重要性
- 掌握端口转发和调试技巧

---

# 第一部分：端口配置

## 1.1 RabbitMQ端口体系

### 1.1.1 端口概览

```
RabbitMQ 端口体系：

┌─────────────────────────────────────────────────────────────────┐
│                    RabbitMQ 端口分布                              │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                        端口总览                                   │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │  Port 4369: EPMD (Erlang Port Mapper Daemon)          │    │
│  │  - 节点发现                                             │    │
│  │  - 集群内部通信                                        │    │
│  └─────────────────────────────────────────────────────────┘    │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │  Port 5672: AMQP (默认)                                │    │
│  │  - 客户端连接                                          │    │
│  │  - 生产者和消费者使用                                  │    │
│  └─────────────────────────────────────────────────────────┘    │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │  Port 15672: Management (默认)                         │    │
│  │  - Web 管理界面                                        │    │
│  │  - REST API                                           │    │
│  └─────────────────────────────────────────────────────────┘    │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │  Port 25672: 集群内部通信                               │    │
│  │  - 集群节点间数据传输                                  │    │
│  │  - 消息复制                                            │    │
│  └─────────────────────────────────────────────────────────┘    │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘

端口计算公式：
┌─────────────────────────────────────────────────────────────────┐
│  cluster_port = amqp_port + 20000                               │
│                                                                 │
│  例如: amqp_port=5672 → cluster_port=25672                      │
└─────────────────────────────────────────────────────────────────┘
```

### 1.1.2 各端口详解

```
端口详细说明：

┌─────────────────────────────────────────────────────────────────┐
│  Port 4369 - EPMD                                               │
└─────────────────────────────────────────────────────────────────┘

用途：Erlang Port Mapper Daemon

功能：
- 节点发现
- 端口映射查询
- 集群节点互相发现

访问范围：
- 集群内部必须可达
- 不需要对外暴露

┌─────────────────────────────────────────────────────────────────┐
│  Port 5672 - AMQP                                               │
└─────────────────────────────────────────────────────────────────┘

用途：AMQP 0-9-1 和 AMQP 1.0 协议

功能：
- 消息生产者连接
- 消息消费者连接
- 所有业务流量

访问范围：
- 客户端必须可访问
- 需要 LoadBalancer 或 Ingress

┌─────────────────────────────────────────────────────────────────┐
│  Port 15672 - Management                                        │
└─────────────────────────────────────────────────────────────────┘

用途：Management 插件 HTTP API

功能：
- Web 管理界面
- REST API 调用
- 监控指标查询

访问范围：
- 运维人员必须可访问
- 建议仅内网访问或通过 VPN

┌─────────────────────────────────────────────────────────────────┐
│  Port 25672 - 集群内部通信                                       │
└─────────────────────────────────────────────────────────────────┘

用途：集群节点间内部通信

功能：
- 节点间消息传输
- 集群心跳
- Mnesia 数据同步

访问范围：
- 仅集群内部需要
- 不需要对外暴露

┌─────────────────────────────────────────────────────────────────┐
│  Port 1883, 8883 - MQTT (如启用)                                 │
└─────────────────────────────────────────────────────────────────┘

用途：MQTT 协议支持

┌─────────────────────────────────────────────────────────────────┐
│  Port 61613, 61614 - STOMP (如启用)                              │
└─────────────────────────────────────────────────────────────────┘

用途：STOMP 协议支持
```

---

## 1.2 端口配置

### 1.2.1 rabbitmq.conf 端口配置

```ini
# =============================================================================
# 端口配置
# =============================================================================

# AMQP 端口
# 默认: 5672
listeners.tcp.default = 5672

# AMQPS (TLS) 端口 - 生产环境推荐启用
# 默认: 5671
# listeners.ssl.default = 5671

# Management HTTP 端口
# 默认: 15672
management.tcp.port = 15672

# Management HTTPS 端口 (如启用 TLS)
# management.ssl.port = 15671

# EPMD 端口
# 默认: 4369
distributed_node.external_port = 4369

# 集群内部通信端口范围
# 用于节点间通信
cluster_partition_handling = pause_minority

# 仙子端口计算: amqp_port + 20000 = cluster_port
# 例如: 5672 + 20000 = 25672
```

### 1.2.2 Kubernetes Service 端口映射

```yaml
# StatefulSet 容器端口定义
ports:
  - name: epmd
    containerPort: 4369
    protocol: TCP
  - name: amqp
    containerPort: 5672
    protocol: TCP
  - name: management
    containerPort: 15672
    protocol: TCP
  - name: cluster
    containerPort: 25672
    protocol: TCP
```

---

# 第二部分：Service配置

## 2.1 Service类型选择

### 2.1.1 Service类型对比

```
Kubernetes Service 类型：

┌─────────────────────────────────────────────────────────────────┐
│                    Service 类型对比                               │
└─────────────────────────────────────────────────────────────────┘

┌──────────────────┬──────────────────────────────────────────────┐
│      类型         │                    说明                       │
├──────────────────┼──────────────────────────────────────────────┤
│  ClusterIP       │ 集群内部访问，固定 IP                       │
│  NodePort        │ 通过节点端口外部访问                        │
│  LoadBalancer    │ 云厂商负载均衡器                            │
│  ExternalName    │ 外部服务别名                                │
└──────────────────┴──────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│  RabbitMQ 推荐配置：                                             │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  Headless Service: clusterIP: None (集群内部发现)        │   │
│  │  LoadBalancer Service: 对外访问 AMQP 和 Management       │   │
│  └─────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

### 2.1.2 Headless Service

```
Headless Service 配置：

┌─────────────────────────────────────────────────────────────────┐
│              Headless Service 原理                               │
└─────────────────────────────────────────────────────────────────┘

普通 Service:
┌─────────────────────────────────────────────────────────────────┐
│                                                                 │
│  Service: rabbitmq (ClusterIP: 10.0.0.100)                     │
│                                                                 │
│  Pod-A (IP: 10.1.0.20) ───┐                                    │
│  Pod-B (IP: 10.1.0.21) ───┼── 负载均衡到所有 Pod              │
│  Pod-C (IP: 10.1.0.22) ───┘                                    │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘

Headless Service:
┌─────────────────────────────────────────────────────────────────┐
│                                                                 │
│  Service: rabbitmq-cluster (clusterIP: None)                    │
│                                                                 │
│  DNS 查询: rabbitmq-cluster.rabbitmq-system.svc.cluster.local   │
│                                                                 │
│  返回:                                                          │
│  - rabbitmq-server-0.rabbitmq-cluster... → 10.1.0.20           │
│  - rabbitmq-server-1.rabbitmq-cluster... → 10.1.0.21           │
│  - rabbitmq-server-2.rabbitmq-cluster... → 10.1.0.22           │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘

配置示例：
apiVersion: v1
kind: Service
metadata:
  name: rabbitmq-cluster
  namespace: rabbitmq-system
spec:
  clusterIP: None  # 关键：创建 Headless Service
  
  selector:
    app: rabbitmq
  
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
  
  # 关键：Pod 未就绪时也发布地址
  publishNotReadyAddresses: true
```

### 2.1.3 LoadBalancer Service

```
LoadBalancer Service 配置：

┌─────────────────────────────────────────────────────────────────┐
│              LoadBalancer Service 原理                           │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                        外部客户端                                 │
│                              │                                   │
│                              ▼                                   │
│                    ┌─────────────────┐                         │
│                    │   Cloud Load    │                         │
│                    │   Balancer      │                         │
│                    └────────┬────────┘                         │
│                             │                                   │
│              ┌─────────────┼─────────────┐                     │
│              │             │             │                     │
│              ▼             ▼             ▼                     │
│        ┌─────────┐   ┌─────────┐   ┌─────────┐                │
│        │ Pod A   │   │ Pod B   │   │ Pod C   │                │
│        │ :5672   │   │ :5672   │   │ :5672   │                │
│        └─────────┘   └─────────┘   └─────────┘                │
└─────────────────────────────────────────────────────────────────┘

配置示例 (多端口):
apiVersion: v1
kind: Service
metadata:
  name: rabbitmq
  namespace: rabbitmq-system
spec:
  type: LoadBalancer
  
  selector:
    app: rabbitmq
  
  ports:
    # AMQP 端口
    - name: amqp
      protocol: TCP
      port: 5672          # Service 端口
      targetPort: 5672   # Pod 端口
    
    # Management 端口
    - name: management
      protocol: TCP
      port: 15672
      targetPort: 15672
    
    # EPMD 端口
    - name: epmd
      protocol: TCP
      port: 4369
      targetPort: 4369
    
    # 集群通信
    - name: cluster
      protocol: TCP
      port: 25672
      targetPort: 25672
  
  # 会话亲和性
  sessionAffinity: ClientIP
```

---

## 2.2 多Service架构

### 2.2.1 推荐架构

```
RabbitMQ Kubernetes 多 Service 架构：

┌─────────────────────────────────────────────────────────────────┐
│                    推荐的网络架构                                 │
└─────────────────────────────────────────────────────────────────┘

                    ┌─────────────────────┐
                    │   外部客户端         │
                    │  (生产/消费者)       │
                    └──────────┬──────────┘
                               │
                    ┌──────────┴──────────┐
                    │  LoadBalancer      │
                    │  Service           │
                    │  (rabbitmq)        │
                    └──────────┬──────────┘
                               │
              ┌────────────────┼────────────────┐
              │                │                │
              ▼                ▼                ▼
        ┌─────────┐      ┌─────────┐      ┌─────────┐
        │Pod: srv-0│      │Pod: srv-1│      │Pod: srv-2│
        │  :5672  │      │  :5672  │      │  :5672  │
        │ :15672  │      │ :15672  │      │ :15672  │
        └────┬────┘      └────┬────┘      └────┬────┘
              │                │                │
              └────────────────┼────────────────┘
                               │
                    ┌──────────┴──────────┐
                    │   Headless         │
                    │   Service          │
                    │ (rabbitmq-cluster) │
                    └────────────────────┘

Service 说明：

1. LoadBalancer Service (rabbitmq)
   - 对外暴露 AMQP (5672) 和 Management (15672)
   - 客户端通过此 Service 连接 RabbitMQ
   - 云厂商自动配置负载均衡器

2. Headless Service (rabbitmq-cluster)
   - 集群内部使用
   - DNS 直接解析 Pod IP
   - RabbitMQ 集群节点发现使用
```

### 2.2.2 完整Service配置

```yaml
# services.yaml

# =============================================================================
# Service 1: Headless Service (集群内部通信)
# =============================================================================
apiVersion: v1
kind: Service
metadata:
  name: rabbitmq-cluster
  namespace: rabbitmq-system
  labels:
    app: rabbitmq
spec:
  # Headless Service - clusterIP: None
  clusterIP: None
  
  selector:
    app: rabbitmq
  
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
  
  # 关键：Pod 未就绪也发布地址
  # RabbitMQ 启动需要时间，期间也应该能被其他节点发现
  publishNotReadyAddresses: true

---
# =============================================================================
# Service 2: LoadBalancer Service (外部访问)
# =============================================================================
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
    - name: amqp
      protocol: TCP
      port: 5672
      targetPort: 5672
    
    - name: management
      protocol: TCP
      port: 15672
      targetPort: 15672
    
    - name: epmd
      protocol: TCP
      port: 4369
      targetPort: 4369
    
    - name: cluster
      protocol: TCP
      port: 25672
      targetPort: 25672
  
  sessionAffinity: ClientIP
```

---

## 2.3 本地环境Service配置

### 2.3.1 NodePort配置

```
本地环境 (无 LoadBalancer)：

┌─────────────────────────────────────────────────────────────────┐
│              NodePort 配置                                        │
└─────────────────────────────────────────────────────────────────┘

apiVersion: v1
kind: Service
metadata:
  name: rabbitmq-nodeport
  namespace: rabbitmq-system
spec:
  type: NodePort
  
  selector:
    app: rabbitmq
  
  ports:
    - name: amqp
      protocol: TCP
      port: 5672
      targetPort: 5672
      nodePort: 30072  # 可选：指定节点端口
    
    - name: management
      protocol: TCP
      port: 15672
      targetPort: 15672
      nodePort: 30073

访问方式：
- AMQP: localhost:30072
- Management: localhost:30073
```

### 2.3.2 端口转发配置

```
临时端口转发 (推荐本地开发):

┌─────────────────────────────────────────────────────────────────┐
│              端口转发 vs NodePort                                │
└─────────────────────────────────────────────────────────────────┘

端口转发 (port-forward):
┌─────────────────────────────────────────────────────────────────┐
│  kubectl port-forward svc/rabbitmq 15672:15672                  │
│                                                                 │
│  访问: http://localhost:15672                                  │
│                                                                 │
│  优点:                                                         │
│  - 不需要修改 Service 配置                                     │
│  - 不占用节点端口                                              │
│  - 调试方便                                                    │
└─────────────────────────────────────────────────────────────────┘

NodePort:
┌─────────────────────────────────────────────────────────────────┐
│  适用于集群外部应用需要直接访问的场景                            │
│                                                                 │
│  缺点:                                                         │
│  - 占用节点端口                                                │
│  - 需要节点 IP                                                 │
│  - 不适合生产环境                                              │
└─────────────────────────────────────────────────────────────────┘

常用端口转发命令：

# 转发 Management 界面
kubectl port-forward -n rabbitmq-system svc/rabbitmq 15672:15672

# 转发 AMQP 端口 (用于测试客户端)
kubectl port-forward -n rabbitmq-system svc/rabbitmq 5672:5672

# 转发所有端口
kubectl port-forward -n rabbitmq-system svc/rabbitmq 5672:5672 15672:15672

# 后台运行
kubectl port-forward -n rabbitmq-system svc/rabbitmq 15672:15672 &
```

---

# 第三部分：网络策略

## 3.1 网络策略概述

### 3.1.1 为什么需要网络策略？

```
网络隔离的重要性：

┌─────────────────────────────────────────────────────────────────┐
│              Kubernetes 默认策略：允许所有流量                    │
└─────────────────────────────────────────────────────────────────┘

默认情况：
┌─────────────────────────────────────────────────────────────────┐
│                                                                 │
│  Pod A (前端) ────► Pod B (数据库)                             │
│       │                      │                                  │
│       │                      │                                  │
│       ▼                      ▼                                  │
│  任何应用都能访问    任何应用都能访问                            │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘

问题：
- 如果前端被入侵，攻击者可以访问数据库
- 恶意 Pod 可以访问 RabbitMQ
- 无法控制流量方向

网络策略效果：
┌─────────────────────────────────────────────────────────────────┐
│                                                                 │
│  策略配置后:                                                    │
│                                                                 │
│  Pod A (前端) ────► Pod B (数据库)                             │
│       │                      │                                  │
│       │                      │                                  │
│       ▼                      ▼                                  │
│  只有前端能访问     只有授权的Pod能访问                          │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

### 3.1.2 NetworkPolicy 工作原理

```
NetworkPolicy 工作机制：

┌─────────────────────────────────────────────────────────────────┐
│              NetworkPolicy 选择器                                │
└─────────────────────────────────────────────────────────────────┘

┌──────────────────┬──────────────────────────────────────────────┐
│      字段        │                    说明                        │
├──────────────────┼──────────────────────────────────────────────┤
│  podSelector     │ 选择允许访问的 Pod                             │
│  namespaceSelector│ 选择允许访问的命名空间                        │
│  ipBlock         │ 选择允许访问的 IP 范围                        │
└──────────────────┴──────────────────────────────────────────────┘

组合方式：
- podSelector: 选择同命名空间的特定 Pod
- namespaceSelector + podSelector: 跨命名空间选择
- ipBlock: 限制外部 IP
```

---

## 3.2 RabbitMQ网络策略配置

### 3.2.1 基础网络策略

```
RabbitMQ 网络策略配置：

┌─────────────────────────────────────────────────────────────────┐
│              最小权限网络策略                                     │
└─────────────────────────────────────────────────────────────────┘

允许访问 RabbitMQ 的来源：
1. 同一命名空间中的应用
2. 带有特定标签的应用

apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: rabbitmq-network-policy
  namespace: rabbitmq-system
spec:
  # 应用于 RabbitMQ Pod
  podSelector:
    matchLabels:
      app: rabbitmq
  
  # 入站流量规则
  ingress:
    # 允许从同命名空间访问所有端口
    - from:
        - podSelector: {}
      ports:
        - protocol: TCP
          port: 5672   # AMQP
        - protocol: TCP
          port: 15672  # Management
        - protocol: TCP
          port: 4369   # EPMD
        - protocol: TCP
          port: 25672  # 集群通信
    
    # 允许特定标签的 Pod 访问
    - from:
        - podSelector:
            matchLabels:
              app: rabbitmq-client
      ports:
        - protocol: TCP
          port: 5672
  
  # 出站流量规则 (RabbitMQ 通常不需要访问其他 Pod)
  egress:
    - to:
        - podSelector: {}
```

### 3.2.2 生产环境网络策略

```
生产环境网络策略：

apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: rabbitmq-network-policy-prod
  namespace: rabbitmq-system
spec:
  podSelector:
    matchLabels:
      app: rabbitmq
  
  ingress:
    # 允许从命名空间外部访问 (通过 LoadBalancer)
    - from:
        - namespaceSelector:
            matchLabels:
              name: production
      ports:
        - protocol: TCP
          port: 5672
        - protocol: TCP
          port: 15672
    
    # 允许监控组件访问 (Prometheus)
    - from:
        - podSelector:
            matchLabels:
              app: prometheus
      ports:
        - protocol: TCP
          port: 15672  # Prometheus 抓取 metrics
    
    # 允许同一命名空间的特定应用
    - from:
        - podSelector:
            matchLabels:
              app: rabbitmq-init
      ports:
        - protocol: TCP
          port: 5672
    
    # 允许 EPMD (集群内部)
    - from:
        - podSelector:
            matchLabels:
              app: rabbitmq
      ports:
        - protocol: TCP
          port: 4369
        - protocol: TCP
          port: 25672

  egress:
    # 允许 DNS
    - to:
        - namespaceSelector: {}
          podSelector:
            matchLabels:
              k8s-app: kube-dns
      ports:
        - protocol: UDP
          port: 53
    
    # 允许访问 Kubernetes API (服务发现)
    - to:
        - namespaceSelector: {}
      ports:
        - protocol: TCP
          port: 443
```

---

## 3.3 GCP 网络策略

```
GCP 环境网络策略：

┌─────────────────────────────────────────────────────────────────┐
│              GCP 防火墙规则                                      │
└─────────────────────────────────────────────────────────────────┘

GCP 级别防火墙：
# 允许 LoadBalancer 健康检查
gcloud compute firewall-rules create allow-rabbitmq-health-check \
  --network default \
  --allow tcp:5672,tcp:15672 \
  --source-ranges 130.211.0.0/22,35.191.0.0/16 \
  --target-tags rabbitmq

# 允许管理节点访问
gcloud compute firewall-rules create allow-rabbitmq-admin \
  --network default \
  --allow tcp:5672,tcp:15672 \
  --source-tags admin-workstation
```

---

# 第四部分：网络调试

## 4.1 常用调试命令

### 4.1.1 Service调试

```
Service 调试命令：

1. 检查 Service 状态
kubectl get svc -n rabbitmq-system

2. 查看 Service 详情
kubectl describe svc rabbitmq -n rabbitmq-system

3. 检查端点
kubectl get endpoints rabbitmq -n rabbitmq-system

4. 检查 Service 选择的 Pod
kubectl get pods -n rabbitmq-system -l app=rabbitmq

5. 测试 Service 连通性
# 进入测试 Pod
kubectl run -it --rm debug --image=busybox --restart=Never -- sh

# 在 Pod 内测试
wget -qO- http://rabbitmq:15672  # Service DNS
wget -qO- http://rabbitmq.rabbitmq-system:15672  # FQDN
```

### 4.1.2 Pod网络调试

```
Pod 网络调试：

1. 查看 Pod IP
kubectl get pods -n rabbitmq-system -o wide

2. 进入 Pod 检查网络
kubectl exec -it -n rabbitmq-system rabbitmq-server-0 -- sh

3. 在 Pod 内检查
# 检查端口监听
netstat -tlnp

# 检查 DNS 解析
nslookup rabbitmq-server-0.rabbitmq-cluster.rabbitmq-system

# 测试连通性
telnet rabbitmq-server-1 5672

# 检查 hosts 文件
cat /etc/hosts

4. 跟踪网络连接
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- netstat -an
```

### 4.1.3 DNS调试

```
DNS 调试：

1. 检查 CoreDNS 是否运行
kubectl get pods -n kube-system -l k8s-app=kube-dns

2. 测试 DNS 解析
kubectl exec -it -n rabbitmq-system rabbitmq-server-0 -- nslookup kubernetes.default

3. 测试 RabbitMQ 服务发现
kubectl exec -it -n rabbitmq-system rabbitmq-server-0 -- nslookup rabbitmq-cluster

4. 检查 /etc/resolv.conf
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- cat /etc/resolv.conf

预期输出：
nameserver 10.96.0.10
search rabbitmq-system.svc.cluster.local svc.cluster.local cluster.local
options ndots:5
```

---

## 4.2 常见网络问题

### 4.2.1 Service无法访问

```
问题：无法通过 Service 访问 RabbitMQ

排查步骤：

1. 检查 Service 是否存在
kubectl get svc rabbitmq -n rabbitmq-system

2. 检查 Endpoints 是否有 Pod IP
kubectl get endpoints rabbitmq -n rabbitmq-system

3. 检查 Pod 是否 Running
kubectl get pods -n rabbitmq-system -l app=rabbitmq

4. 检查 Pod 端口监听
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- netstat -tlnp | grep 5672

5. 检查 Pod 标签是否匹配
kubectl get pods -n rabbitmq-system rabbitmq-server-0 --show-labels

解决方案：
┌─────────────────────────────────────────────────────────────────┐
│  常见原因和解决方案：                                             │
│                                                                 │
│  1. Endpoints 为空                                               │
│     → 检查 selector 匹配的标签                                   │
│                                                                 │
│  2. Pod 未就绪                                                   │
│     → 检查 readinessProbe 配置                                   │
│                                                                 │
│  3. 端口不匹配                                                   │
│     → 检查 Service port 和 targetPort                           │
└─────────────────────────────────────────────────────────────────┘
```

### 4.2.2 集群节点发现失败

```
问题：RabbitMQ 集群节点无法相互发现

排查步骤：

1. 检查 DNS 解析
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- nslookup rabbitmq-server-1

2. 检查 EPMD 端口
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- telnet rabbitmq-server-1 4369

3. 检查集群通信端口
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- telnet rabbitmq-server-1 25672

4. 检查 /etc/hosts
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- cat /etc/hosts

解决方案：
┌─────────────────────────────────────────────────────────────────┐
│  本地环境常见问题：                                               │
│                                                                 │
│  Kubernetes 内部 DNS 可能无法解析 Pod hostname                   │
│                                                                 │
│  解决方案：手动配置 /etc/hosts                                   │
│                                                                 │
│  kubectl exec -n rabbitmq-system rabbitmq-server-0 -- sh -c \  │
│    "echo '10.1.0.21 rabbitmq-server-1' >> /etc/hosts"         │
│                                                                 │
│  注意：这是开发环境的临时解决方案                                │
│  生产环境应配置正确的 DNS 或使用 headless service                │
└─────────────────────────────────────────────────────────────────┘
```

---

# 第五部分：Ingress配置

## 5.1 Ingress概念

```
Ingress vs LoadBalancer vs NodePort：

┌─────────────────────────────────────────────────────────────────┐
│                    流量入口对比                                   │
└─────────────────────────────────────────────────────────────────┘

┌──────────────────┬──────────────────────────────────────────────┐
│      类型         │                    说明                       │
├──────────────────┼──────────────────────────────────────────────┤
│  NodePort        │ 占用节点端口，不推荐                        │
│  LoadBalancer    │ 云厂商提供，单端口                          │
│  Ingress         │ 支持多路径、SSL、TLS，适合 HTTP/HTTPS        │
└──────────────────┴──────────────────────────────────────────────┘

RabbitMQ Management 适合用 Ingress：
- 单域名访问 Management 界面
- HTTPS 终止
- 路径重写

AMQP 端口不适合用 Ingress：
- 二进制协议
- 需要持久连接
- 应该使用 LoadBalancer
```

## 5.2 Ingress配置示例

```
RabbitMQ Ingress 配置：

apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: rabbitmq-ingress
  namespace: rabbitmq-system
  annotations:
    # SSL 终止 (需要cert-manager)
    # kubernetes.io/tls-acme: "true"
    nginx.ingress.kubernetes.io/ssl-redirect: "true"
spec:
  ingressClassName: nginx
  
  tls:
    - hosts:
        - rabbitmq.example.com
      secretName: rabbitmq-tls-secret
  
  rules:
    - host: rabbitmq.example.com
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: rabbitmq
                port:
                  number: 15672
```

---

## 本章总结

```
核心要点：

1. 端口配置
   ├── 4369: EPMD (节点发现)
   ├── 5672: AMQP (客户端连接)
   ├── 15672: Management (Web API)
   └── 25672: 集群内部通信

2. Service 配置
   ├── Headless Service: 集群内部发现
   ├── LoadBalancer: 外部 AMQP 访问
   └── NodePort: 本地开发环境

3. 网络策略
   ├── 最小权限原则
   ├── 仅允许必要的入站流量
   └── 使用 podSelector 控制访问

4. 调试技巧
   ├── kubectl get endpoints: 检查 Service 端点
   ├── kubectl port-forward: 临时端口转发
   └── nslookup: DNS 解析测试

5. 环境差异
   ├── 本地: NodePort 或 port-forward
   └── GCP: LoadBalancer + 防火墙规则
```
