# RabbitMQ Kubernetes 本地环境与 GCP 环境部署差异指南

## 概述

本文档详细说明 RabbitMQ 在本地 Kubernetes（Docker Desktop）和 GCP GKE 环境中部署的主要差异，帮助开发者在本地验证后顺利迁移到云端生产环境。

---

## 核心差异对比

| 配置项 | 本地环境 (Docker Desktop) | GCP 环境 (GKE) | 说明 |
|--------|-------------------------|----------------|------|
| **存储类** | `hostpath` | `standard-rwo` 或 `premium-rwo` | 本地使用主机路径，GCP使用网络块存储 |
| **负载均衡** | `LoadBalancer` with `localhost` | Cloud Load Balancing | GCP 自动配置 Cloud LB |
| **Ingress** | 手动端口转发 | Cloud HTTP(S) Load Balancer | GCP 自动管理 SSL 证书 |
| **外部访问** | `localhost:15672` | `<EXTERNAL_IP>:15672` | 访问地址格式不同 |
| **网络策略** | 可选 | 必须配置 | GCP 推荐使用网络策略保护 |
| **ServiceAccount** | 默认配置 | 需要 RBAC 细化 | 生产环境需要更细粒度权限控制 |
| **高可用** | 手动集群配置 | Autopilot 自动扩展 | GKE Autopilot 简化运维 |

---

## 1. 存储类配置差异

### 本地环境 - hostpath

```yaml
# 本地验证用 StorageClass
# 路径: k8s/storageclass.yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: hostpath
  labels:
    app: rabbitmq
provisioner: docker.io/hostpath
volumeBindingMode: Immediate
reclaimPolicy: Delete
```

### GCP 环境 - GCP PD

```yaml
# GCP 生产环境 StorageClass
# 路径: k8s/gcp-storageclass.yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: standard-rwo
  labels:
    app: rabbitmq
provisioner: pd.csi.storage.gke.io
volumeBindingMode: WaitForFirstConsumer  # 等待 Pod 调度后再创建磁盘
reclaimPolicy: Retain  # 生产环境建议使用 Retain 防止数据意外删除
parameters:
  type: pd-standard  # 或 pd-ssd 用于高性能需求
  replication-type: regional-pd  # 区域持久化，防止单区域故障
```

### StatefulSet 存储配置

```yaml
# StatefulSet 中的 volumeClaimTemplates 配置
# 本地和 GCP 通用，只需修改 storageClassName
volumeClaimTemplates:
  - metadata:
      name: data
      labels:
        app: rabbitmq
    spec:
      accessModes: ["ReadWriteOnce"]
      storageClassName: "hostpath"              # 本地环境
      # storageClassName: "standard-rwo"        # GCP 环境
      resources:
        requests:
          storage: 10Gi
```

**原理说明：**
- `WaitForFirstConsumer`：GCP 环境推荐使用，等待 Pod 调度到特定节点后再创建 PersistentVolume，避免跨区域存储访问
- `reclaimPolicy: Retain`：生产环境使用 Retain，防止误删导致数据丢失
- `regional-pd`：GCP 区域持久化盘，自动在多个可用区复制数据

---

## 2. 服务配置差异

### 本地环境 - services.yaml

```yaml
# RabbitMQ 服务配置
# 路径: k8s/services.yaml
apiVersion: v1
kind: Service
metadata:
  name: rabbitmq
  namespace: rabbitmq-system
  labels:
    app: rabbitmq
spec:
  type: LoadBalancer  # 本地环境会映射到 localhost
  selector:
    app: rabbitmq
  ports:
    - name: amqp
      port: 5672
      targetPort: 5672
      protocol: TCP
    - name: management
      port: 15672
      targetPort: 15672
      protocol: TCP
    - name: prometheus
      port: 15692
      targetPort: 15692
      protocol: TCP
```

### GCP 环境 - services-gcp.yaml

```yaml
# GCP 环境服务配置
# 路径: k8s/services-gcp.yaml
apiVersion: v1
kind: Service
metadata:
  name: rabbitmq
  namespace: rabbitmq-system
  labels:
    app: rabbitmq
  annotations:
    # GCP Cloud Load Balancer 健康检查配置
    cloud.google.com/l4-rbs: '{"protocol":"TCP","port":5672}'
    # 启用 Google Cloud Armor（可选，用于 DDoS 防护）
    networking.gke.io/load-balancer-type: "External"
spec:
  type: LoadBalancer
  selector:
    app: rabbitmq
  ports:
    - name: amqp
      port: 5672
      targetPort: 5672
      protocol: TCP
    - name: management
      port: 15672
      targetPort: 15672
      protocol: TCP
    - name: prometheus
      port: 15692
      targetPort: 15692
      protocol: TCP
  # GCP 环境建议添加外部流量策略
  externalTrafficPolicy: Cluster  # 或 Local（保持源 IP）
  healthCheck:
    port: 15672
    path: /api/overview
```

### 集群内部发现服务

```yaml
# Headless Service - 用于 RabbitMQ 集群节点发现
# 本地和 GCP 通用
apiVersion: v1
kind: Service
metadata:
  name: rabbitmq-cluster
  namespace: rabbitmq-system
  labels:
    app: rabbitmq
spec:
  clusterIP: None  # Headless Service 的关键配置
  selector:
    app: rabbitmq
  ports:
    - name: epmd
      port: 4369
      targetPort: 4369
    - name: cluster
      port: 25672
      targetPort: 25672
```

**原理说明：**
- `clusterIP: None`：创建 Headless Service，Pod 直接通过 DNS 相互发现
- `externalTrafficPolicy: Local`：GCP 生产环境建议使用，保持源 IP 但可能分布不均
- Headless Service：集群内部通信使用，每个 Pod 有独立 DNS：`rabbitmq-server-0.rabbitmq-cluster.rabbitmq-system.svc.cluster.local`

---

## 3. Ingress 配置差异

### 本地环境 - 端口转发

```powershell
# 本地验证使用 kubectl port-forward
kubectl port-forward -n rabbitmq-system svc/rabbitmq 15672:15672

# 或使用 NodePort（修改 services.yaml）
# 将 type: LoadBalancer 改为 type: NodePort
```

### GCP 环境 - Ingress 配置

```yaml
# GCP 环境 Ingress 配置
# 路径: k8s/ingress-gcp.yaml
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: rabbitmq-ingress
  namespace: rabbitmq-system
  labels:
    app: rabbitmq
  annotations:
    # GCP Load Balancer 配置
    kubernetes.io/ingress.class: "gce"
    # 启用 HTTPS（需要提前配置 SSL 证书）
    networking.gke.io/managed-certificates: "rabbitmq-cert"
    # 强制重定向到 HTTPS
    kubernetes.io/ingress.allow-http: "false"
    # 连接超时配置
    cloud.google.com/backend-config: '{"default": "rabbitmq-backend"}'
spec:
  rules:
    - host: rabbitmq.example.com  # 替换为您的域名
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

### GCP 后端配置

```yaml
# GCP 后端服务配置
# 路径: k8s/backendconfig.yaml
apiVersion: cloud.google.com/v1
kind: BackendConfig
metadata:
  name: rabbitmq-backend
  namespace: rabbitmq-system
spec:
  healthCheck:
    checkIntervalSec: 10
    timeoutSec: 5
    healthyThreshold: 2
    unhealthyThreshold: 3
    type: HTTP
    requestPath: /api/overview
    port: 15672
```

**原理说明：**
- GCP Managed Certificate：自动管理和更新 SSL 证书
- BackendConfig：定义 Google Cloud Load Balancer 的健康检查参数
- 域名解析：需要将域名 DNS 指向 GCP Load Balancer 的 IP

---

## 4. 网络策略差异

### 本地环境 - 可选

```yaml
# 本地开发环境可以省略网络策略
# 但建议在生产前测试时启用
# 路径: k8s/networkpolicy-optional.yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: rabbitmq-network-policy
  namespace: rabbitmq-system
spec:
  podSelector:
    matchLabels:
      app: rabbitmq
  policyTypes:
    - Ingress
    - Egress
  ingress:
    # 允许来自同一命名空间和其他命名空间的访问
    - from:
        - namespaceSelector: {}
      ports:
        - protocol: TCP
          port: 5672
        - protocol: TCP
          port: 15672
        - protocol: TCP
          port: 4369
        - protocol: TCP
          port: 25672
  egress:
    # 允许 DNS 和必要的出站流量
    - to:
        - namespaceSelector: {}
      ports:
        - protocol: UDP
          port: 53  # DNS
```

### GCP 环境 - 必需

```yaml
# GCP 生产环境网络策略（必需）
# 路径: k8s/networkpolicy-gcp.yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: rabbitmq-network-policy
  namespace: rabbitmq-system
spec:
  podSelector:
    matchLabels:
      app: rabbitmq
  policyTypes:
    - Ingress
    - Egress
  ingress:
    # 限制只有特定命名空间的 Pod 可以访问
    - from:
        - namespaceSelector:
            matchLabels:
              name: production
        - namespaceSelector:
            matchLabels:
              name: messaging
      ports:
        - protocol: TCP
          port: 5672
        - protocol: TCP
          port: 15672
    # 允许健康检查
    - from:
        - namespaceSelector: {}
          podSelector:
            matchLabels:
              component: load-balancer
      ports:
        - protocol: TCP
          port: 15672
  egress:
    # 限制出站流量，防止数据泄露
    - to:
        - namespaceSelector:
            matchLabels:
              name: kube-system
      ports:
        - protocol: UDP
          port: 53
    # 允许 NTP 时间同步
    - to:
        - namespaceSelector: {}
      ports:
        - protocol: UDP
          port: 123
```

**原理说明：**
- 最小权限原则：Ingress/Egress 规则限制最小必需访问
- Namespace 隔离：通过 namespaceSelector 限制跨命名空间访问
- 健康检查豁免：确保 Load Balancer 健康检查能正常探测

---

## 5. 资源配额差异

### 本地环境 - 宽松配置

```yaml
# StatefulSet 资源限制（本地验证用）
# 路径: k8s/statefulset.yaml (片段)
resources:
  requests:
    cpu: 250m
    memory: 512Mi
  limits:
    cpu: 1000m
    memory: 2Gi
```

### GCP 环境 - 生产配置

```yaml
# GCP 生产环境资源配置
# 路径: k8s/statefulset-gcp.yaml (片段)
resources:
  requests:
    cpu: 500m
    memory: 1Gi
  limits:
    cpu: 2000m
    memory: 4Gi
```

### Pod 中断预算 (PDB)

```yaml
# 确保高可用时至少有一个 Pod 可用
# 本地和 GCP 通用
# 路径: k8s/pdb.yaml
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: rabbitmq-pdb
  namespace: rabbitmq-system
spec:
  minAvailable: 2  # 至少保持 2 个 Pod 可用
  selector:
    matchLabels:
      app: rabbitmq
```

**原理说明：**
- `requests`：调度依据，确保 Pod 调度到足够资源的节点
- `limits`：限制最大使用，防止单一 Pod 耗尽资源
- PDB `minAvailable`：滚动更新或节点维护时保持服务可用

---

## 6. Secret 管理差异

### 本地环境 - 文件挂载

```yaml
# Secret 直接挂载（本地验证用）
# 路径: k8s/secret.yaml
apiVersion: v1
kind: Secret
metadata:
  name: rabbitmq-secret
  namespace: rabbitmq-system
type: Opaque
stringData:
  RABBITMQ_DEFAULT_USER: admin
  RABBITMQ_DEFAULT_PASS: admin123
```

### GCP 环境 - Secret Manager

```yaml
# GCP 生产环境使用 Secret Manager
# 路径: k8s/secret-gcp.yaml
apiVersion: v1
kind: Secret
metadata:
  name: rabbitmq-secret
  namespace: rabbitmq-system
type: Opaque
stringData:
  # 使用 GCP Secret Manager 引用（需要配置 GCP 插件）
  RABBITMQ_DEFAULT_USER: "sm://rabbitmq-default-user"
  RABBITMQ_DEFAULT_PASS: "sm://rabbitmq-default-pass"
```

### GCP Secret Manager 配置

```yaml
# 使用 External Secrets Operator 管理 GCP Secret Manager
# 路径: k8s/externalsecret.yaml
apiVersion: external-secrets.io/v1beta1
kind: ExternalSecret
metadata:
  name: rabbitmq-external-secret
  namespace: rabbitmq-system
spec:
  refreshInterval: 1h
  secretStoreRef:
    name: gcp-secretstore
    kind: ClusterSecretStore
  target:
    name: rabbitmq-secret
    creationPolicy: Owner
  data:
    - secretKey: RABBITMQ_DEFAULT_USER
      remoteRef:
        key: rabbitmq-default-user
    - secretKey: RABBITMQ_DEFAULT_PASS
      remoteRef:
        key: rabbitmq-default-pass
```

**原理说明：**
- Secret Manager：云端集中管理敏感信息，支持版本管理、访问审计
- External Secrets Operator：自动将云端 Secret 同步到 Kubernetes Secret
- 最小权限：生产环境应使用 IAM 服务账号而非直接挂载

---

## 7. 高可用配置差异

### 本地环境 - 手动集群

```powershell
# 本地需要手动执行集群加入命令
# 步骤 1：配置 hosts 文件（解决 DNS 解析）
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- sh -c "echo '10.1.0.22 rabbitmq-server-1' >> /etc/hosts"
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- sh -c "echo '10.1.0.21 rabbitmq-server-2' >> /etc/hosts"

# 步骤 2：手动加入集群
kubectl exec -n rabbitmq-system rabbitmq-server-1 -- rabbitmqctl stop_app
kubectl exec -n rabbitmq-system rabbitmq-server-1 -- rabbitmqctl reset
kubectl exec -n rabbitmq-system rabbitmq-server-1 -- rabbitmqctl join_cluster rabbit@rabbitmq-server-0
kubectl exec -n rabbitmq-system rabbitmq-server-1 -- rabbitmqctl start_app

# 步骤 3：验证集群状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status
```

### GCP 环境 - 自动发现

```yaml
# GCP 环境使用 Kubernetes API 进行服务发现
# StatefulSet 配置（使用 pod management policy）
# 路径: k8s/statefulset-gcp.yaml (片段)
spec:
  serviceName: rabbitmq-cluster  # Headless Service 名称
  podManagementPolicy: Parallel  # 并行启动所有 Pod
  # 注意：GCP 环境通常不需要手动 join_cluster
  # RabbitMQ 会自动发现同集群的节点

# 集群分区处理策略
# rabbitmq.conf 配置
cluster_partition_handling = pause_minority
# 解释：当发生网络分区时，失去多数派节点的 Pod 会自动暂停
# 等待网络恢复后自动恢复，避免脑裂
```

---

## 8. 部署清单对比

### 本地部署清单

```powershell
# 部署顺序
1. namespace.yaml       # 创建命名空间
2. storageclass.yaml    # 创建存储类（可选，本地可能已有 default）
3. configmap.yaml       # RabbitMQ 配置
4. secret.yaml          # 凭据配置
5. service-account.yaml # 服务账号
6. role.yaml            # RBAC 角色
7. services.yaml        # 服务发现
8. statefulset.yaml     # 核心部署
9. pdb.yaml             # 中断预算（可选）
```

### GCP 部署清单

```powershell
# GCP 额外步骤和差异
1. namespace.yaml              # 创建命名空间
2. gcp-storageclass.yaml       # GCP 存储类（使用 pd.csi.storage.gke.io）
3. configmap.yaml              # RabbitMQ 配置（无需修改）
4. secret.yaml                  # 凭据配置
5. gcp-secretmanager.yaml      # GCP Secret Manager 配置（可选）
6. service-account.yaml         # 服务账号（需要绑定 GCP SA）
7. role.yaml                   # RBAC 角色（更细粒度）
8. services-gcp.yaml           # GCP 服务配置（含注解）
9. backendconfig.yaml          # GCP 后端配置
10. networkpolicy-gcp.yaml      # 网络策略
11. ingress-gcp.yaml            # Ingress 配置
12. statefulset-gcp.yaml        # 核心部署
13. pdb.yaml                    # 中断预算
```

---

## 9. 验证脚本对比

### 本地验证

```powershell
# 本地验证脚本
# 路径: k8s/scripts/validate-local.sh
#!/bin/bash

echo "=== RabbitMQ 本地验证 ==="

# 1. 检查 Pod 状态
echo "检查 Pod 状态..."
kubectl get pods -n rabbitmq-system

# 2. 查看集群状态
echo "查看集群状态..."
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status

# 3. 端口转发
echo "启动端口转发..."
kubectl port-forward -n rabbitmq-system svc/rabbitmq 15672:15672 &

# 4. 验证管理界面
echo "验证管理界面..."
curl -u admin:admin123 http://localhost:15672/api/overview

# 5. 创建测试队列
echo "创建测试队列..."
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqadmin declare queue name=test durable=true
```

### GCP 验证

```powershell
# GCP 验证脚本
# 路径: k8s/scripts/validate-gcp.sh
#!/bin/bash

echo "=== RabbitMQ GCP 环境验证 ==="

# 1. 检查外部 IP
echo "获取外部 IP..."
EXTERNAL_IP=$(kubectl get svc -n rabbitmq-system rabbitmq -o jsonpath='{.status.loadBalancer.ingress[0].ip}')
echo "RabbitMQ 访问地址: http://$EXTERNAL_IP:15672"

# 2. 检查 Pod 状态
echo "检查 Pod 状态..."
kubectl get pods -n rabbitmq-system

# 3. 查看集群状态
echo "查看集群状态..."
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status

# 4. 验证管理界面
echo "验证管理界面..."
curl -u admin:admin123 http://$EXTERNAL_IP:15672/api/overview

# 5. 健康检查
echo "检查健康状态..."
kubectl get pods -n rabbitmq-system -o wide --watch

# 6. 查看日志
echo "查看日志..."
kubectl logs -n rabbitmq-system rabbitmq-server-0 --tail=50 -f
```

---

## 10. 快速迁移指南

### 从本地迁移到 GCP

```powershell
# 1. 备份本地数据（重要！）
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl stop_app
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl backup_definitions /tmp/definitions.json
kubectl cp rabbitmq-system/rabbitmq-server-0:/tmp/definitions.json ./definitions.json

# 2. 导出 Secret（使用 GCP Secret Manager）
# 创建 GCP Secret
echo -n "admin" | gcloud secrets create rabbitmq-default-user --data-file=-
echo -n "admin123" | gcloud secrets create rabbitmq-default-pass --data-file=-

# 3. 部署到 GCP
kubectl apply -f namespace.yaml
kubectl apply -f gcp-storageclass.yaml
kubectl apply -f configmap.yaml
kubectl apply -f services-gcp.yaml
kubectl apply -f ingress-gcp.yaml
kubectl apply -f statefulset-gcp.yaml
kubectl apply -f pdb.yaml

# 4. 验证集群状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status

# 5. 导入定义
kubectl cp definitions.json rabbitmq-system/rabbitmq-server-0:/tmp/definitions.json
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqadmin import /tmp/definitions.json
```

---

## 总结

| 阶段 | 本地验证重点 | GCP 部署重点 |
|------|-------------|--------------|
| **存储** | hostpath StorageClass | regional-pd + WaitForFirstConsumer |
| **网络** | port-forward 访问 | Cloud Load Balancer + Ingress |
| **安全** | 可选 NetworkPolicy | 必须 NetworkPolicy + Secret Manager |
| **配置** | 单一 configmap | 多环境配置分离 |
| **运维** | 手动集群操作 | 自动发现 + PDB 高可用 |

**核心原则：**
1. 本地验证完成后，GCP 部署主要修改存储类和服务配置
2. 生产环境必须启用网络策略和 Secret Manager
3. 使用 External Secrets Operator 统一管理敏感信息
4. 验证脚本和部署清单应分离，便于多环境管理
