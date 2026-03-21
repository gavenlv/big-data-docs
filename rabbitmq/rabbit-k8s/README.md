# RabbitMQ Kubernetes 部署

## 目录说明

```
k8s/
├── namespace.yaml              # 命名空间
├── configmap.yaml             # 配置
├── secret.yaml                # 密钥
├── service-account.yaml       # 服务账号
├── role.yaml                  # RBAC角色
├── role-binding.yaml          # RBAC绑定
├── services.yaml              # 服务
├── statefulset.yaml           # 有状态集群
├── pdb.yaml                   # Pod中断预算
├── ingress.yaml               # Ingress配置
├── pvc.yaml                   # 持久卷声明
├── storageclass.yaml          # 存储类
├── prometheus/                # 监控配置
│   ├── service-monitor.yaml
│   └── grafana-dashboard.yaml
└── README.md                  # 本文件
```

## 快速部署

### 1. 前置要求

- Kubernetes 1.19+
- kubectl 已配置
- 存储类已创建（可选）

### 2. 部署步骤

```bash
# 进入K8s部署目录
cd d:/workspace/github/big-data-docs/rabbitmq/k8s

# 1. 创建命名空间
kubectl apply -f namespace.yaml

# 2. 创建存储类（如果需要）
kubectl apply -f storageclass.yaml

# 3. 创建配置和密钥
kubectl apply -f configmap.yaml
kubectl apply -f secret.yaml

# 4. 创建RBAC
kubectl apply -f service-account.yaml
kubectl apply -f role.yaml
kubectl apply -f role-binding.yaml

# 5. 部署RabbitMQ集群
kubectl apply -f services.yaml
kubectl apply -f statefulset.yaml
kubectl apply -f pdb.yaml

# 6. 部署Ingress（可选）
kubectl apply -f ingress.yaml

# 7. 部署监控（可选）
kubectl apply -f prometheus/
```

### 3. 验证部署

```bash
# 查看Pod状态
kubectl get pods -n rabbitmq-system

# 查看服务
kubectl get svc -n rabbitmq-system

# 查看集群状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status

# 查看Pod日志
kubectl logs -n rabbitmq-system rabbitmq-server-0 -f
```

## 部署详情

### 节点信息

| 节点 | Pod名称 | AMQP端口 | 管理界面 |
|------|---------|----------|----------|
| node-0 | rabbitmq-server-0 | 5672 | 15672 |
| node-1 | rabbitmq-server-1 | 5672 | 15672 |
| node-2 | rabbitmq-server-2 | 5672 | 15672 |

### 服务端口

| 服务 | 端口 | 说明 |
|------|------|------|
| rabbitmq | 5672 | AMQP |
| rabbitmq-management | 15672 | 管理界面 |
| rabbitmq-stream | 5552 | Stream协议 |
| rabbitmq-epmd | 4369 | 节点发现 |
| rabbitmq-cluster | 25672 | 集群通信 |

## 扩缩容

```bash
# 扩容到5节点
kubectl scale statefulset rabbitmq-server -n rabbitmq-system --replicas=5

# 缩容到3节点（谨慎操作）
kubectl scale statefulset rabbitmq-server -n rabbitmq-system --replicas=3
```

## 卸载

```bash
# 删除所有资源
kubectl delete -f .

# 删除命名空间
kubectl delete namespace rabbitmq-system

# 删除持久卷（如果有）
kubectl delete pvc -n rabbitmq-system --all
```
