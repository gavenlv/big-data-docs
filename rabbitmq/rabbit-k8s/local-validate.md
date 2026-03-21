# RabbitMQ Kubernetes 本地验证指南

## 前置要求

### 1. 安装 kubectl

```powershell
# 使用 Chocolatey 安装 (Windows)
choco install kubernetes-cli

# 或下载二进制文件
# https://kubernetes.io/docs/tasks/tools/install-kubectl-windows/
```

### 2. 选择本地 Kubernetes 集群

| 工具 | 说明 | 资源占用 | 推荐度 |
|------|------|----------|--------|
| **Docker Desktop** | 内置K8s | 中等 | ⭐⭐⭐⭐⭐ |
| **Minikube** | 独立集群 | 较高 | ⭐⭐⭐⭐ |
| **kind** | Docker容器运行K8s | 较低 | ⭐⭐⭐⭐ |
| **k3d** | Rancher K3s | 最低 | ⭐⭐⭐ |

---

## 方法一：Docker Desktop（推荐）

### 1. 启用 Kubernetes

```powershell
# 1. 安装 Docker Desktop
# https://www.docker.com/products/docker-desktop/

# 2. 打开 Docker Desktop -> Settings -> Kubernetes
# 3. 勾选 "Enable Kubernetes"
# 4. 点击 "Apply & Restart"
```

### 2. 验证安装

```powershell
kubectl version --client
kubectl cluster-info
kubectl get nodes
```

---

## 方法二：Minikube

### 1. 安装 Minikube

```powershell
# 使用 Chocolatey 安装
choco install minikube

# 或下载安装
# https://minikube.sigs.k8s.io/docs/start/
```

### 2. 启动集群

```powershell
# 启动集群（指定资源）
minikube start --cpus=4 --memory=8g --disk-size=50g

# 使用 Docker 驱动
minikube start --driver=docker --cpus=4 --memory=8g
```

### 3. 验证安装

```powershell
minikube status
kubectl get nodes
```

---

## 方法三：kind

### 1. 安装 kind

```powershell
# 使用 Chocolatey 安装
choco install kind

# 或 Go 安装
go install sigs.k8s.io/kind@latest
```

### 2. 创建集群

```powershell
# 创建配置文件
@"
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
- role: control-plane
  extraPortMappings:
  - containerPort: 30072
    hostPort: 15672
    protocol: TCP
"@ | Out-File -FilePath kind-config.yaml

# 创建集群
kind create cluster --name rabbitmq --config kind-config.yaml
```

---

## 验证部署

### 1. 部署 RabbitMQ

```powershell
# 进入K8s部署目录
cd d:/workspace/github/big-data-docs/rabbitmq/k8s

# 部署前先创建必要的目录
mkdir -p ../data

# 部署（按顺序）
kubectl apply -f namespace.yaml
kubectl apply -f configmap.yaml
kubectl apply -f secret.yaml
kubectl apply -f service-account.yaml
kubectl apply -f role.yaml
kubectl apply -f services.yaml
kubectl apply -f statefulset.yaml
kubectl apply -f pdb.yaml

# 一键部署
kubectl apply -f .
```

### 2. 检查部署状态

```powershell
# 查看命名空间
kubectl get namespaces

# 查看 Pod 状态
kubectl get pods -n rabbitmq-system

# 查看服务
kubectl get svc -n rabbitmq-system

# 查看 StatefulSet
kubectl get statefulset -n rabbitmq-system

# 查看 Pod 详细信息
kubectl describe pod -n rabbitmq-system

# 查看 Pod 日志
kubectl logs -n rabbitmq-system rabbitmq-server-0 -f
```

### 3. 等待集群就绪

```powershell
# 等待所有 Pod 就绪
kubectl wait --for=condition=ready pod -n rabbitmq-system --all --timeout=300s

# 或手动等待
Write-Host "等待 Pod 启动..."
for ($i = 0; $i -lt 60; $i++) {
    $status = kubectl get pods -n rabbitmq-system -o jsonpath='{.items[*].status.phase}'
    if ($status -eq "Running Running Running") {
        Write-Host "所有 Pod 已就绪!"
        break
    }
    Write-Host "等待中... ($i/60)"
    Start-Sleep -Seconds 5
}
```

### 4. 验证集群功能

```powershell
# 进入容器检查集群状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status

# 创建测试用户
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl add_user test test123
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl set_user_tags test administrator
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl set_permissions -p / test ".*" ".*" ".*"

# 创建测试队列
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqadmin declare queue name=test durable=true username=test password=test123
```

### 5. 访问管理界面

```powershell
# 端口转发（临时）
kubectl port-forward -n rabbitmq-system svc/rabbitmq 15672:15672

# 或使用 NodePort
# 访问 http://localhost:30072
```

---

## 常见问题排查

### 1. Pod 启动失败

```powershell
# 查看详细错误
kubectl describe pod -n rabbitmq-system rabbitmq-server-0

# 查看日志
kubectl logs -n rabbitmq-system rabbitmq-server-0 --previous
```

### 2. 镜像拉取失败

```powershell
# 设置镜像拉取策略
kubectl patch deployment rabbitmq-server -n rabbitmq-system -p '{"spec":{"template":{"spec":{"containers":[{"name":"rabbitmq","imagePullPolicy":"Always"}]}}}}'

# 或手动拉取镜像
docker pull rabbitmq:3.12-management
```

### 3. 存储问题

```powershell
# 检查 PVC 状态
kubectl get pvc -n rabbitmq-system

# 查看 StorageClass
kubectl get storageclass
```

### 4. 资源不足

```powershell
# 增加资源限制
kubectl patch statefulset rabbitmq-server -n rabbitmq-system -p '{"spec":{"template":{"spec":{"containers":[{"name":"rabbitmq","resources":{"limits":{"cpu":"2","memory":"4Gi"}}}]}}}}'
```

---

## 清理资源

```powershell
# 删除所有资源
kubectl delete -f .

# 或删除整个命名空间
kubectl delete namespace rabbitmq-system

# 删除 kind 集群（如果使用 kind）
kind delete cluster --name rabbitmq
```
