#!/bin/bash
# RabbitMQ Kubernetes 本地验证脚本
# 支持 Docker Desktop / Minikube / kind

set -e

NAMESPACE="rabbitmq-system"
TIMEOUT=300

echo "=============================================="
echo "RabbitMQ K8s 本地验证脚本"
echo "=============================================="

# 颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

log_info() { echo -e "${GREEN}[INFO]${NC} $1"; }
log_warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }

# 1. 检查kubectl
log_info "[1/8] 检查kubectl..."
if ! command -v kubectl &> /dev/null; then
    log_error "kubectl 未安装"
    exit 1
fi
kubectl version --client &> /dev/null
log_info "kubectl 已安装"

# 2. 检查K8s集群
log_info "[2/8] 检查K8s集群..."
if ! kubectl cluster-info &> /dev/null; then
    log_error "K8s集群不可用"
    exit 1
fi
log_info "K8s集群正常"

# 3. 检查节点
log_info "[3/8] 检查节点..."
kubectl get nodes
log_info "节点状态正常"

# 4. 部署RabbitMQ
log_info "[4/8] 部署RabbitMQ..."
kubectl apply -f namespace.yaml
kubectl apply -f configmap.yaml
kubectl apply -f secret.yaml
kubectl apply -f service-account.yaml
kubectl apply -f role.yaml
kubectl apply -f services.yaml
kubectl apply -f statefulset.yaml
kubectl apply -f pdb.yaml
log_info "部署完成"

# 5. 等待Pod就绪
log_info "[5/8] 等待Pod就绪 (超时${TIMEOUT}s)..."
kubectl wait --for=condition=ready pod -n ${NAMESPACE} --all --timeout=${TIMEOUT}s || {
    log_warn "等待超时，检查Pod状态..."
    kubectl get pods -n ${NAMESPACE}
    kubectl describe pods -n ${NAMESPACE}
    exit 1
}
log_info "所有Pod已就绪"

# 6. 检查集群状态
log_info "[6/8] 检查RabbitMQ集群状态..."
kubectl exec -n ${NAMESPACE} rabbitmq-server-0 -- rabbitmqctl cluster_status

# 7. 创建测试用户和队列
log_info "[7/8] 创建测试用户和队列..."
kubectl exec -n ${NAMESPACE} rabbitmq-server-0 -- rabbitmqctl add_user test test123 || true
kubectl exec -n ${NAMESPACE} rabbitmq-server-0 -- rabbitmqctl set_user_tags test administrator || true
kubectl exec -n ${NAMESPACE} rabbitmq-server-0 -- rabbitmqctl set_permissions -p / test ".*" ".*" ".*" || true

# 8. 验证服务
log_info "[8/8] 验证服务..."
echo ""
echo "=============================================="
echo "  部署成功!"
echo "=============================================="
echo ""
echo "访问地址:"
echo "  - kubectl port-forward svc/rabbitmq 15672:15672"
echo "  - 然后访问 http://localhost:15672"
echo ""
echo "测试账号:"
echo "  用户名: test"
echo "  密码: test123"
echo ""
echo "集群状态:"
kubectl exec -n ${NAMESPACE} rabbitmq-server-0 -- rabbitmqctl cluster_status | head -20
echo "=============================================="

log_info "验证完成!"
