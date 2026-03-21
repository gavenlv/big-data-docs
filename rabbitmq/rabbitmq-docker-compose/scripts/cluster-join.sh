#!/bin/bash
# RabbitMQ 集群加入脚本
# 用于Docker Compose集群部署

set -e

TARGET_NODE=${1:-rabbit@rmq1}
CURRENT_NODE=$(hostname)

echo "=============================================="
echo "RabbitMQ 集群加入脚本"
echo "当前节点: $CURRENT_NODE"
echo "目标节点: $TARGET_NODE"
echo "=============================================="

# 停止Erlang应用
echo "停止Erlang应用..."
rabbitmqctl stop_app

# 重置节点
echo "重置节点..."
rabbitmqctl reset

# 加入集群
echo "加入集群: $TARGET_NODE"
rabbitmqctl join_cluster $TARGET_NODE

# 启动Erlang应用
echo "启动Erlang应用..."
rabbitmqctl start_app

# 等待启动完成
sleep 5

# 验证集群状态
echo "=============================================="
echo "集群状态:"
rabbitmqctl cluster_status
echo "=============================================="

echo "节点 $CURRENT_NODE 已成功加入集群!"
