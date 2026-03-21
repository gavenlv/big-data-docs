#!/bin/bash
# RabbitMQ 集群测试脚本

echo "=============================================="
echo "RabbitMQ 3节点集群测试"
echo "=============================================="

# 1. 创建测试Exchange
echo "[1/6] 创建测试Exchange..."
docker exec rabbitmq1 rabbitmqadmin declare exchange --username=admin --password=admin123 name=test-exchange type=direct durable=true

# 2. 创建测试Queue
echo "[2/6] 创建测试Queue..."
docker exec rabbitmq1 rabbitmqadmin declare queue --username=admin --password=admin123 name=test-queue durable=true

# 3. 绑定Queue到Exchange
echo "[3/6] 绑定Queue到Exchange..."
docker exec rabbitmq1 rabbitmqadmin declare binding --username=admin --password=admin123 source=test-exchange destination=test-queue routing_key=test

# 4. 发布测试消息
echo "[4/6] 发布测试消息..."
docker exec rabbitmq1 rabbitmqadmin publish --username=admin --password=admin123 routing_key=test payload="Hello RabbitMQ Cluster!" exchange=test-exchange

# 5. 消费测试消息
echo "[5/6] 消费测试消息..."
docker exec rabbitmq1 rabbitmqadmin get --username=admin --password=admin123 queue=test-queue

# 6. 检查集群状态
echo "[6/6] 检查集群状态..."
docker exec rabbitmq1 rabbitmqctl cluster_status

echo "=============================================="
echo "测试完成!"
echo "=============================================="
echo "访问地址:"
echo "  - Node1管理界面: http://localhost:15672"
echo "  - HAProxy入口:   http://localhost:5675"
echo "=============================================="
