#!/bin/bash
# RabbitMQ 初始化脚本
# 用于Docker Compose部署

set -e

echo "=============================================="
echo "RabbitMQ Docker Compose 初始化脚本"
echo "=============================================="

# 等待RabbitMQ启动
echo "等待RabbitMQ启动..."
until rabbitmqctl ping > /dev/null 2>&1; do
    echo "等待中..."
    sleep 2
done

echo "RabbitMQ已启动"

# 等待管理插件启用
sleep 5

# 检查管理员用户
if ! rabbitmqctl list_users | grep -q "admin"; then
    echo "创建管理员用户..."
    rabbitmqctl add_user admin admin123
    rabbitmqctl set_user_tags admin administrator
    rabbitmqctl set_permissions -p / admin ".*" ".*" ".*"
    echo "管理员用户创建完成"
else
    echo "管理员用户已存在"
fi

# 导入预定义配置
echo "导入预定义配置..."
if [ -f /etc/rabbitmq/definitions.json ]; then
    rabbitmqadmin import /etc/rabbitmq/definitions.json || echo "配置导入完成"
else
    echo "跳过配置导入（文件不存在）"
fi

# 开启消息追踪（可选）
# rabbitmqctl trace_on

echo "=============================================="
echo "初始化完成!"
echo "=============================================="
echo "管理界面: http://localhost:15672"
echo "用户名: admin"
echo "密码: admin123"
echo "=============================================="
