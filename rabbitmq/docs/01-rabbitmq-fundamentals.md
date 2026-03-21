# RabbitMQ基础和核心原理

## 本章导学

**这不是一本入门手册。**

市面上99%的RabbitMQ教程都在告诉你"怎么用"——写什么命令、配置什么参数。但如果你不知道"为什么"，你永远只能照猫画虎，遇到实际问题就束手无策。

**学完本章后，你将能够：**

- 从**底层原理**理解RabbitMQ的架构设计
- 从**协议层面**理解消息的路由机制
- 从**数据结构**理解Exchange、Queue、Binding的关系
- 从**集群视角**理解高可用和分布式
- 从**安全角度**理解认证和权限控制

---

# 第一部分：RabbitMQ核心概念

## 1.1 为什么需要消息队列？

### 1.1.1 传统同步调用的困境

```
同步调用的问题：

┌─────────────────────────────────────────────────────────────────┐
│  场景：用户下单后，需要发送短信通知                     │
└─────────────────────────────────────────────────────────────────┘

传统同步方式：

┌─────────────┐         ┌─────────────┐         ┌─────────────┐
│   订单服务   │ ──────> │   短信服务   │         │             │
└─────────────┘         └─────────────┘         │   数据库     │
                                              │             │
                                              └─────────────┘

问题分析：

1. 强耦合
   ├── 订单服务必须知道短信服务的存在
   ├── 短信服务不可用时，订单服务也失败
   └── 修改短信服务会影响订单服务

2. 扩展性差
   ├── 无法独立扩展短信服务
   ├── 无法动态添加新的通知方式
   └── 难以实现异步处理

3. 性能瓶颈
   ├── 短信发送是阻塞操作
   ├── 用户需要等待短信发送完成
   └── 无法应对突发流量

4. 容错性差
   ├── 短信服务故障导致整个下单失败
   ├── 无法保证消息送达
   └── 难以实现重试机制

┌─────────────────────────────────────────────────────────────────┐
│  解决方案：引入消息队列                               │
└─────────────────────────────────────────────────────────────────┘
```

### 1.1.2 消息队列的优势

```
消息队列的优势：

┌─────────────┐         ┌─────────────┐         ┌─────────────┐
│   订单服务   │ ──────> │   消息队列   │ ──────> │   短信服务   │
└─────────────┘         └─────────────┘         └─────────────┘
                              │
                              ▼
                        ┌─────────────┐
                        │   数据库     │
                        └─────────────┘

优势分析：

1. 解耦
   ├── 订单服务只需关注下单逻辑
   ├── 订单服务只需将消息发送到队列
   ├── 短信服务独立运行，按需消费
   └── 新增通知方式只需新增消费者

2. 异步
   ├── 订单服务立即返回
   ├── 短信发送异步进行
   ├── 用户无需等待短信发送完成
   └── 提升系统响应速度

3. 削峰
   ├── 突发流量先进入队列
   ├── 短信服务按能力消费
   ├── 保护后端服务不被冲垮
   └── 避免数据库连接耗尽

4. 容错
   ├── 消息持久化到磁盘
   ├── 队列服务高可用
   ├── 消费失败可重试
   └── 保证消息不丢失
```

---

## 1.2 RabbitMQ是什么？

### 1.2.1 AMQP协议

```
AMQP (Advanced Message Queuing Protocol)：

┌─────────────────────────────────────────────────────────────────┐
│  AMQP协议栈                                              │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                    Application Layer                     │
│                    (消息生产和消费)                     │
├─────────────────────────────────────────────────────────────────┤
│                    Exchange Type Layer                  │
│         (Direct/Fanout/Topic/Headers)             │
├─────────────────────────────────────────────────────────────────┤
│                    Queue Layer                          │
│              (消息存储和排队)                     │
├─────────────────────────────────────────────────────────────────┤
│                    Transport Layer                       │
│              (TCP/TLS连接管理)                     │
└─────────────────────────────────────────────────────────────────┘

AMQP特点：

1. 开放性
   ├── 开放协议，任何厂商都可以实现
   ├── 避免了供应商锁定
   └── 促进生态系统发展

2. 跨语言
   ├── 支持多种编程语言
   ├── 提供各语言客户端库
   └── 便于异构系统集成

3. 可靠性
   ├── 支持消息持久化
   ├── 支持消息确认
   ├── 支持事务
   └── 企业级可靠性

4. 灵活性
   ├── 多种交换机类型
   ├── 灵活的路由规则
   ├── 支持复杂拓扑结构
   └── 可扩展的插件系统
```

### 1.2.2 RabbitMQ架构

```
RabbitMQ核心架构：

┌─────────────────────────────────────────────────────────────────┐
│                      RabbitMQ架构图                     │
└─────────────────────────────────────────────────────────────────┘

                            ┌─────────────────┐
                            │   Applications  │
                            │  (生产者/消费者)  │
                            └────────┬────────┘
                                     │
                                     ▼
┌─────────────────────────────────────────────────────────────────┐
│                        RabbitMQ Server                         │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │                      Exchange                           │   │
│  │  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐ │   │
│  │  │ Direct  │  │  Fanout │  │  Topic  │  │ Headers │ │   │
│  │  └────┬────┘  └────┬────┘  └────┬────┘  └────┬────┘ │   │
│  └───────┼────────────┼────────────┼────────────┼──────┘   │
│          │            │            │            │            │
│          └────────────┴─────┬──────┴────────────┘            │
│                             │                                 │
│                             ▼                                 │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │                        Queue                            │   │
│  │  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐ │   │
│  │  │ Queue 1 │  │ Queue 2 │  │ Queue 3 │  │ Queue N │ │   │
│  │  └─────────┘  └─────────┘  └─────────┘  └─────────┘ │   │
│  └─────────────────────────────────────────────────────────┘   │
│                             │                                 │
│                             ▼                                 │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │                      Binding                             │   │
│  │         (Exchange与Queue的绑定关系)              │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                               │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │                      Mnesia                              │   │
│  │         (元数据存储/集群管理/配置)              │   │
│  └─────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
                                     │
                                     ▼
                        ┌─────────────────┐
                        │      EPMD       │
                        │ (Erlang Port    │
                        │  Mapper Daemon) │
                        └─────────────────┘
```

### 1.2.3 核心组件详解

```
RabbitMQ核心组件：

┌─────────────────────────────────────────────────────────────────┐
│                    Producer (生产者)                     │
└─────────────────────────────────────────────────────────────────┘

职责：
- 创建消息
- 将消息发送到Exchange
- 不关心消息如何路由到Queue

消息结构：
┌─────────────────────────────────────────────────────────────────┐
│  AMQP Message                                              │
├─────────────────────────────────────────────────────────────────┤
│  Properties:                                                │
│  ├── content_type: 消息内容类型 (如 application/json)     │
│  ├── delivery_mode: 持久化模式 (1=非持久, 2=持久)        │
│  ├── priority: 消息优先级 (0-9)                          │
│  ├── correlation_id: 关联ID，用于请求/响应模式           │
│  ├── reply_to: 回复队列                                    │
│  ├── expiration: 消息过期时间                              │
│  └── headers: 自定义Headers                                │
├─────────────────────────────────────────────────────────────────┤
│  Body:                                                       │
│  └── 消息内容 (字节数组)                                     │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                    Exchange (交换机)                     │
└─────────────────────────────────────────────────────────────────┘

职责：
- 接收生产者消息
- 根据规则路由消息到Queue
- 是消息路由的决策者

类型：
┌────────────┬────────────────────────────────────────────────┐
│   Type     │                Routing Rule                   │
├────────────┼────────────────────────────────────────────────┤
│  Direct    │ 完全匹配 routing_key                          │
│  Fanout    │ 广播到所有绑定的Queue                         │
│  Topic     │ 通配符匹配 routing_key                         │
│  Headers   │ 根据Headers属性匹配                           │
└────────────┴────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                    Queue (队列)                            │
└─────────────────────────────────────────────────────────────────┘

职责：
- 存储消息
- 按先进先出顺序保存消息
- 将消息传递给消费者

特性：
- 消息持久化 (durable)
- 独占模式 (exclusive)
- 自动删除 (auto_delete)
- 消息 TTL
- 队列长度限制

┌─────────────────────────────────────────────────────────────────┐
│                    Binding (绑定)                          │
└─────────────────────────────────────────────────────────────────┘

职责：
- 定义Exchange和Queue之间的关系
- 指定路由规则
- 可包含绑定参数 (如 routing_key pattern)

关系图：
Exchange ──binding规则──> Queue
         └────routing_key────┘
```

---

## 1.3 Exchange详解

### 1.3.1 Direct Exchange

```
Direct Exchange - 点对点路由：

┌─────────────────────────────────────────────────────────────────┐
│  Direct Exchange 原理                                   │
└─────────────────────────────────────────────────────────────────┘

                    ┌──────────────┐
                    │   Exchange   │
                    │    (direct)   │
                    └──────┬───────┘
                           │
              routing_key="order.created"
                           │
              ┌────────────┼────────────┐
              │            │            │
              ▼            ▼            ▼
        ┌──────────┐ ┌──────────┐ ┌──────────┐
        │ Queue A  │ │ Queue B  │ │ Queue C  │
        │ (order)  │ │ (email)  │ │ (sms)    │
        └──────────┘ └──────────┘ └──────────┘

特点：
- 完全匹配 routing_key
- 一个Exchange可以绑定多个Queue
- 同一个routing_key可以绑定到多个Queue

示例配置：
# 声明Exchange
rabbitmqctl declare exchange direct_order direct {"durable":true}

# 绑定Queue到Exchange
rabbitmqctl bind queue order_queue direct_order --routing_key order.created
rabbitmqctl bind queue email_queue direct_order --routing_key order.created
rabbitmqctl bind queue sms_queue direct_order --routing_key order.created

使用场景：
- 精确路由到特定队列
- 实现点对点消息传递
- 多租户场景隔离
```

### 1.3.2 Fanout Exchange

```
Fanout Exchange - 广播模式：

┌─────────────────────────────────────────────────────────────────┐
│  Fanout Exchange 原理                                    │
└─────────────────────────────────────────────────────────────────┘

                    ┌──────────────┐
                    │   Exchange   │
                    │   (fanout)   │
                    └──────┬───────┘
                           │
                           │ (忽略routing_key)
                           │
              ┌────────────┼────────────┐
              │            │            │
              ▼            ▼            ▼
        ┌──────────┐ ┌──────────┐ ┌──────────┐
        │ Queue A  │ │ Queue B  │ │ Queue C  │
        │(日志记录) │ │(监控告警) │ │(数据同步) │
        └──────────┘ └──────────┘ └──────────┘

特点：
- 忽略 routing_key
- 消息广播到所有绑定的Queue
- 每个Consumer都会收到消息副本

示例配置：
# 声明Exchange
rabbitmqctl declare exchange events fanout {"durable":true}

# 绑定Queue到Exchange
rabbitmqctl bind queue log_queue events fanout
rabbitmqctl bind queue monitor_queue events fanout
rabbitmqctl bind queue sync_queue events fanout

使用场景：
- 系统事件通知
- 日志聚合
- 广播消息到多个系统
```

### 1.3.3 Topic Exchange

```
Topic Exchange - 通配符路由：

┌─────────────────────────────────────────────────────────────────┐
│  Topic Exchange 原理                                      │
└─────────────────────────────────────────────────────────────────┘

                       ┌──────────────┐
                       │   Exchange   │
                       │   (topic)    │
                       └──────┬───────┘
                              │
                   routing_key="order.created.vip"
                              │
              ┌───────────────┼───────────────┐
              │               │               │
              ▼               ▼               ▼
        ┌──────────┐   ┌──────────┐   ┌──────────┐
        │ Queue A  │   │ Queue B  │   │ Queue C  │
        │ #        │   │ *.created│   │ order.*  │
        └──────────┘   └──────────┘   └──────────┘

通配符规则：
┌──────────┬──────────────────────────────────────────────────────┐
│   Token   │                     Meaning                         │
├──────────┼──────────────────────────────────────────────────────┤
│    *      │ 精确匹配一个单词                                     │
│    #      │ 匹配零个或多个单词                                  │
└──────────┴──────────────────────────────────────────────────────┘

示例：
routing_key="order.created.vip"
  ├── *.created.*    ✗ (只匹配2个单词)
  ├── #.created      ✗ (created必须在最后)
  ├── order.#        ✓ (order开头)
  ├── *.created      ✗ (#.created 才是正确的)

示例配置：
# 声明Exchange
rabbitmqctl declare exchange order_events topic {"durable":true}

# 绑定Queue
rabbitmqctl bind queue all_order_queue order_events --routing_key "#"
rabbitmqctl bind queue created_queue order_events --routing_key "order.created"
rabbitmqctl bind queue vip_queue order_events --routing_key "order.*.vip"

使用场景：
- 日志系统按级别路由
- 商品分类路由
- 多租户按租户ID路由
```

### 1.3.4 Headers Exchange

```
Headers Exchange - 基于Headers路由：

┌─────────────────────────────────────────────────────────────────┐
│  Headers Exchange 原理                                   │
└─────────────────────────────────────────────────────────────────┘

                    ┌──────────────┐
                    │   Exchange   │
                    │  (headers)   │
                    └──────┬───────┘
                           │
              ┌────────────┴────────────┐
              │                         │
              ▼                         ▼
        ┌──────────┐              ┌──────────┐
        │ x-match: │              │ x-match: │
        │ "all"   │              │ "any"   │
        └────┬─────┘              └────┬─────┘
             │                         │
             ▼                         ▼
        ┌──────────┐              ┌──────────┐
        │Queue all │              │Queue any │
        └──────────┘              └──────────┘

x-match 参数：
- x-match: all - 所有Headers必须匹配
- x-match: any - 任一Headers匹配即可

示例：
# 消息Headers
headers: {
    "format": "pdf",
    "type": "invoice",
    "urgent": "true"
}

# 绑定规则
Queue A: x-match=all, format=pdf, type=invoice
         → 匹配 (format=pdf AND type=invoice)

Queue B: x-match=any, format=pdf, urgent=true
         → 匹配 (format=pdf OR urgent=true)

Queue C: x-match=all, format=json, type=invoice
         → 不匹配 (format不匹配)

使用场景：
- 复杂的路由条件
- 多维度消息分类
- 非结构化路由需求
```

---

## 1.4 消息生命周期

### 1.4.1 消息生产流程

```
消息生产流程：

┌─────────────────────────────────────────────────────────────────┐
│  Producer                                                     │
│    │                                                          │
│    │  1. 创建Connection                                        │
│    ▼                                                          │
│  Connection Pool                                              │
│    │                                                          │
│    │  2. 创建Channel                                          │
│    ▼                                                          │
│    Channel                                                     │
│    │                                                          │
│    │  3. 声明Exchange (如不存在)                              │
│    ▼                                                          │
│    Exchange                                                    │
│    │                                                          │
│    │  4. 发布消息 (指定routing_key)                           │
│    ▼                                                          │
│    RabbitMQ Server                                             │
│         │                                                      │
│         │  5. 根据routing_key和Exchange类型                   │
│         ▼                                                      │
│    路由查找                                                    │
│         │                                                      │
│         │  6. 找到匹配的Binding                                │
│         ▼                                                      │
│    Queue                                                       │
│         │                                                      │
│         │  7. 消息入队                                         │
│         ▼                                                      │
│    Queue (存储)                                                │
└─────────────────────────────────────────────────────────────────┘

代码示例 (Python):
import pika

# 建立连接
connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()

# 声明Exchange
channel.exchange_declare(exchange='order_events', exchange_type='topic', durable=True)

# 发布消息
channel.basic_publish(
    exchange='order_events',
    routing_key='order.created.vip',
    body='{"order_id": "12345", "amount": 999}',
    properties=pika.BasicProperties(
        content_type='application/json',
        delivery_mode=2  # 持久化
    )
)

connection.close()
```

### 1.4.2 消息消费流程

```
消息消费流程：

┌─────────────────────────────────────────────────────────────────┐
│  Consumer                                                     │
│    │                                                          │
│    │  1. 建立Connection                                       │
│    ▼                                                          │
│  Connection Pool                                              │
│    │                                                          │
│    │  2. 创建Channel                                          │
│    ▼                                                          │
│    Channel                                                     │
│    │                                                          │
│    │  3. 声明Queue (如不存在)                                 │
│    ▼                                                          │
│    Queue                                                       │
│    │                                                          │
│    │  4. 绑定Queue到Exchange                                  │
│    ▼                                                          │
│    Binding                                                     │
│    │                                                          │
│    │  5. 设置QoS (prefetch count)                            │
│    ▼                                                          │
│    Channel                                                     │
│    │                                                          │
│    │  6. 注册Consumer回调                                     │
│    ▼                                                          │
│    RabbitMQ Server                                             │
│         │                                                      │
│         │  7. 推送消息到Consumer                               │
│         ▼                                                      │
│    Consumer                                                    │
│         │                                                      │
│         │  8. 处理消息                                         │
│         ▼                                                      │
│    Channel                                                     │
│         │                                                      │
│         │  9. 发送ACK/NACK                                    │
│         ▼                                                      │
│    RabbitMQ Server                                             │
│         │                                                      │
│         │  10. 从Queue中移除消息 (如ACK)                       │
│         ▼                                                      │
│    Queue                                                       │
└─────────────────────────────────────────────────────────────────┘

代码示例 (Python):
import pika

connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()

# 声明Queue
channel.queue_declare(queue='order_queue', durable=True)

# 绑定到Exchange
channel.queue_bind(exchange='order_events', queue='order_queue', routing_key='order.created')

# 设置QoS - 每次只预取1条消息
channel.basic_qos(prefetch_count=1)

# 定义回调函数
def callback(ch, method, properties, body):
    print(f"收到消息: {body}")
    # 处理业务逻辑
    process_order(body)
    # 发送ACK
    ch.basic_ack(delivery_tag=method.delivery_tag)

# 注册Consumer
channel.basic_consume(queue='order_queue', on_message_callback=callback)

# 开始消费
print("等待消息...")
channel.start_consuming()
```

### 1.4.3 消息确认机制

```
消息确认机制 (ACK):

┌─────────────────────────────────────────────────────────────────┐
│  ACK/NACK 机制                                           │
└─────────────────────────────────────────────────────────────────┘

Consumer                        RabbitMQ
    │                               │
    │   <-- 消息 1 (delivery_tag=1) │
    │                               │
    │   --> ACK (delivery_tag=1)   │  ← 确认消息1
    │                               │
    │   <-- 消息 2 (delivery_tag=2) │
    │                               │
    │   --> ACK (delivery_tag=2)   │  ← 确认消息2
    │                               │
    │   <-- 消息 3 (delivery_tag=3) │
    │                               │
    │   处理失败...                  │
    │                               │
    │   --> NACK (delivery_tag=3)  │  ← 拒绝消息3
    │       requeue=true            │     重新入队
    │                               │
    │   <-- 消息 3 (重新投递)        │
    │                               │

ACK 模式：

1. 自动ACK (basic_consume without no_ack=True)
   - 消息一旦投递给消费者，立即从Queue中删除
   - 适合短暂连接和不重要消息

2. 手动ACK (recommended)
   - 消费者显式调用 basic_ack
   - 可以在处理成功后确认
   - 处理失败可以 NACK 并选择 requeue
   - 保证消息不丢失

NACK 行为：
- requeue=true: 消息重新放回Queue，稍后重新投递
- requeue=false: 消息被丢弃或发送到 Dead Letter Exchange

手动ACK示例:
def callback(ch, method, properties, body):
    try:
        process_order(body)
        ch.basic_ack(delivery_tag=method.delivery_tag)
    except Exception as e:
        print(f"处理失败: {e}")
        # requeue=false 不重新入队，消息将丢失
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
```

### 1.4.4 持久化和事务

```
消息持久化：

┌─────────────────────────────────────────────────────────────────┐
│  持久化层级                                                │
└─────────────────────────────────────────────────────────────────┘

1. Exchange 持久化
   └── 交换机定义时设置 durable=true

2. Queue 持久化
   └── 队列定义时设置 durable=true

3. Message 持久化
   └── 发布消息时设置 delivery_mode=2

持久化配置组合：

┌──────────────┬──────────────┬──────────────┬────────────────────┐
│  Exchange   │    Queue     │   Message    │      效果         │
├──────────────┼──────────────┼──────────────┼────────────────────┤
│   durable   │   durable    │  delivery=2  │ 完全持久化         │
│   durable   │   durable    │  delivery=1  │ 服务重启后Queue    │
│            │              │              │ 存在，但消息丢失   │
│   durable   │  not durable │  delivery=2  │ Queue不持久化，    │
│            │              │              │ 消息也丢失         │
└──────────────┴──────────────┴──────────────┴────────────────────┘

事务模式 (AMQP Transactions):

channel.tx_select()  # 开启事务

try:
    channel.basic_publish(exchange='order', routing_key='new', body=msg1)
    channel.basic_publish(exchange='order', routing_key='new', body=msg2)
    channel.tx_commit()  # 提交事务
except Exception:
    channel.tx_rollback()  # 回滚事务

问题：事务模式性能很差 (~250 TPS)，实际很少使用

发布确认模式 (Publisher Confirms) - 推荐:

channel.confirm_select()  # 开启确认模式

channel.basic_publish(exchange='order', routing_key='new', body=msg,
                      properties=pika.BasicProperties(delivery_mode=2))

# 等待确认
channel.wait_for_confirms()

# 或异步确认
def confirm_callback(frame):
    if isinstance(frame, Basic.Ack):
        print(f"消息 {frame.delivery_tag} 已确认")
    else:
        print(f"消息 {frame.delivery_tag} 未确认")

channel.confirm_delivery(confirm_callback)
```

---

## 1.5 虚拟主机和权限

### 1.5.1 虚拟主机 (VHost)

```
虚拟主机 (Virtual Host):

┌─────────────────────────────────────────────────────────────────┐
│  为什么需要虚拟主机？                                     │
└─────────────────────────────────────────────────────────────────┘

作用：
- 逻辑隔离不同应用/环境
- 独立的用户权限体系
- 独立的Exchange和Queue命名空间
- 模拟多个独立的RabbitMQ服务器

对比数据库:
┌─────────────────────────────────────────────────────────────────┐
│  RabbitMQ VHost  ≈  Database Schema                     │
│                                                               │
│  - 每个VHost有独立的Exchange/Queue                            │
│  - 每个VHost有独立的用户权限                                  │
│  - 跨VHost无法直接访问资源                                    │
└─────────────────────────────────────────────────────────────────┘

示例架构：

┌─────────────────────────────────────────────────────────────────┐
│                    RabbitMQ Server                             │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐ │
│  │    VHost: /     │  │ VHost: /prod   │  │ VHost: /dev    │ │
│  │  (默认命名空间)  │  │   (生产环境)    │  │   (开发环境)    │ │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘ │
└─────────────────────────────────────────────────────────────────┘

命令行操作：
# 创建VHost
rabbitmqctl create_vhost /prod

# 列出VHost
rabbitmqctl list_vhosts

# 删除VHost
rabbitmqctl delete_vhost /prod

# 查看VHost权限
rabbitmqctl list_permissions -p /prod
```

### 1.5.2 用户和权限

```
用户权限体系：

┌─────────────────────────────────────────────────────────────────┐
│  RabbitMQ 权限层级                                         │
└─────────────────────────────────────────────────────────────────┘

权限级别 (从高到低):
1. VHost级别权限 - 可以访问哪些VHost
2. Resource级别权限 - 可以操作哪些资源 (配置/写入/读取)
3. 资源操作权限 - 对具体资源的操作

Resource 操作类型：
┌────────────┬──────────────────────────────────────────────────────┐
│    权限    │                     说明                            │
├────────────┼──────────────────────────────────────────────────────┤
│ configure  │ 创建和删除Exchange、Queue                           │
│ write      │ 发布消息到Exchange                                  │
│ read       │ 从Queue消费消息                                    │
└────────────┴────────────────────────────────────────────────────┘

权限配置示例：

# 创建用户
rabbitmqctl add_user app_user mypassword

# 设置用户标签
rabbitmqctl set_user_tags app_user administrator

# 配置VHost权限
rabbitmqctl set_permissions -p /prod app_user ".*" ".*" ".*"
#                                       配置    写    读

# 查看用户权限
rabbitmqctl list_user_permissions app_user

# 查看所有用户
rabbitmqctl list_users

内置用户：
┌──────────┬──────────────────────────────────────────────────────┐
│   用户   │                     说明                            │
├──────────┼──────────────────────────────────────────────────────┤
│  guest   │ 默认用户，只能从localhost访问，禁用远程登录           │
│  admin   │ 管理员用户，有全部权限                              │
└──────────┴──────────────────────────────────────────────────────┘

用户标签 (Tags):
- administrator: 可以管理用户、VHost、策略
- monitoring: 可以查看所有连接、通道、队列
- policymaker: 可以管理策略
- management: 可以使用Management插件
```

---

## 1.6 插件系统

### 1.6.1 常用插件

```
RabbitMQ 常用插件：

┌─────────────────────────────────────────────────────────────────┐
│                    插件架构                                    │
└─────────────────────────────────────────────────────────────────┘

┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│  Management  │     │   Prometheus │     │   Shovel     │
│   Plugin     │     │   Plugin     │     │   Plugin     │
└──────┬───────┘     └──────┬───────┘     └──────┬───────┘
       │                   │                   │
       ▼                   ▼                   ▼
┌─────────────────────────────────────────────────────────────────┐
│                    RabbitMQ Server                              │
│                    (插件系统)                                   │
└─────────────────────────────────────────────────────────────────┘

常用插件列表：

┌─────────────────┬────────────────────────────────────────────────┐
│     插件名称     │                   功能                        │
├─────────────────┼────────────────────────────────────────────────┤
│ management      │ Web管理界面 + REST API                        │
│ prometheus      │ Prometheus指标导出                           │
│ shovel          │ 跨集群消息转发                                │
│ federation      │ 跨集群消息复制                                │
│ STOMP          │ STOMP协议支持                                │
│ MQTT            │ MQTT协议支持                                 │
│ Web STOMP       │ WebSocket上的STOMP                          │
│ LDAP Auth       │ LDAP认证支持                                 │
└─────────────────┴────────────────────────────────────────────────┘

插件管理命令：

# 列出已启用插件
rabbitmq-plugins list

# 启用插件
rabbitmq-plugins enable rabbitmq_management

# 禁用插件
rabbitmq-plugins disable rabbitmq_management

# 列出所有可用插件
rabbitmq-plugins list --enabled
```

### 1.6.2 Management插件

```
Management 插件：

┌─────────────────────────────────────────────────────────────────┐
│  Management 界面功能                                        │
└─────────────────────────────────────────────────────────────────┘

功能：
- Web UI 控制台
- REST API
- 节点和集群监控
- 队列/交换机管理
- 用户和权限管理
- 连接和通道监控
- 消息预览和测试

默认端口：
- HTTP API: 15672
- Web UI: 15672

访问地址：
- 本地: http://localhost:15672
- 集群: http://<任意节点>:15672

REST API 示例：

# 获取集群概览
GET /api/overview

# 获取队列列表
GET /api/queues

# 获取队列消息
GET /api/queues/vhost/queue_name/get
{
  "count": 10,
  "ackmode": "ack_requeue_false",
  "encoding": "auto",
  "truncate": "5000"
}

# 创建队列
POST /api/queues
{"name": "my_queue", "durable": true}

# 发布消息
POST /api/exchanges/vhost/exchange_name/publish
{"routing_key": "my_key", "properties": {}, "payload": "my message", "payload_encoding": "string"}

# 创建用户
POST /api/users
{"name": "new_user", "password": "secret", "tags": ["management"]}
```

---

# 第二部分：原理解析

## 2.1 RabbitMQ如何保证消息不丢失？

### 2.1.1 消息丢失的场景

```
消息丢失场景分析：

┌─────────────────────────────────────────────────────────────────┐
│                    消息生命周期                                 │
└─────────────────────────────────────────────────────────────────┘

 Producer ──1──> Exchange ──2──> Queue ──3──> Consumer
                    │               │            │
                    ▼               ▼            ▼
                 持久化?         持久化?       ACK?

可能丢失的环节：

1. 生产者到Exchange (1)
   └── 网络故障、Exchange不存在

2. Exchange到Queue (2)
   └── 没有匹配的Binding
   └── 路由键错误

3. Queue存储 (3)
   └── Queue非持久化，重启丢失
   └── Message非持久化，重启丢失
   └── 磁盘满，消息被删除

4. Consumer处理 (4)
   └── 消息已投递给Consumer但未ACK
   └── Consumer崩溃

5. RabbitMQ服务故障
   └── Broker崩溃、磁盘故障
```

### 2.1.2 全链路保证

```
保证消息不丢失的配置：

┌─────────────────────────────────────────────────────────────────┐
│  生产者端配置                                                │
└─────────────────────────────────────────────────────────────────┘

1. 确认机制 (Publisher Confirms)
   channel.confirm_select()
   channel.wait_for_confirms()

2. 返回机制 (Returns)
   channel.add_on_return_callback(callback)

3. 事务模式 (不推荐，性能差)
   channel.tx_select()

┌─────────────────────────────────────────────────────────────────┐
│  服务端配置                                                │
└─────────────────────────────────────────────────────────────────┘

1. 持久化配置
   - Exchange: durable=true
   - Queue: durable=true
   - Message: delivery_mode=2

2. 镜像队列 (高可用)
   - 主队列和镜像队列同步
   - 主队列挂掉时自动切换

3. 集群配置
   - 多节点集群
   - 自动故障转移

┌─────────────────────────────────────────────────────────────────┐
│  消费者端配置                                                │
└─────────────────────────────────────────────────────────────────┘

1. 手动ACK
   channel.basic_consume(queue='q', on_message_callback=callback)
   # 回调中必须调用 basic_ack()

2. 合理QoS
   channel.basic_qos(prefetch_count=10)
   # 避免一次获取太多，处理不过来

┌─────────────────────────────────────────────────────────────────┐
│  最优配置组合                                              │
└─────────────────────────────────────────────────────────────────┘

生产者:
├── confirm_select() + wait_for_confirms()
└── mandatory=true + returns callback

服务端:
├── Exchange durable=true
├── Queue durable=true
└── 镜像队列 ha-mode=all

消费者:
├── manual ACK
└── QoS = 预期处理时间 / 网络延迟
```

---

## 2.2 RabbitMQ如何保证消息顺序？

### 2.2.1 消息顺序的挑战

```
消息顺序问题：

┌─────────────────────────────────────────────────────────────────┐
│  为什么顺序会乱？                                        │
└─────────────────────────────────────────────────────────────────┘

场景：订单处理
消息1: 创建订单 (order_id=1)
消息2: 支付订单 (order_id=1)
消息3: 发货订单 (order_id=1)

期望顺序: 1 → 2 → 3
实际可能: 1 → 3 → 2 (乱序)

原因分析：

1. 多Consumer并发处理
   └── 消息1被Consumer A处理
   └── 消息2被Consumer B处理
   └── Consumer B比Consumer A快，消息2先完成

2. 消息重试
   └── 消息2处理失败，重试
   └── 消息3处理成功
   └── 消息2重试后完成

3. 分区/分片
   └── 不同分区可能并行处理
   └── 同一订单的消息分散到不同分区
```

### 2.2.2 保证顺序的方法

```
保证消息顺序的方法：

┌─────────────────────────────────────────────────────────────────┐
│  方法1：单Queue + 单Consumer                              │
└─────────────────────────────────────────────────────────────────┘

                   ┌──────────┐
                   │ Exchange │
                   └────┬─────┘
                        │
              routing_key="order"
                        │
                        ▼
                   ┌──────────┐
                   │  Queue   │
                   │ (唯一)   │
                   └────┬─────┘
                        │
                        ▼
                   ┌──────────┐
                   │Consumer A│
                   └──────────┘

优点：简单，顺序绝对保证
缺点：吞吐量低，无法水平扩展

┌─────────────────────────────────────────────────────────────────┐
│  方法2：按订单ID分区                                     │
└─────────────────────────────────────────────────────────────────┘

                   ┌──────────┐
                   │ Exchange │
                   └────┬─────┘
                        │
              routing_key="order.{order_id}"
                        │
           ┌─────────────┼─────────────┐
           │             │             │
           ▼             ▼             ▼
      ┌──────────┐ ┌──────────┐ ┌──────────┐
      │Queue 1   │ │Queue 2   │ │Queue N   │
      │(订单1xx) │ │(订单2xx) │ │(订单Nxx) │
      └────┬─────┘ └────┬─────┘ └────┬─────┘
           │             │             │
           ▼             ▼             ▼
      ┌──────────┐ ┌──────────┐ ┌──────────┐
      │Consumer A│ │Consumer B│ │Consumer C│
      └──────────┘ └──────────┘ └──────────┘

实现：
- 使用一致性哈希
- 或根据 order_id % N 选择Queue
- 同一订单的消息永远进入同一个Queue

优点：可水平扩展
缺点：需要业务改造

┌─────────────────────────────────────────────────────────────────┐
│  方法3：消费端排序                                      │
└─────────────────────────────────────────────────────────────────┘

Consumer端:
1. 消息带序号/时间戳
2. 放入本地有序队列
3. 按顺序处理
4. 处理完再取下一条

适用场景：
- 允许一定延迟
- 业务可以并行处理
- 最终顺序正确即可
```

---

## 2.3 RabbitMQ如何实现延迟队列？

### 2.3.1 延迟队列场景

```
延迟队列使用场景：

┌─────────────────────────────────────────────────────────────────┐
│  延迟队列场景                                              │
└─────────────────────────────────────────────────────────────────┘

1. 订单超时取消
   └── 下单后30分钟未支付，自动取消订单

2. 消息重试
   └── 失败消息延迟N秒后重试

3. 定时任务
   └── 每天早上9点发送报表

4. 延迟通知
   └── 支付成功5分钟后发送评价提醒

实现方式：
- RabbitMQ本身不支持延迟消息
- 通过以下方式模拟：
  1. 死信队列 (Dead Letter Queue)
  2. 延迟插件 (rabbitmq_delayed_message_exchange)
```

### 2.3.2 死信队列实现

```
死信队列 (Dead Letter Queue) 实现延迟：

┌─────────────────────────────────────────────────────────────────┐
│  死信队列原理                                              │
└─────────────────────────────────────────────────────────────────┘

正常流程:
Exchange ──路由──> Queue ──消费──> Consumer
                          │
                          │ 消息被拒绝或过期
                          ▼
                    Dead Letter Exchange
                          │
                          ▼
                    Dead Letter Queue
                          │
                          ▼
                    DLQ Consumer

实现步骤：

1. 创建正常Queue，设置TTL和DLX
   x-dead-letter-exchange: my-dlx
   x-dead-letter-routing-key: delayed.queue
   x-message-ttl: 30000  (30秒)

2. 创建DLX (Dead Letter Exchange)

3. 创建DLQ

代码示例:
# 声明延迟队列 (30秒后变为死信)
channel.queue_declare(
    queue='order.delay',
    arguments={
        'x-dead-letter-exchange': 'dlx.exchange',
        'x-dead-letter-routing-key': 'order.dead',
        'x-message-ttl': 30000
    }
)

# 声明死信队列
channel.queue_declare(queue='order.dead', durable=True)

# 声明死信交换机
channel.exchange_declare(exchange='dlx.exchange', exchange_type='direct')

# 绑定DLQ到DLX
channel.queue_bind(queue='order.dead', exchange='dlx.exchange', routing_key='order.dead')

# 发送消息到延迟队列
channel.basic_publish(
    exchange='',
    routing_key='order.delay',
    body='{"order_id": 12345}'
)
```

---

## 2.4 RabbitMQ集群原理

### 2.4.1 集群架构

```
RabbitMQ集群架构：

┌─────────────────────────────────────────────────────────────────┐
│                    RabbitMQ Cluster                            │
└─────────────────────────────────────────────────────────────────┘

         ┌─────────────────────────────────────────────────┐
         │              集群元数据 (Mnesia)                 │
         │  - Exchange定义                                   │
         │  - Queue定义                                      │
         │  - Binding规则                                    │
         │  - 用户权限                                       │
         │  - VHost                                         │
         └─────────────────────────────────────────────────┘
                               ▲
                               │ 同步
         ┌─────────────────────┼─────────────────────┐
         │                     │                     │
    ┌────┴────┐          ┌────┴────┐          ┌────┴────┐
    │ Node A  │          │ Node B  │          │ Node C  │
    │(磁盘节点)│◄────────▶│(内存节点)│◄────────▶│(内存节点)│
    └─────────┘          └─────────┘          └─────────┘

节点类型：
- 磁盘节点 (Disc Node): 元数据存储到磁盘，恢复快
- 内存节点 (RAM Node): 元数据仅存内存，速度快但重启丢失

集群特点：
- 所有节点运行相同的Erlang应用
- 通过EPMD (Erlang Port Mapper Daemon) 互相发现
- 元数据在各节点间同步
- 队列默认只存在于创建节点，可配置镜像
```

### 2.4.2 Erlang Cookie

```
Erlang Cookie 机制：

┌─────────────────────────────────────────────────────────────────┐
│  Erlang Cookie 原理                                       │
└─────────────────────────────────────────────────────────────────┘

原理：
- Erlang虚拟机使用Cookie进行节点间认证
- 两个节点要建立通信，Cookie必须匹配
- Cookie文件位置: /var/lib/rabbitmq/.erlang.cookie

集群要求：
┌─────────────────────────────────────────────────────────────────┐
│                    所有节点Cookie必须相同！                      │
└─────────────────────────────────────────────────────────────────┘

Cookie生成:
# 生成随机Cookie
openssl rand -hex 32

# 查看当前Cookie
cat /var/lib/rabbitmq/.erlang.cookie

Cookie安全问题：
- 生产环境必须使用随机生成的强密码
- 妥善保管Cookie，泄露后攻击者可以伪造集群节点
- 使用Kubernetes Secret管理Cookie

Kubernetes中的Cookie管理:
apiVersion: v1
kind: Secret
metadata:
  name: rabbitmq-secret
type: Opaque
stringData:
  RABBITMQ_ERLANG_COOKIE: <your-random-cookie>
```

---

# 第三章：实战验证

## 3.1 环境验证

### 3.1.1 使用Docker Compose验证

```powershell
# 进入部署目录
cd d:/workspace/github/big-data-docs/rabbitmq/deploy

# 启动集群
docker-compose -f docker-compose-ha.yaml up -d

# 查看状态
docker-compose -f docker-compose-ha.yaml ps

# 查看日志
docker-compose -f docker-compose-ha.yaml logs -f
```

### 3.1.2 集群状态验证

```powershell
# 进入容器
docker exec -it deploy-rabbitmq-1 bash

# 检查集群状态
rabbitmqctl cluster_status

# 检查用户
rabbitmqctl list_users

# 检查队列
rabbitmqctl list_queues
```

### 3.1.3 功能验证

```powershell
# 创建测试队列
docker exec deploy-rabbitmq-1 rabbitmqadmin declare queue name=test durable=true

# 发送测试消息
docker exec deploy-rabbitmq-1 rabbitmqadmin publish routing_key=test payload="Hello World"

# 消费消息
docker exec deploy-rabbitmq-1 rabbitmqadmin get queue=test requeue=false
```

---

## 3.2 常见错误排查

```
错误1: RabbitMQ服务启动失败

原因：
- 端口被占用 (5672, 15672, 25672, 4369)
- Erlang Cookie文件权限问题
- 磁盘空间不足

解决：
# 检查端口占用
netstat -ano | findstr "5672"

# 检查Cookie权限
ls -la /var/lib/rabbitmq/.erlang.cookie

错误2: 节点无法加入集群

原因：
- Erlang Cookie不匹配
- 主机名解析失败
- EPMD端口不通

解决：
# 确认Cookie一致
cat /var/lib/rabbitmq/.erlang.cookie

# 检查主机名解析
ping rabbitmq-server-0

# 检查EPMD
telnet rabbitmq-server-0 4369

错误3: 队列消息丢失

原因：
- 队列非持久化
- 消息非持久化
- 消费者使用自动ACK

解决：
# 确认队列持久化
rabbitmqctl list_queues name durable

# 确认消息持久化
# 发布时设置 delivery_mode=2

# 使用手动ACK
channel.basic_ack()
```

---

## 本章总结

### 核心要点

```
1. RabbitMQ核心概念
   ├── Producer: 消息生产者
   ├── Exchange: 消息路由器
   ├── Queue: 消息存储
   ├── Binding: 路由规则
   └── Consumer: 消息消费者

2. Exchange类型
   ├── Direct: 精确路由
   ├── Fanout: 广播
   ├── Topic: 通配符路由
   └── Headers: Headers匹配

3. 消息保证
   ├── 持久化: Exchange+Queue+Message都要持久化
   ├── 确认: 使用手动ACK
   └── 事务: 开启Publisher Confirms

4. 集群原理
   ├── Mnesia存储元数据
   ├── Erlang Cookie认证
   └── EPMD发现节点
```

### 下章预告

下一章我们将深入讲解 **RabbitMQ集群原理与配置**，包括：
- 如何手动创建集群
- 镜像队列配置
- 分区处理策略
- 高可用架构设计
