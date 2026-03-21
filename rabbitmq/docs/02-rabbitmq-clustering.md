# RabbitMQ集群原理与配置

## 本章导学

**学完本章后，你将能够：**

- 从**底层原理**理解RabbitMQ集群的架构设计
- 理解**Erlang Cookie**在集群通信中的作用
- 理解**Mnesia数据库**存储的内容和同步机制
- 掌握**镜像队列**配置实现高可用
- 学会配置**分区处理策略**
- 理解集群的**故障转移和恢复**机制

---

# 第一部分：集群核心原理

## 1.1 为什么要搭建集群？

### 1.1.1 单节点的问题

```
单节点架构的问题：

┌─────────────────────────────────────────────────────────────────┐
│              单节点 RabbitMQ                                   │
└─────────────────────────────────────────────────────────────────┘

                    ┌─────────────────┐
                    │   RabbitMQ      │
                    │   单节点        │
                    └────────┬────────┘
                             │
                    ┌────────┴────────┐
                    │                 │
                    ▼                 ▼
              ┌──────────┐      ┌──────────┐
              │ Consumer │      │ Producer │
              └──────────┘      └──────────┘

单节点的问题：

1. 可用性问题
   ├── 节点故障导致服务中断
   ├── 无法自动故障转移
   └── 消息无法继续流转

2. 性能瓶颈
   ├── 单节点处理能力有限
   ├── 无法水平扩展
   └── 网络带宽受限

3. 存储限制
   ├── 单节点磁盘容量有限
   ├── 无法跨节点分布存储
   └── 数据备份困难

4. 维护窗口
   ├── 升级需要停机
   └── 无法热更新
```

### 1.1.2 集群的优势

```
集群架构的优势：

┌─────────────────────────────────────────────────────────────────┐
│              RabbitMQ Cluster                                  │
└─────────────────────────────────────────────────────────────────┘

         ┌───────────────┬───────────────┬───────────────┐
         │   RabbitMQ    │   RabbitMQ    │   RabbitMQ    │
         │   Node A      │   Node B      │   Node C      │
         │  (主节点)      │  (从节点)      │  (从节点)      │
         └───────┬───────┴───────┬───────┴───────┬───────┘
                 │               │               │
                 └───────────────┴───────────────┘
                                 │
                         ┌───────┴───────┐
                         │    Mnesia     │
                         │   集群元数据   │
                         └───────────────┘

集群的优势：

1. 高可用性
   ├── 节点故障自动转移
   ├── 客户端自动重连
   └── 消息不丢失

2. 水平扩展
   ├── 增加节点提升容量
   ├── 负载均衡分布
   └── 提高并发处理能力

3. 故障恢复
   ├── 节点故障不影响整体服务
   ├── 镜像队列保证数据安全
   └── 快速故障转移

4. 维护便利
   ├── 滚动升级不停服
   ├── 节点维护不影响集群
   └── 在线扩容缩容
```

---

## 1.2 集群架构详解

### 1.2.1 集群拓扑

```
RabbitMQ集群拓扑：

┌─────────────────────────────────────────────────────────────────┐
│                    集群物理拓扑                                │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                     网络层 (EPMD)                               │
│                                                                 │
│   Port 4369: EPMD (Erlang Port Mapper Daemon)                  │
│   - 节点发现                                                    │
│   - 端口映射                                                    │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
                              │
          ┌───────────────────┼───────────────────┐
          │                   │                   │
          ▼                   ▼                   ▼
    ┌───────────┐       ┌───────────┐       ┌───────────┐
    │  Node A  │◄─────►│  Node B  │◄─────►│  Node C  │
    │  :5672   │       │  :5672   │       │  :5672   │
    │  :15672  │       │  :15672  │       │  :15672  │
    │  :25672  │       │  :25672  │       │  :25672  │
    └───────────┘       └───────────┘       └───────────┘

集群端口说明：

┌────────────┬────────────────────────────────────────────────────┐
│    端口    │                     说明                          │
├────────────┼────────────────────────────────────────────────────┤
│   4369     │ EPMD端口，所有节点用于互相发现                    │
│   5672     │ AMQP端口，客户端连接                             │
│   15672    │ Management界面和REST API                         │
│   25672    │ 集群内部通信端口 (5672 + 20000)                  │
│   35672-35682│ CLI工具通信端口                              │
└────────────┴────────────────────────────────────────────────────┘
```

### 1.2.2 节点类型

```
RabbitMQ节点类型：

┌─────────────────────────────────────────────────────────────────┐
│                    节点类型对比                                 │
└─────────────────────────────────────────────────────────────────┘

┌──────────────────┬─────────────────────┬─────────────────────────┐
│      属性        │      磁盘节点       │        内存节点         │
├──────────────────┼─────────────────────┼─────────────────────────┤
│     元数据存储    │       磁盘          │         内存            │
│     启动速度      │        慢           │          快              │
│     内存占用      │       较低          │         较高            │
│     重启恢复      │       较慢          │       较快(丢失连接)     │
│     磁盘I/O      │        高           │          低              │
│     适用场景      │     主节点/持久化     │      性能要求高         │
└──────────────────┴─────────────────────┴─────────────────────────┘

磁盘节点 (Disc Node)：
- 元数据存储到磁盘
- 重启后数据完整
- 建议集群中至少2个磁盘节点

内存节点 (RAM Node)：
- 元数据仅存储在内存
- 性能更高
- 重启后元数据丢失

最佳实践：
┌─────────────────────────────────────────────────────────────────┐
│  生产环境建议：                                                  │
│  - 至少2个磁盘节点保证元数据安全                                │
│  - 根据性能需求添加内存节点                                     │
│  - 内存节点不存储持久化元数据                                   │
└─────────────────────────────────────────────────────────────────┘
```

### 1.2.3 元数据同步

```
集群元数据同步：

┌─────────────────────────────────────────────────────────────────┐
│              Mnesia 数据库存储内容                              │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                      Mnesia Schema                              │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  1. 集群节点列表                                                │
│     └── cluster_nodes: [node_a, node_b, node_c]                │
│                                                                 │
│  2. 用户和权限                                                  │
│     └── users: [{name, password_hash, tags}]                    │
│                                                                 │
│  3. 虚拟主机                                                    │
│     └── vhosts: [{name, tracing}]                              │
│                                                                 │
│  4. Exchange定义                                               │
│     └── exchanges: [{name, type, durable, arguments}]          │
│                                                                 │
│  5. Queue定义                                                   │
│     └── queues: [{name, durable, arguments}]                  │
│                                                                 │
│  6. Binding规则                                                │
│     └── bindings: [{source, destination, routing_key}]        │
│                                                                 │
│  7. 参数和策略                                                  │
│     └── parameters: [{vhost, component, name, value}]        │
│                                                                 │
│  8. 运行状态                                                    │
│     └── runtime_parameters: [{key, value}]                    │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘

元数据同步特点：
- 所有节点元数据完全一致
- 创建/修改操作自动同步到所有节点
- 删除操作同样同步

注意：队列消息不存储在Mnesia！
       队列消息存储在各节点本地的Queue中
```

---

## 1.3 Erlang Cookie机制

### 1.3.1 Cookie的作用

```
Erlang Cookie 认证机制：

┌─────────────────────────────────────────────────────────────────┐
│              Erlang Cookie 原理                                 │
└─────────────────────────────────────────────────────────────────┘

原理：
┌─────────────────────────────────────────────────────────────────┐
│                                                                 │
│    Node A                              Node B                   │
│  ┌─────────┐                        ┌─────────┐                │
│  │ Cookie  │◄────── 验证  ────────▶│ Cookie  │                │
│  │  ABC123 │                        │  ABC123 │                │
│  └─────────┘                        └─────────┘                │
│       │                                  │                      │
│       │  Cookie匹配                      │                      │
│       └────────── 建立连接 ──────────────▶│                      │
│                    成功                   │                      │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘

Cookie文件位置：
- Linux/Mac: /var/lib/rabbitmq/.erlang.cookie
- Windows: %USERPROFILE%/.erlang.cookie
- Docker: /var/lib/rabbitmq/.erlang.cookie

Cookie要求：
┌─────────────────────────────────────────────────────────────────┐
│                    集群中所有节点Cookie必须相同！                  │
└─────────────────────────────────────────────────────────────────┘

安全建议：
- 使用 openssl rand -hex 32 生成随机Cookie
- 长度至少32字符
- 生产环境使用Kubernetes Secret管理
```

### 1.3.2 Cookie在集群中的作用

```
Cookie在集群建立过程中的作用：

┌─────────────────────────────────────────────────────────────────┐
│              节点加入集群流程                                    │
└─────────────────────────────────────────────────────────────────┘

1. 节点启动，读取本地Cookie
   Node B 读取 .erlang.cookie → "XYZ789"

2. 节点B联系EPMD获取节点A的端口
   Node B → EPMD: "我需要连接 rabbit@NodeA"

3. EPMD返回节点A的端口
   EPMD → Node B: "NodeA的cluster端口是25672"

4. 节点B联系节点A
   Node B → Node A: "我是rabbit@NodeB，Cookie=XYZ789"

5. 节点A验证Cookie
   节点A对比自己的Cookie → "XYZ789" == "XYZ789" ✓

6. 验证成功，建立集群连接
   节点A ←─── 连接建立 ───→ 节点B

7. 同步元数据
   Mnesia数据库开始同步
```

---

## 1.4 节点发现机制

### 1.4.1 静态节点列表

```
静态节点列表配置：

┌─────────────────────────────────────────────────────────────────┐
│              配置方式                                           │
└─────────────────────────────────────────────────────────────────┘

rabbitmq.conf 配置：
cluster_formation.peer_discovery_backend = rabbit_peer_discovery_classic_config

cluster_nodes.0 = rabbit@rabbitmq-server-0
cluster_nodes.1 = rabbit@rabbitmq-server-1
cluster_nodes.2 = rabbit@rabbitmq-server-2

启动参数方式：
rabbitmq-server -env RABBITMQ_NODENAME=rabbit@rabbitmq-server-0 \
                -env RABBITMQ_CLUSTER_NODE_NAME=rabbit@rabbitmq-server-0

特点：
- 简单直接
- 适合节点固定的场景
- 需要手动维护节点列表
```

### 1.4.2 Kubernetes中的节点发现

```
Kubernetes中的服务发现：

┌─────────────────────────────────────────────────────────────────┐
│              RabbitMQ集群节点发现                                │
└─────────────────────────────────────────────────────────────────┘

                    ┌─────────────────┐
                    │ Headless Service│
                    │ rabbitmq-cluster │
                    └────────┬────────┘
                             │
         ┌───────────────────┼───────────────────┐
         │                   │                   │
         ▼                   ▼                   ▼
   ┌───────────┐       ┌───────────┐       ┌───────────┐
   │rabbitmq-0│       │rabbitmq-1│       │rabbitmq-2│
   │ DNS:      │       │ DNS:      │       │ DNS:      │
   │rabbitmq-0│       │rabbitmq-1│       │rabbitmq-2│
   │.cluster..│       │.cluster..│       │.cluster..│
   └───────────┘       └───────────┘       └───────────┘

Kubernetes DNS解析：
- Headless Service 不分配ClusterIP
- DNS A记录直接指向Pod IP
- Pod DNS: <pod-name>.<service-name>.<namespace>.svc.cluster.local

例如：
rabbitmq-server-0.rabbitmq-cluster.rabbitmq-system.svc.cluster.local
→ 10.1.0.20

rabbitmq-server-1.rabbitmq-cluster.rabbitmq-system.svc.cluster.local
→ 10.1.0.21

问题：Pod IP是动态的，DNS缓存可能造成问题

解决方案：配置 /etc/hosts 手动解析
```

---

## 1.5 Mnesia数据库

### 1.5.1 Mnesia特点

```
Mnesia 数据库特点：

┌─────────────────────────────────────────────────────────────────┐
│              Mnesia 特性                                        │
└─────────────────────────────────────────────────────────────────┘

1. 分布式数据库
   - 数据分布在集群所有节点
   - 支持表碎片化
   - 自动数据同步

2. 事务支持
   - 支持ACID事务
   - 支持分布式事务
   - 事务冲突处理

3. 在线修改
   - 支持运行时修改表结构
   - 不需要停机

4. 持久化选项
   - 内存表
   - 磁盘表
   - 混合模式

RabbitMQ中的Mnesia表：
┌──────────────┬──────────────┬────────────────────────────────────┐
│     表       │    类型      │              说明                  │
├──────────────┼──────────────┼────────────────────────────────────┤
│ schema       │   磁盘       │ 全局集群模式                        │
│ rabbit_user  │   磁盘       │ 用户信息                            │
│ rabbit_vhost │   磁盘       │ 虚拟主机                            │
│ rabbit_durable_route│磁盘│ 持久化路由规则                       │
│ rabbit_durable_exchange│磁盘│ 持久化交换机                      │
│ rabbit_runtime_parameters│磁盘│ 运行时参数                        │
└──────────────┴──────────────┴────────────────────────────────────┘
```

### 1.5.2 Mnesia与队列消息

```
重要概念：Mnesia ≠ 队列消息！

┌─────────────────────────────────────────────────────────────────┐
│              Mnesia vs Queue 消息                               │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                        RabbitMQ                                 │
│  ┌───────────────────────┐   ┌───────────────────────┐        │
│  │       Mnesia          │   │     Queue Messages    │        │
│  │    (元数据存储)        │   │     (消息内容存储)      │        │
│  ├───────────────────────┤   ├───────────────────────┤        │
│  │ - 用户权限             │   │ - 实际消息内容         │        │
│  │ - Exchange定义         │   │ - 队列中的消息         │        │
│  │ - Queue定义            │   │ - 等待消费的消息       │        │
│  │ - Binding规则          │   │                       │        │
│  │ - VHost配置           │   │                       │        │
│  │ - 集群节点列表         │   │                       │        │
│  │ - 策略配置             │   │                       │        │
│  └───────────────────────┘   └───────────────────────┘        │
│            │                           │                        │
│            ▼                           ▼                        │
│  ┌─────────────────────────────────────────────────────┐      │
│  │     存储位置：磁盘 (durable) 或内存 (RAM)            │      │
│  │     同步方式：集群内所有节点同步                      │      │
│  └─────────────────────────────────────────────────────┘      │
└─────────────────────────────────────────────────────────────────┘

队列消息的存储：
- 默认存储在创建该队列的节点
- 非持久化消息存储在内存
- 持久化消息存储在磁盘
- 镜像队列会将消息复制到所有镜像节点

Mnesia元数据的同步：
- 写入操作立即同步到所有节点
- 所有节点拥有相同的元数据视图

队列消息的同步（无镜像）：
- 只存在于主队列所在节点
- 消费者连接到其他节点会通过路由获取消息
```

---

# 第二部分：高可用配置

## 2.1 镜像队列原理

### 2.1.1 为什么要镜像队列？

```
镜像队列 vs 普通队列：

┌─────────────────────────────────────────────────────────────────┐
│              普通队列 (Non-Mirrored)                            │
└─────────────────────────────────────────────────────────────────┘

                    Exchange
                       │
                       │ routing_key
                       ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Queue (主队列)                               │
│                                                                 │
│   ┌─────────┐  ┌─────────┐  ┌─────────┐                      │
│   │ Message │  │ Message │  │ Message │                      │
│   └─────────┘  └─────────┘  └─────────┘                      │
│                                                                 │
│   只存在于 Node B                                                │
└─────────────────────────────────────────────────────────────────┘

问题：
- Node B故障，Queue不可用
- Node B上的消息丢失
- 无法故障转移

┌─────────────────────────────────────────────────────────────────┐
│              镜像队列 (Mirrored Queue)                           │
└─────────────────────────────────────────────────────────────────┘

                    Exchange
                       │
                       │ routing_key
                       ▼
┌─────────────────────────────────────────────────────────────────┐
│   Queue (主队列)          │           │                        │
│                          ▼                                   │
│                   ┌─────────────┐                            │
│                   │  RabbitMQ   │                            │
│                   │   Node B    │                            │
│                   └──────┬──────┘                            │
│                          │                                    │
│            ┌─────────────┼─────────────┐                     │
│            │  Sync       │  Sync       │                     │
│            ▼             ▼             ▼                     │
│     ┌───────────┐ ┌───────────┐ ┌───────────┐                │
│     │  Mirror 1 │ │  Mirror 2 │ │  Mirror 3 │                │
│     │ (Node A)  │ │ (Node C)  │ │ (Node D)  │                │
│     └───────────┘ └───────────┘ └───────────┘                │
└─────────────────────────────────────────────────────────────────┘

优势：
- 主队列和镜像同步
- 任一节点故障不影响Queue可用性
- 故障转移后消息不丢失
```

### 2.1.2 镜像队列同步机制

```
镜像队列同步机制：

┌─────────────────────────────────────────────────────────────────┐
│              消息同步流程                                        │
└─────────────────────────────────────────────────────────────────┘

1. 新消息到达 (Message 3)
   ┌─────────────────────────────────────────────────────────────┐
   │                        Node B (Master)                       │
   │   [Msg1] [Msg2] [Msg3←新]                                   │
   └─────────────────────────────────────────────────────────────┘
                              │
                              │ 全量同步 (或选择性同步)
                              ▼
               ┌──────────────────────────────────────┐
               │        Node A (Mirror)               │
               │   [Msg1] [Msg2] [Msg3]              │
               └──────────────────────────────────────┘

2. 消费者从主队列消费
   ┌─────────────────────────────────────────────────────────────┐
   │                        Node B (Master)                       │
   │   [Msg1] [Msg2]                                     │
   │                                      │
   │   ACK ←────────── 消费者确认 ──────────               │
   └─────────────────────────────────────────────────────────────┘
                              │
                              │ 同步 ACK
                              ▼
               ┌──────────────────────────────────────┐
               │        Node A (Mirror)               │
               │   [Msg2]                             │
               │                                      │
               └──────────────────────────────────────┘

同步模式：
┌────────────┬────────────────────────────────────────────────────┐
│   模式      │                     说明                          │
├────────────┼────────────────────────────────────────────────────┤
│   manual    │ 手动确认同步（默认）                                │
│   automatic │ 消息自动同步到所有镜像                            │
│   lazy      │ 主队列接收，同步到磁盘后删除镜像副本               │
└────────────┴────────────────────────────────────────────────────┘
```

### 2.1.3 镜像队列配置

```
配置镜像队列策略：

方法1：rabbitmqctl

# 策略名称 my_mirroring
# 模式 all (所有节点)
# 定义 ha-mode: all
rabbitmqctl set_policy ha-all "^ha\." '{"ha-mode":"all"}' --priority 1 --apply-to queues

# 解释：
# - ha-all: 策略名称
# - ^ha\.: 匹配以"ha."开头的队列 (正则表达式)
# - ha-mode: all: 在所有节点创建镜像
# - priority 1: 优先级

# 更多配置
rabbitmqctl set_policy ha-two "^ha\." '{"ha-mode":"exactly","ha-params":2}' --priority 1 --apply-to queues

方法2：Management界面

1. 访问 http://localhost:15672
2. Admin → Policies
3. Add / update a policy
   - Name: ha-all
   - Pattern: ^ha\.
   - Apply to: Queues
   - Definition: {"ha-mode":"all"}

方法3：rabbitmq.conf

# 配置文件方式（需要插件支持）
# 实际生产中通常用rabbitmqctl或API

ha-mode 配置选项：
┌────────────┬────────────────────────────────────────────────────┐
│    参数     │                     说明                          │
├────────────┼────────────────────────────────────────────────────┤
│ ha-mode    │ 镜像模式: all, exactly, nodes                       │
│ ha-params  │ 模式参数: 节点数或节点列表                          │
│ ha-sync-mode│ 同步模式: manual, automatic                       │
│ ha-promote-on-shutdown│ 故障转移策略                            │
└────────────┴────────────────────────────────────────────────────┘
```

---

## 2.2 Quorum Queue

### 2.2.1 Quorum Queue简介

```
Quorum Queue vs 镜像队列：

┌─────────────────────────────────────────────────────────────────┐
│              Quorum Queue (法定队列)                            │
└─────────────────────────────────────────────────────────────────┘

设计目标：
- 解决传统镜像队列的一致性问题
- 基于Raft共识算法
- 提供更强的一致性保证

对比传统镜像队列：
┌──────────────────┬─────────────────────┬─────────────────────────┐
│      特性        │    传统镜像队列       │      Quorum Queue        │
├──────────────────┼─────────────────────┼─────────────────────────┤
│     算法         │     主备复制         │       Raft共识           │
│     一致性       │     最终一致         │       强一致             │
│     故障转移     │     手动/自动        │       自动               │
│     数据安全     │     可能丢失         │       不丢失             │
│     性能         │        高            │        略低               │
│     存储         │      单节点         │       多节点              │
└──────────────────┴─────────────────────┴─────────────────────────┘

适用场景：
- 需要强一致性保证
- 金融交易、订单处理
- 重要消息不能丢失
```

### 2.2.2 Quorum Queue配置

```
创建 Quorum Queue：

方法1：rabbitmqctl

rabbitmqadmin declare queue name=order_queue durable=true arguments='{"x-queue-type":"quorum"}'

方法2：Management界面

1. Queues → Add a new queue
2. Queue Name: order_queue
3. Durable: ✓
4. Queue Type: Quorum
5. 点击 Add queue

方法3：AMQP客户端

channel.queue_declare(
    queue='order_queue',
    durable=True,
    arguments={
        'x-queue-type': 'quorum'
    }
)

Quorum Queue 参数：
┌──────────────────┬─────────────────────────────────────────────┐
│       参数        │                    说明                      │
├──────────────────┼─────────────────────────────────────────────┤
│ x-queue-type     │ 设置为 quorum                                │
│ x-quorum-initial-group-size│ 初始副本数 (默认5)               │
│ x-max-length     │ 队列最大消息数                               │
│ x-message-ttl    │ 消息TTL                                     │
│ x-overflow       │ 溢出处理: reject-publish, drop-head          │
└──────────────────┴─────────────────────────────────────────────┘
```

---

## 2.3 分区处理策略

### 2.3.1 网络分区

```
网络分区 (Network Partition)：

┌─────────────────────────────────────────────────────────────────┐
│              什么是网络分区？                                   │
└─────────────────────────────────────────────────────────────────┘

定义：
- 集群节点之间网络连接中断
- 节点之间无法通信
- 但各自仍然可以服务客户端

示例：

正常状态：
   Node A ←─────────── 网络 ───────────→ Node B
   (主)                              (备)

分区状态：
   Node A ←──── ✗ 无法通信 ✗ ────→ Node B
   (主)                              (备)
   │                                   │
   └─────── 各自独立运行 ───────────────┘

问题：
- 两个"子集群"各自运行
- 可能产生数据不一致
- 需要分区检测和处理策略
```

### 2.3.2 分区检测和配置

```
分区检测：

RabbitMQ自动检测网络分区：
- 基于Mnesia的分布式锁超时
- 默认超时: 60秒
- 超时后判定为分区

配置分区处理策略：

rabbitmq.conf:

# 最小分区前选举等待时间
cluster_partition_handling = pause_minority

# 或
cluster_partition_handling = pause_if_all_down

# 对于pause_if_all_down，还需要配置
cluster_partition_handling.pause_if_all_down.nodes.1 = rabbit@node1
cluster_partition_handling.pause_if_all_down.nodes.2 = rabbit@node2
cluster_partition_handling.pause_if_all_down.action = autoheal

可用策略：
┌──────────────────────┬──────────────────────────────────────────┐
│       策略           │                  说明                    │
├──────────────────────┼──────────────────────────────────────────┤
│ ignore              │ 忽略分区，不处理 (仅监控)                  │
│ pause_minority      │ 小多数节点暂停服务                         │
│ pause_if_all_down   │ 指定节点全down时暂停                      │
│ autoheal            │ 自动恢复合并                              │
└──────────────────────┴──────────────────────────────────────────┘

pause_minority 详解：
- 分区发生后，多数派节点继续服务
- 少数派节点暂停，等待分区恢复
- 分区恢复后自动合并

autoheal 详解：
- 分区发生后，各子集群随机选一个节点
- 被选中的节点执行恢复操作
- 消息按策略重新分配
```

---

# 第三部分：集群管理

## 3.1 集群搭建

### 3.1.1 Docker Compose集群

```
Docker Compose 搭建集群：

docker-compose-ha.yaml 关键配置：

version: '3.8'

services:
  rabbitmq-1:
    image: rabbitmq:3.12-management
    hostname: rabbitmq-server-0
    environment:
      RABBITMQ_ERLANG_COOKIE: ${RABBITMQ_ERLANG_COOKIE}
      RABBITMQ_DEFAULT_USER: admin
      RABBITMQ_DEFAULT_PASS: admin123
    ports:
      - "5672:5672"
      - "15672:15672"
    volumes:
      - ./data1:/var/lib/rabbitmq

  rabbitmq-2:
    image: rabbitmq:3.12-management
    hostname: rabbitmq-server-1
    environment:
      RABBITMQ_ERLANG_COOKIE: ${RABBITMQ_ERLANG_COOKIE}
    depends_on:
      - rabbitmq-1
    ...

关键点：
- 所有节点使用相同的 RABBITMQ_ERLANG_COOKIE
- hostname 必须唯一
- 使用环境变量或配置文件传递Cookie
```

### 3.1.2 手动加入集群

```
手动将节点加入集群：

场景：rabbitmq-2 和 rabbitmq-3 需要加入 rabbitmq-1

1. 在 rabbitmq-2 上执行：

# 停止应用
rabbitmqctl stop_app

# 重置节点（清除原有数据）
rabbitmqctl reset

# 加入集群
rabbitmqctl join_cluster rabbit@rabbitmq-server-0

# 启动应用
rabbitmqctl start_app

2. 验证集群状态：

rabbitmqctl cluster_status

# 预期输出：
# Cluster name: rabbit@rabbitmq-server-0
# Disk Nodes
# rabbit@rabbitmq-server-0
# rabbit@rabbitmq-server-1
# Running Nodes
# rabbit@rabbitmq-server-0
# rabbit@rabbitmq-server-1

3. 对 rabbitmq-3 执行相同操作：

rabbitmqctl stop_app
rabbitmqctl reset
rabbitmqctl join_cluster rabbit@rabbitmq-server-0
rabbitmqctl start_app

4. 最终验证：

rabbitmqctl cluster_status
# 应该显示3个节点
```

---

## 3.2 集群扩缩容

### 3.2.1 添加节点

```
添加新节点到集群：

1. 准备新节点配置文件

# 确保 Cookie 与集群一致
RABBITMQ_ERLANG_COOKIE=<集群Cookie>

2. 启动新节点

docker-compose up -d rabbitmq-4

3. 将新节点加入集群

rabbitmqctl stop_app
rabbitmqctl reset
rabbitmqctl join_cluster rabbit@rabbitmq-server-0
rabbitmqctl start_app

4. 验证

rabbitmqctl cluster_status
rabbitmqctl -n rabbit@rabbitmq-server-3 cluster_status

5. 重新均衡镜像队列

# 为现有队列添加新镜像
rabbitmqctl set_policy ha-all "^ha\." '{"ha-mode":"all","ha-sync-mode":"automatic"}'
```

### 3.2.2 移除节点

```
从集群移除节点：

方法1：正常移除

# 在要移除的节点上执行
rabbitmqctl stop_app
rabbitmqctl reset

# 在任意节点上验证
rabbitmqctl forget_cluster_node rabbit@rabbitmq-server-3

方法2：强制移除（节点无响应）

# 在任意存活的节点上执行
rabbitmqctl forget_cluster_node rabbit@rabbitmq-server-3 --offline

注意事项：
- 移除节点前确保有足够副本
- 检查镜像队列状态
- 确认无重要消息在移除节点上
```

### 3.2.3 滚动升级

```
集群滚动升级：

升级策略：

1. 逐节点升级
   - 升级一个节点
   - 等待健康检查通过
   - 升级下一个节点

2. 保持quorum
   - 确保每个队列有足够副本
   - 避免升级过程中数据丢失

升级步骤：

# 1. 升级前检查
rabbitmqctl cluster_status
rabbitmqmq_top  # 查看负载

# 2. 升级第一个节点
kubectl rollout restart statefulset rabbitmq-server -n rabbitmq-system

# 3. 等待节点健康
kubectl wait --for=condition=ready pod/rabbitmq-server-0 -n rabbitmq-system

# 4. 验证集群状态
kubectl exec rabbitmq-server-0 -n rabbitmq-system -- rabbitmqctl cluster_status

# 5. 重复步骤2-4直到所有节点升级完成
```

---

## 3.3 故障转移

### 3.3.1 自动故障转移

```
自动故障转移机制：

┌─────────────────────────────────────────────────────────────────┐
│              故障检测和转移流程                                  │
└─────────────────────────────────────────────────────────────────┘

1. 故障检测
   │
   ├── 心跳超时 (默认60秒)
   ├── Mnesia锁超时
   └── 节点无响应

2. 判定分区
   │
   └── 多个节点同时检测到故障
       └── 启动分区处理策略

3. 执行策略
   │
   ├── pause_minority:
   │   └── 少数派节点暂停
   │
   └── autoheal:
       └── 随机选节点执行恢复

4. 恢复合并
   │
   ├── 等待网络恢复
   ├── 检测分区
   └── 执行合并策略

示例场景 (pause_minority)：

集群: Node A, Node B, Node C

分区: A-B | C

多数派: A, B (2个节点)
少数派: C (1个节点)

结果:
- A, B 继续服务
- C 暂停，等待恢复

网络恢复后:
- C 自动重新加入
- 元数据同步
```

### 3.3.2 客户端重连

```
客户端自动重连配置：

Java客户端示例：

ConnectionFactory factory = new ConnectionFactory();
factory.setAutomaticRecoveryEnabled(true);  // 启用自动重连
factory.setNetworkRecoveryInterval(10000);   // 10秒重试间隔
factory.setTopologyRecoveryEnabled(true);    // 启用拓扑恢复

Python客户端示例：

import pika

credentials = pika.PlainCredentials('admin', 'admin123')
parameters = pika.ConnectionParameters(
    host='localhost',
    port=5672,
    credentials=credentials,
    connection_attempts=3,
    retry_delay=5,
    socket_timeout=5000
)

connection = pika.BlockingConnection(parameters)
channel = connection.channel()

其他语言类似，确保：
1. 启用自动重连
2. 设置重试次数和间隔
3. 启用拓扑恢复（路由表等）
```

---

# 第四章：实战验证

## 4.1 集群状态验证

```powershell
# 检查集群状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status

# 检查节点类型
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl eval 'rabbit_nodes:parts().'

# 检查磁盘/内存节点
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl status
```

## 4.2 镜像队列验证

```powershell
# 检查镜像策略
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl list_policies

# 检查队列状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl list_queues name synchronized_slave_pids

# 检查队列消费者
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl list_consumers
```

## 4.3 故障转移测试

```powershell
# 模拟节点故障
kubectl delete pod rabbitmq-server-2 -n rabbitmq-system

# 观察集群状态
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status

# 等待Pod恢复
kubectl wait --for=condition=ready pod/rabbitmq-server-2 -n rabbitmq-system --timeout=120s

# 验证集群完整性
kubectl exec -n rabbitmq-system rabbitmq-server-0 -- rabbitmqctl cluster_status
```

---

## 本章总结

```
核心要点：

1. 集群架构
   ├── 节点类型: 磁盘节点 vs 内存节点
   ├── 元数据通过Mnesia同步
   ├── Erlang Cookie认证

2. 高可用配置
   ├── 镜像队列: 普通队列的HA方案
   ├── Quorum Queue: 基于Raft的强一致队列
   ├── 分区处理: pause_minority, autoheal

3. 集群管理
   ├── 手动加入/移除节点
   ├── 滚动升级
   ├── 故障检测和转移

4. 客户端重连
   ├── 启用自动重连
   ├── 配置重试策略
   └── 启用拓扑恢复
```

### 下章预告

下一章我们将深入讲解 **RabbitMQ Kubernetes部署配置**，包括：
- StatefulSet vs Deployment 的选择
- ConfigMap和Secret的最佳实践
- Service配置（Headless vs LoadBalancer）
- RBAC权限配置
