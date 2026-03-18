# Flume 数据采集 - 从零基础到专家

## 目录

- [第一章：Flume 概述](#第一章flume-概述)
- [第二章：Flume 核心概念](#第二章flume-核心概念)
- [第三章：Flume 安装与配置](#第三章flume-安装与配置)
- [第四章：Source 详解](#第四章source-详解)
- [第五章：Channel 详解](#第五章channel-详解)
- [第六章：Sink 详解](#第六章sink-详解)
- [第七章：高级特性](#第七章高级特性)
- [第八章：监控与运维](#第八章监控与运维)
- [第九章：实战案例](#第九章实战案例)
- [第十章：最佳实践](#第十章最佳实践)

---

## 第一章：Flume 概述

### 1.1 什么是 Flume？

Apache Flume 是一个分布式、可靠、高可用的海量日志采集、聚合和传输系统。它主要用于将日志数据从各种数据源（如 Web 服务器、应用程序）收集并传输到集中式数据存储（如 HDFS、HBase、Kafka）。

```
Flume 定位
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                    Flume 核心能力                      │    │
│  ├─────────────────────────────────────────────────────┤    │
│  │                                                     │    │
│  │  ┌─────────┐  ┌─────────┐  ┌─────────┐          │    │
│  │  │ 日志采集 │  │ 数据传输 │  │ 数据聚合 │          │    │
│  │  │         │  │         │  │         │          │    │
│  │  └─────────┘  └─────────┘  └─────────┘          │    │
│  │                                                     │    │
│  │  特点：可靠 | 高可用 | 可扩展 | 可管理            │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.2 Flume 架构

```
Flume 架构图
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  Agent（代理）                                              │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                                                     │    │
│  │   ┌──────────┐      ┌──────────┐      ┌──────────┐│    │
│  │   │  Source  │ ───► │ Channel  │ ───► │   Sink   ││    │
│  │   │          │      │          │      │          ││    │
│  │   │  采集    │      │  缓冲    │      │  输出    ││    │
│  │   └──────────┘      └──────────┘      └──────────┘│    │
│  │                                                     │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  多 Agent 架构                                              │
│  ┌──────────┐     ┌──────────┐     ┌──────────┐          │
│  │ Agent 1  │────►│ Agent 2  │────►│ Agent 3  │          │
│  │ (采集)   │     │ (聚合)   │     │ (存储)   │          │
│  └──────────┘     └──────────┘     └──────────┘          │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.3 Flume 核心特性

```
Flume 核心特性
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 可靠性                                                  │
│     - 事务机制保证数据不丢失                               │
│     - Channel 持久化存储                                   │
│     - Sink 失败重试机制                                    │
│                                                             │
│  2. 高可用                                                  │
│     - 支持多 Agent 级联                                    │
│     - 故障自动切换                                         │
│     - 负载均衡                                             │
│                                                             │
│  3. 可扩展                                                  │
│     - 水平扩展 Agent 数量                                  │
│     - 支持自定义组件                                       │
│     - 插件化架构                                           │
│                                                             │
│  4. 可管理                                                  │
│     - 动态配置加载                                         │
│     - JMX 监控                                             │
│     - 丰富的指标                                           │
│                                                             │
│  5. 灵活性                                                  │
│     - 多种 Source 类型                                     │
│     - 多种 Channel 类型                                    │
│     - 多种 Sink 类型                                       │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第二章：Flume 核心概念

### 2.1 核心组件

```
Flume 核心组件
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  Event（事件）                                              │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • Flume 传输的基本单元                               │    │
│  │  • 包含 Header（元数据）和 Body（数据体）            │    │
│  │  • 格式：{ headers: {...}, body: byte[] }           │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Agent（代理）                                              │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • Flume 的基本工作单元                               │    │
│  │  • 包含 Source、Channel、Sink                        │    │
│  │  • 独立进程，可部署在多台服务器                        │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Source（数据源）                                           │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 负责数据采集                                       │    │
│  │  • 将数据转换为 Event                                 │    │
│  │  • 将 Event 放入 Channel                              │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Channel（通道）                                            │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 负责数据缓冲                                       │    │
│  │  • 连接 Source 和 Sink                               │    │
│  │  • 支持事务                                           │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Sink（数据槽）                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 负责数据输出                                       │    │
│  │  • 从 Channel 取出 Event                              │    │
│  │  • 发送到目标存储                                     │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Interceptor（拦截器）                                      │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 在 Source 和 Channel 之间处理 Event                │    │
│  │  • 可以修改 Event 内容                                │    │
│  │  • 支持过滤和路由                                     │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Channel Selector（通道选择器）                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 决定 Event 发送到哪个 Channel                      │    │
│  │  • Replicating：复制到所有 Channel                    │    │
│  │  - Multiplexing：根据 Header 路由                     │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Sink Processor（Sink 处理器）                              │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 管理 Sink 组                                       │    │
│  │  • 支持负载均衡和故障转移                             │    │
│  │  • 提高 Sink 的可用性                                 │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.2 数据流模型

```
Flume 数据流
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  数据源                                                      │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐               │
│  │ Log File │  │  Kafka   │  │  Avro    │               │
│  │ Netcat   │  │  HTTP    │  │  Exec    │               │
│  └──────────┘  └──────────┘  └──────────┘               │
│       │             │             │                        │
│       └─────────────┴─────────────┘                        │
│                     │                                       │
│                     ▼                                       │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  Source                                             │    │
│  │  • 采集数据                                         │    │
│  │  • 创建 Event                                       │    │
│  └─────────────────────────────────────────────────────┘    │
│                     │                                       │
│                     ▼                                       │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  Interceptor                                        │    │
│  │  • 过滤                                             │    │
│  │  • 修改                                             │    │
│  │  • 路由                                             │    │
│  └─────────────────────────────────────────────────────┘    │
│                     │                                       │
│                     ▼                                       │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  Channel Selector                                   │    │
│  │  • Replicating                                      │    │
│  │  • Multiplexing                                     │    │
│  └─────────────────────────────────────────────────────┘    │
│                     │                                       │
│                     ▼                                       │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  Channel                                            │    │
│  │  • Memory / File / Kafka / JDBC                     │    │
│  └─────────────────────────────────────────────────────┘    │
│                     │                                       │
│                     ▼                                       │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  Sink Processor                                     │    │
│  │  • Default                                          │    │
│  │  • Failover                                         │    │
│  │  • Load Balance                                     │    │
│  └─────────────────────────────────────────────────────┘    │
│                     │                                       │
│                     ▼                                       │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  Sink                                               │    │
│  │  • HDFS / HBase / Kafka / ES / File                 │    │
│  └─────────────────────────────────────────────────────┘    │
│                     │                                       │
│                     ▼                                       │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐               │
│  │   HDFS   │  │  HBase   │  │  Kafka   │               │
│  │   File   │  │    ES    │  │  Avro    │               │
│  └──────────┘  └──────────┘  └──────────┘               │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.3 事务机制

```
Flume 事务机制
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  Source → Channel 事务                                      │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  1. Source 从数据源读取数据                          │    │
│  │  2. 创建 Event                                      │    │
│  │  3. 开启事务                                        │    │
│  │  4. 将 Event 放入 Channel                           │    │
│  │  5. 提交事务                                        │    │
│  │  6. 如果失败，回滚事务                              │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Channel → Sink 事务                                        │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  1. Sink 从 Channel 取出 Event                       │    │
│  │  2. 开启事务                                        │    │
│  │  3. 处理 Event（发送到目标）                        │    │
│  │  4. 提交事务                                        │    │
│  │  5. 如果失败，回滚事务，Event 保留在 Channel        │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  保证：                                                     │
│  • 数据不丢失（At-Least-Once）                            │    │
│  • 事务隔离                                                 │    │
│  • 失败重试                                                 │    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第三章：Flume 安装与配置

### 3.1 单机安装

```bash
# 1. 下载 Flume
wget https://downloads.apache.org/flume/1.11.0/apache-flume-1.11.0-bin.tar.gz
tar -xzf apache-flume-1.11.0-bin.tar.gz -C /usr/local/
ln -s /usr/local/apache-flume-1.11.0-bin /usr/local/flume

# 2. 配置环境变量
cat >> ~/.bashrc << 'EOF'
export FLUME_HOME=/usr/local/flume
export PATH=$PATH:$FLUME_HOME/bin
EOF
source ~/.bashrc

# 3. 验证安装
flume-ng version

# 4. 创建配置文件目录
mkdir -p $FLUME_HOME/conf/myconf
```

### 3.2 基础配置

```properties
# flume-conf.properties
# 定义 Agent 组件
agent.sources = src1
agent.channels = ch1
agent.sinks = sink1

# 配置 Source
agent.sources.src1.type = netcat
agent.sources.src1.bind = localhost
agent.sources.src1.port = 44444
agent.sources.src1.channels = ch1

# 配置 Channel
agent.channels.ch1.type = memory
agent.channels.ch1.capacity = 1000
agent.channels.ch1.transactionCapacity = 100

# 配置 Sink
agent.sinks.sink1.type = logger
agent.sinks.sink1.channel = ch1
```

### 3.3 启动 Agent

```bash
# 启动 Agent
flume-ng agent \
  --name agent \
  --conf $FLUME_HOME/conf \
  --conf-file $FLUME_HOME/conf/myconf/flume-conf.properties \
  -Dflume.root.logger=INFO,console

# 后台启动
nohup flume-ng agent \
  --name agent \
  --conf $FLUME_HOME/conf \
  --conf-file $FLUME_HOME/conf/myconf/flume-conf.properties \
  -Dflume.root.logger=INFO,LOGFILE \
  > /var/log/flume/flume.log 2>&1 &

# 测试
nc localhost 44444
Hello Flume
```

---

## 第四章：Source 详解

### 4.1 NetCat Source

```properties
# 监听网络端口，接收数据
agent.sources.src1.type = netcat
agent.sources.src1.bind = 0.0.0.0
agent.sources.src1.port = 44444
agent.sources.src1.channels = ch1

# 可选配置
agent.sources.src1.max-line-length = 500
```

### 4.2 Exec Source

```properties
# 执行命令，采集命令输出
agent.sources.src1.type = exec
agent.sources.src1.command = tail -F /var/log/app.log
agent.sources.src1.shell = /bin/bash -c
agent.sources.src1.batchSize = 100
agent.sources.src1.batchTimeout = 1000
agent.sources.src1.channels = ch1

# 其他常用命令
# agent.sources.src1.command = tail -F /var/log/nginx/access.log
# agent.sources.src1.command = cat /path/to/file
```

### 4.3 Spooling Directory Source

```properties
# 监控目录，采集新文件
agent.sources.src1.type = spooldir
agent.sources.src1.spoolDir = /data/flume/spool
agent.sources.src1.channels = ch1

# 可选配置
agent.sources.src1.fileHeader = true
agent.sources.src1.fileHeaderKey = file
agent.sources.src1.basenameHeader = true
agent.sources.src1.basenameHeaderKey = basename
agent.sources.src1.deletePolicy = never  # 或 immediate
agent.sources.src1.ignorePattern = ^(.)*\\.tmp$  # 忽略临时文件
agent.sources.src1.pollDelay = 500
```

### 4.4 Taildir Source

```properties
# 监控多个文件，支持断点续传
agent.sources.src1.type = TAILDIR
agent.sources.src1.channels = ch1
agent.sources.src1.positionFile = /var/lib/flume/taildir_position.json

# 配置监控的文件组
agent.sources.src1.filegroups = f1 f2
agent.sources.src1.filegroups.f1 = /var/log/app1/.*.log
agent.sources.src1.filegroups.f2 = /var/log/app2/.*.log

# 可选配置
agent.sources.src1.batchSize = 100
agent.sources.src1.batchTimeout = 1000
agent.sources.src1.fileHeader = true
agent.sources.src1.fileHeaderKey = file
```

### 4.5 Avro Source

```properties
# 接收 Avro 协议数据，用于 Agent 级联
agent.sources.src1.type = avro
agent.sources.src1.bind = 0.0.0.0
agent.sources.src1.port = 41414
agent.sources.src1.channels = ch1

# 可选配置
agent.sources.src1.threads = 5
```

### 4.6 Thrift Source

```properties
# 接收 Thrift 协议数据
agent.sources.src1.type = thrift
agent.sources.src1.bind = 0.0.0.0
agent.sources.src1.port = 41414
agent.sources.src1.channels = ch1
```

### 4.7 Kafka Source

```properties
# 从 Kafka 读取数据
agent.sources.src1.type = org.apache.flume.source.kafka.KafkaSource
agent.sources.src1.channels = ch1
agent.sources.src1.kafka.bootstrap.servers = kafka1:9092,kafka2:9092
agent.sources.src1.kafka.topics = topic1,topic2
agent.sources.src1.kafka.consumer.group.id = flume-group

# 可选配置
agent.sources.src1.batchSize = 100
agent.sources.src1.batchDurationMillis = 1000
agent.sources.src1.kafka.consumer.auto.offset.reset = earliest
```

### 4.8 HTTP Source

```properties
# 接收 HTTP POST 请求
agent.sources.src1.type = http
agent.sources.src1.port = 5140
agent.sources.src1.channels = ch1

# 可选配置
agent.sources.src1.handler = org.apache.flume.source.http.JSONHandler
agent.sources.src1.handler.nickname = random props
```

---

## 第五章：Channel 详解

### 5.1 Memory Channel

```properties
# 内存通道，高性能但不持久化
agent.channels.ch1.type = memory
agent.channels.ch1.capacity = 10000
agent.channels.ch1.transactionCapacity = 1000
agent.channels.ch1.keep-alive = 3

# 适用场景：允许少量数据丢失，追求高性能
# 缺点：Agent 崩溃会丢失数据
```

### 5.2 File Channel

```properties
# 文件通道，持久化存储
agent.channels.ch1.type = file
agent.channels.ch1.checkpointDir = /var/lib/flume/checkpoint
agent.channels.ch1.dataDirs = /var/lib/flume/data

# 可选配置
agent.channels.ch1.capacity = 1000000
agent.channels.ch1.transactionCapacity = 10000
agent.channels.ch1.checkpointInterval = 30000
agent.channels.ch1.maxFileSize = 2146435071
agent.channels.ch1.minimumRequiredSpace = 524288000

# 适用场景：不允许数据丢失
# 缺点：性能较内存通道低
```

### 5.3 Kafka Channel

```properties
# Kafka 通道，使用 Kafka 作为存储
agent.channels.ch1.type = org.apache.flume.channel.kafka.KafkaChannel
agent.channels.ch1.kafka.bootstrap.servers = kafka1:9092,kafka2:9092
agent.channels.ch1.kafka.topic = flume-channel
agent.channels.ch1.kafka.consumer.group.id = flume-channel-group

# 可选配置
agent.channels.ch1.kafka.producer.acks = 1
agent.channels.ch1.kafka.consumer.auto.offset.reset = earliest
agent.channels.ch1.parseAsFlumeEvent = true

# 适用场景：高可用、高吞吐
# 优点：Kafka 的高可用性保证数据不丢失
```

### 5.4 JDBC Channel

```properties
# JDBC 通道，使用数据库存储
agent.channels.ch1.type = jdbc
agent.channels.ch1.jdbc.connection.url = jdbc:mysql://localhost:3306/flume
agent.channels.ch1.jdbc.driver.class = com.mysql.jdbc.Driver
agent.channels.ch1.jdbc.username = flume
agent.channels.ch1.jdbc.password = password

# 可选配置
agent.channels.ch1.jdbc.maximum.connections = 10
```

### 5.5 Channel 对比

| Channel 类型 | 持久化 | 性能 | 可靠性 | 适用场景 |
|-------------|--------|------|--------|----------|
| Memory | 否 | 高 | 低 | 允许丢失，追求性能 |
| File | 是 | 中 | 高 | 不允许丢失 |
| Kafka | 是 | 高 | 高 | 高可用场景 |
| JDBC | 是 | 低 | 高 | 小数据量，需要事务 |

---

## 第六章：Sink 详解

### 6.1 Logger Sink

```properties
# 日志输出，用于测试
agent.sinks.sink1.type = logger
agent.sinks.sink1.channel = ch1
agent.sinks.sink1.maxBytesToLog = 16
```

### 6.2 File Roll Sink

```properties
# 文件滚动 Sink
agent.sinks.sink1.type = file_roll
agent.sinks.sink1.channel = ch1
agent.sinks.sink1.sink.directory = /var/log/flume/output
agent.sinks.sink1.sink.rollInterval = 30
```

### 6.3 HDFS Sink

```properties
# HDFS Sink
agent.sinks.sink1.type = hdfs
agent.sinks.sink1.channel = ch1
agent.sinks.sink1.hdfs.path = hdfs://namenode:9000/flume/events/%Y/%m/%d
agent.sinks.sink1.hdfs.filePrefix = events-
agent.sinks.sink1.hdfs.fileSuffix = .log
agent.sinks.sink1.hdfs.fileType = DataStream

# 滚动配置
agent.sinks.sink1.hdfs.rollSize = 134217728  # 128MB
agent.sinks.sink1.hdfs.rollCount = 0
agent.sinks.sink1.hdfs.rollInterval = 0
agent.sinks.sink1.hdfs.batchSize = 1000

# 压缩配置
agent.sinks.sink1.hdfs.codeC = snappy
agent.sinks.sink1.hdfs.fileType = CompressedStream

# 其他配置
agent.sinks.sink1.hdfs.writeFormat = Text
agent.sinks.sink1.hdfs.callTimeout = 30000
agent.sinks.sink1.hdfs.useLocalTimeStamp = true
agent.sinks.sink1.hdfs.round = true
agent.sinks.sink1.hdfs.roundValue = 10
agent.sinks.sink1.hdfs.roundUnit = minute
```

### 6.4 HBase Sink

```properties
# HBase Sink
agent.sinks.sink1.type = hbase
agent.sinks.sink1.channel = ch1
agent.sinks.sink1.table = flume_events
agent.sinks.sink1.columnFamily = info
agent.sinks.sink1.serializer = org.apache.flume.sink.hbase.RegexHbaseEventSerializer
agent.sinks.sink1.serializer.regex = (.+)
agent.sinks.sink1.serializer.colNames = ROW_KEY,data
agent.sinks.sink1.batchSize = 100
```

### 6.5 Kafka Sink

```properties
# Kafka Sink
agent.sinks.sink1.type = org.apache.flume.sink.kafka.KafkaSink
agent.sinks.sink1.channel = ch1
agent.sinks.sink1.kafka.bootstrap.servers = kafka1:9092,kafka2:9092
agent.sinks.sink1.kafka.topic = flume-sink-topic
agent.sinks.sink1.kafka.flumeBatchSize = 100
agent.sinks.sink1.kafka.producer.acks = 1
agent.sinks.sink1.kafka.producer.linger.ms = 1
agent.sinks.sink1.kafka.producer.compression.type = snappy

# 动态 Topic
agent.sinks.sink1.useFlumeEventFormat = false
agent.sinks.sink1.topicHeader = topic
agent.sinks.sink1.defaultTopic = default-topic
```

### 6.6 Avro Sink

```properties
# Avro Sink，用于 Agent 级联
agent.sinks.sink1.type = avro
agent.sinks.sink1.channel = ch1
agent.sinks.sink1.hostname = downstream.host
agent.sinks.sink1.port = 41414
agent.sinks.sink1.batch-size = 100
agent.sinks.sink1.connect-timeout = 20000
agent.sinks.sink1.request-timeout = 20000
```

### 6.7 Elasticsearch Sink

```properties
# Elasticsearch Sink
agent.sinks.sink1.type = org.apache.flume.sink.elasticsearch.ElasticSearchSink
agent.sinks.sink1.channel = ch1
agent.sinks.sink1.hostNames = es1:9300,es2:9300
agent.sinks.sink1.indexName = flume
agent.sinks.sink1.indexType = logs
agent.sinks.sink1.clusterName = elasticsearch
agent.sinks.sink1.batchSize = 100
agent.sinks.sink1.ttl = 5d
agent.sinks.sink1.serializer = org.apache.flume.sink.elasticsearch.ElasticSearchLogStashEventSerializer
```

### 6.8 HTTP Sink

```properties
# HTTP Sink
agent.sinks.sink1.type = http
agent.sinks.sink1.channel = ch1
agent.sinks.sink1.endpoint = http://api.example.com/events
agent.sinks.sink1.connectTimeout = 5000
agent.sinks.sink1.requestTimeout = 5000
agent.sinks.sink1.contentTypeHeader = application/json
agent.sinks.sink1.batchSize = 100
```

---

## 第七章：高级特性

### 7.1 Interceptor（拦截器）

```properties
# 内置拦截器

# 1. Timestamp Interceptor - 添加时间戳
agent.sources.src1.interceptors = i1
agent.sources.src1.interceptors.i1.type = timestamp
agent.sources.src1.interceptors.i1.preserveExisting = false

# 2. Host Interceptor - 添加主机名
agent.sources.src1.interceptors = i2
agent.sources.src1.interceptors.i2.type = host
agent.sources.src1.interceptors.i2.useIP = false
agent.sources.src1.interceptors.i2.hostHeader = hostname

# 3. Static Interceptor - 添加静态 Header
agent.sources.src1.interceptors = i3
agent.sources.src1.interceptors.i3.type = static
agent.sources.src1.interceptors.i3.key = datacenter
agent.sources.src1.interceptors.i3.value = DC1

# 4. Regex Filtering Interceptor - 正则过滤
agent.sources.src1.interceptors = i4
agent.sources.src1.interceptors.i4.type = regex_filter
agent.sources.src1.interceptors.i4.regex = .*ERROR.*
agent.sources.src1.interceptors.i4.excludeEvents = false

# 5. Regex Extractor Interceptor - 正则提取
agent.sources.src1.interceptors = i5
agent.sources.src1.interceptors.i5.type = regex_extractor
agent.sources.src1.interceptors.i5.regex = (\\d\\d\\d\\d)-(\\d\\d)-(\\d\\d)
agent.sources.src1.interceptors.i5.serializers = s1 s2 s3
agent.sources.src1.interceptors.i5.serializers.s1.name = year
agent.sources.src1.interceptors.i5.serializers.s2.name = month
agent.sources.src1.interceptors.i5.serializers.s3.name = day
```

### 7.2 Channel Selector

```properties
# Replicating Channel Selector（默认）
# 复制 Event 到所有 Channel
agent.sources.src1.selector.type = replicating
agent.sources.src1.channels = ch1 ch2 ch3

# Multiplexing Channel Selector
# 根据 Header 路由到不同 Channel
agent.sources.src1.selector.type = multiplexing
agent.sources.src1.selector.header = log_type
agent.sources.src1.selector.mapping.info = ch1
agent.sources.src1.selector.mapping.error = ch2
agent.sources.src1.selector.mapping.warn = ch3
agent.sources.src1.selector.default = ch1
```

### 7.3 Sink Processor

```properties
# Default Sink Processor（默认）
agent.sinkgroups = g1
agent.sinkgroups.g1.sinks = k1 k2 k3
agent.sinkgroups.g1.processor.type = default

# Failover Sink Processor
agent.sinkgroups.g1.processor.type = failover
agent.sinkgroups.g1.processor.priority.k1 = 5
agent.sinkgroups.g1.processor.priority.k2 = 10
agent.sinkgroups.g1.processor.priority.k3 = 15
agent.sinkgroups.g1.processor.maxpenalty = 30000

# Load Balancing Sink Processor
agent.sinkgroups.g1.processor.type = load_balance
agent.sinkgroups.g1.processor.backoff = true
agent.sinkgroups.g1.processor.selector = round_robin
# 可选: random, round_robin
```

### 7.4 多级 Agent 架构

```
多级 Agent 架构
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  第一级：采集 Agent                                          │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  Agent 1 (Web Server 1)                             │    │
│  │  Source: Exec (tail -F)                             │    │
│  │  Channel: Memory                                    │    │
│  │  Sink: Avro → Collector                             │    │
│  └─────────────────────────────────────────────────────┘    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  Agent 2 (Web Server 2)                             │    │
│  │  Source: Exec (tail -F)                             │    │
│  │  Channel: Memory                                    │    │
│  │  Sink: Avro → Collector                             │    │
│  └─────────────────────────────────────────────────────┘    │
│                           │                                 │
│                           ▼                                 │
│  第二级：聚合 Agent                                          │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  Collector Agent                                    │    │
│  │  Source: Avro                                       │    │
│  │  Channel: File                                      │    │
│  │  Sink: HDFS / Kafka / HBase                         │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

```properties
# 采集 Agent 配置
agent.sources = src1
agent.channels = ch1
agent.sinks = sink1

agent.sources.src1.type = exec
agent.sources.src1.command = tail -F /var/log/app.log
agent.sources.src1.channels = ch1

agent.channels.ch1.type = memory
agent.channels.ch1.capacity = 1000

agent.sinks.sink1.type = avro
agent.sinks.sink1.channel = ch1
agent.sinks.sink1.hostname = collector.host
agent.sinks.sink1.port = 41414

# 聚合 Agent 配置
agent.sources = src1
agent.channels = ch1
agent.sinks = sink1

agent.sources.src1.type = avro
agent.sources.src1.bind = 0.0.0.0
agent.sources.src1.port = 41414
agent.sources.src1.channels = ch1

agent.channels.ch1.type = file
agent.channels.ch1.checkpointDir = /var/lib/flume/checkpoint
agent.channels.ch1.dataDirs = /var/lib/flume/data

agent.sinks.sink1.type = hdfs
agent.sinks.sink1.channel = ch1
agent.sinks.sink1.hdfs.path = hdfs://namenode:9000/flume/%Y/%m/%d
```

---

## 第八章：监控与运维

### 8.1 JMX 监控

```bash
# 启动时启用 JMX
flume-ng agent \
  --name agent \
  --conf $FLUME_HOME/conf \
  --conf-file flume.conf \
  -Dcom.sun.management.jmxremote \
  -Dcom.sun.management.jmxremote.port=5445 \
  -Dcom.sun.management.jmxremote.authenticate=false \
  -Dcom.sun.management.jmxremote.ssl=false

# 使用 JConsole 连接
jconsole localhost:5445
```

### 8.2 Ganglia 监控

```properties
# 配置 Ganglia 监控
agent.sinks.monitoringSink.type = ganglia
agent.sinks.monitoringSink.hosts = ganglia-host:8649
agent.sinks.monitoringSink.pollFrequency = 60
```

### 8.3 常用监控指标

```
监控指标
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  Source 指标                                                │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • OpenConnectionCount                               │    │
│  │  • AppendAcceptedCount                               │    │
│  │  • AppendBatchAcceptedCount                          │    │
│  │  • EventAcceptedCount                                │    │
│  │  • EventReceivedCount                                │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Channel 指标                                               │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • ChannelSize                                       │    │
│  │  • ChannelFillPercentage                             │    │
│  │  • PutSuccessCount                                   │    │
│  │  • TakeSuccessCount                                  │    │
│  │  • PutAttemptCount                                   │    │
│  │  • TakeAttemptCount                                  │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Sink 指标                                                  │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • ConnectionCreatedCount                            │    │
│  │  • ConnectionClosedCount                             │    │
│  │  • ConnectionFailedCount                             │    │
│  │  • DrainSuccessCount                                 │    │
│  │  • DrainAttemptCount                                 │    │
│  │  • EventDrainSuccessCount                            │    │
│  │  • EventDrainAttemptCount                            │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 8.4 日志配置

```properties
# log4j.properties
flume.root.logger=INFO,LOGFILE

flume.log.dir=/var/log/flume
flume.log.file=flume.log

log4j.logger.org.apache.flume.lifecycle=INFO
log4j.logger.org.apache.flume.node=INFO
log4j.logger.org.apache.flume.source=INFO
log4j.logger.org.apache.flume.sink=INFO
log4j.logger.org.apache.flume.channel=INFO
```

### 8.5 常见问题处理

```bash
# 1. Channel 满了
# 增加 Channel 容量或增加 Sink 消费速度
agent.channels.ch1.capacity = 100000
agent.sinks.sink1.batchSize = 1000

# 2. Sink 写入失败
# 检查网络连接
# 增加重试次数
agent.sinks.sink1.maxAttempts = 5

# 3. 内存不足
# 调整 JVM 参数
export JAVA_OPTS="-Xms512m -Xmx2048m"

# 4. 文件句柄耗尽
# 增加 ulimit
ulimit -n 65535
```

---

## 第九章：实战案例

### 9.1 日志采集到 HDFS

```properties
# 采集 Nginx 日志到 HDFS
agent.sources = nginx-source
agent.channels = file-channel
agent.sinks = hdfs-sink

# Source
agent.sources.nginx-source.type = exec
agent.sources.nginx-source.command = tail -F /var/log/nginx/access.log
agent.sources.nginx-source.channels = file-channel
agent.sources.nginx-source.interceptors = i1 i2
agent.sources.nginx-source.interceptors.i1.type = timestamp
agent.sources.nginx-source.interceptors.i2.type = host

# Channel
agent.channels.file-channel.type = file
agent.channels.file-channel.checkpointDir = /var/lib/flume/checkpoint
agent.channels.file-channel.dataDirs = /var/lib/flume/data
agent.channels.file-channel.capacity = 100000

# Sink
agent.sinks.hdfs-sink.type = hdfs
agent.sinks.hdfs-sink.channel = file-channel
agent.sinks.hdfs-sink.hdfs.path = hdfs://namenode:9000/logs/nginx/%Y/%m/%d
agent.sinks.hdfs-sink.hdfs.filePrefix = nginx-
agent.sinks.hdfs-sink.hdfs.fileSuffix = .log
agent.sinks.hdfs-sink.hdfs.fileType = DataStream
agent.sinks.hdfs-sink.hdfs.writeFormat = Text
agent.sinks.hdfs-sink.hdfs.rollSize = 134217728
agent.sinks.hdfs-sink.hdfs.rollInterval = 0
agent.sinks.hdfs-sink.hdfs.rollCount = 0
agent.sinks.hdfs-sink.hdfs.batchSize = 1000
agent.sinks.hdfs-sink.hdfs.useLocalTimeStamp = true
```

### 9.2 日志采集到 Kafka

```properties
# 采集应用日志到 Kafka
agent.sources = app-source
agent.channels = memory-channel
agent.sinks = kafka-sink

# Source
agent.sources.app-source.type = taildir
agent.sources.app-source.filegroups = f1
agent.sources.app-source.filegroups.f1 = /var/log/app/.*.log
agent.sources.app-source.positionFile = /var/lib/flume/taildir_position.json
agent.sources.app-source.channels = memory-channel

# Channel
agent.channels.memory-channel.type = memory
agent.channels.memory-channel.capacity = 10000
agent.channels.memory-channel.transactionCapacity = 1000

# Sink
agent.sinks.kafka-sink.type = org.apache.flume.sink.kafka.KafkaSink
agent.sinks.kafka-sink.channel = memory-channel
agent.sinks.kafka-sink.kafka.bootstrap.servers = kafka1:9092,kafka2:9092
agent.sinks.kafka-sink.kafka.topic = app-logs
agent.sinks.kafka-sink.kafka.flumeBatchSize = 100
agent.sinks.kafka-sink.kafka.producer.acks = 1
agent.sinks.kafka-sink.kafka.producer.compression.type = snappy
```

### 9.3 多级日志聚合

```properties
# 第一级：采集 Agent
agent.sources = tail-source
agent.channels = mem-channel
agent.sinks = avro-sink

agent.sources.tail-source.type = exec
agent.sources.tail-source.command = tail -F /var/log/app.log
agent.sources.tail-source.channels = mem-channel

agent.channels.mem-channel.type = memory
agent.channels.mem-channel.capacity = 1000

agent.sinks.avro-sink.type = avro
agent.sinks.avro-sink.channel = mem-channel
agent.sinks.avro-sink.hostname = collector1
agent.sinks.avro-sink.port = 41414

# Sink Group 配置
agent.sinkgroups = g1
agent.sinkgroups.g1.sinks = avro-sink1 avro-sink2
agent.sinkgroups.g1.processor.type = load_balance
agent.sinkgroups.g1.processor.selector = round_robin

agent.sinks.avro-sink1.type = avro
agent.sinks.avro-sink1.channel = mem-channel
agent.sinks.avro-sink1.hostname = collector1
agent.sinks.avro-sink1.port = 41414

agent.sinks.avro-sink2.type = avro
agent.sinks.avro-sink2.channel = mem-channel
agent.sinks.avro-sink2.hostname = collector2
agent.sinks.avro-sink2.port = 41414
```

### 9.4 日志分类处理

```properties
# 根据日志级别分类处理
agent.sources = log-source
agent.channels = info-channel error-channel
agent.sinks = info-sink error-sink

# Source
agent.sources.log-source.type = exec
agent.sources.log-source.command = tail -F /var/log/app.log
agent.sources.log-source.channels = info-channel error-channel
agent.sources.log-source.selector.type = multiplexing
agent.sources.log-source.selector.header = level
agent.sources.log-source.selector.mapping.INFO = info-channel
agent.sources.log-source.selector.mapping.DEBUG = info-channel
agent.sources.log-source.selector.mapping.ERROR = error-channel
agent.sources.log-source.selector.mapping.WARN = error-channel

# Interceptor 提取日志级别
agent.sources.log-source.interceptors = i1
agent.sources.log-source.interceptors.i1.type = regex_extractor
agent.sources.log-source.interceptors.i1.regex = ^(INFO|DEBUG|ERROR|WARN)
agent.sources.log-source.interceptors.i1.serializers = s1
agent.sources.log-source.interceptors.i1.serializers.s1.name = level

# Info Channel & Sink
agent.channels.info-channel.type = memory
agent.channels.info-channel.capacity = 1000

agent.sinks.info-sink.type = hdfs
agent.sinks.info-sink.channel = info-channel
agent.sinks.info-sink.hdfs.path = hdfs://namenode:9000/logs/info/%Y/%m/%d

# Error Channel & Sink
agent.channels.error-channel.type = file
agent.channels.error-channel.checkpointDir = /var/lib/flume/error-checkpoint
agent.channels.error-channel.dataDirs = /var/lib/flume/error-data

agent.sinks.error-sink.type = hdfs
agent.sinks.error-sink.channel = error-channel
agent.sinks.error-sink.hdfs.path = hdfs://namenode:9000/logs/error/%Y/%m/%d
```

---

## 第十章：最佳实践

### 10.1 配置最佳实践

```properties
# 1. 生产环境使用 File Channel 或 Kafka Channel
agent.channels.ch1.type = file
agent.channels.ch1.checkpointDir = /data/flume/checkpoint
agent.channels.ch1.dataDirs = /data/flume/data

# 2. 合理设置 Channel 容量
agent.channels.ch1.capacity = 1000000
agent.channels.ch1.transactionCapacity = 10000

# 3. 使用批量处理
agent.sinks.sink1.batchSize = 1000
agent.sinks.sink1.hdfs.batchSize = 1000

# 4. 配置合理的滚动策略
agent.sinks.sink1.hdfs.rollSize = 134217728  # 128MB
agent.sinks.sink1.hdfs.rollInterval = 3600   # 1小时

# 5. 启用压缩
agent.sinks.sink1.hdfs.codeC = snappy
agent.sinks.sink1.kafka.producer.compression.type = snappy
```

### 10.2 高可用配置

```properties
# 1. 多级 Agent 架构
# 2. Sink Group 故障转移
agent.sinkgroups.g1.processor.type = failover
agent.sinkgroups.g1.processor.priority.k1 = 5
agent.sinkgroups.g1.processor.priority.k2 = 10

# 3. 使用 Kafka Channel 提高可用性
agent.channels.ch1.type = org.apache.flume.channel.kafka.KafkaChannel
agent.channels.ch1.kafka.topic = flume-channel
agent.channels.ch1.kafka.bootstrap.servers = kafka1:9092,kafka2:9092,kafka3:9092
```

### 10.3 性能优化

```properties
# 1. 增加批量大小
agent.sinks.sink1.batchSize = 1000

# 2. 使用 Memory Channel（允许少量丢失）
agent.channels.ch1.type = memory
agent.channels.ch1.capacity = 100000

# 3. 增加 JVM 内存
export JAVA_OPTS="-Xms2g -Xmx4g -XX:+UseG1GC"

# 4. 优化 HDFS Sink
agent.sinks.sink1.hdfs.callTimeout = 30000
agent.sinks.sink1.hdfs.idleTimeout = 600

# 5. 使用多个 Sink
agent.sinks.sink1.type = hdfs
agent.sinks.sink2.type = hdfs
agent.sinkgroups.g1.sinks = sink1 sink2
agent.sinkgroups.g1.processor.type = load_balance
```

### 10.4 Flume 学习路径

```
Flume 学习路径
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  初级 (1-2周)                                                │
│  ├── Flume 基础概念与架构                                    │
│  ├── 单机安装与配置                                          │
│  ├── Source、Channel、Sink 基础                             │
│  ├── 简单日志采集案例                                        │
│  └── 命令行工具使用                                          │
│                                                             │
│  中级 (2-3周)                                                │
│  ├── 多种 Source 类型                                        │
│  ├── Channel 类型与选择                                      │
│  ├── 多种 Sink 类型                                          │
│  ├── Interceptor 使用                                        │
│  ├── Channel Selector                                        │
│  └── Sink Processor                                          │
│                                                             │
│  高级 (3-4周)                                                │
│  ├── 多级 Agent 架构                                         │
│  ├── 高可用配置                                              │
│  ├── 性能优化                                                │
│  ├── 监控与告警                                              │
│  └── 自定义组件开发                                          │
│                                                             │
│  专家 (持续学习)                                             │
│  ├── 源码分析                                                │
│  ├── 大规模集群运维                                          │
│  ├── 与其他组件集成                                          │
│  └── 企业级架构设计                                          │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
