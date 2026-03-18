# Kafka 消息队列 - 从零基础到专家

## 目录

- [第一章：Kafka 概述](#第一章kafka-概述)
- [第二章：Kafka 核心概念](#第二章kafka-核心概念)
- [第三章：Kafka 集群部署](#第三章kafka-集群部署)
- [第四章：Kafka 生产者开发](#第四章kafka-生产者开发)
- [第五章：Kafka 消费者开发](#第五章kafka-消费者开发)
- [第六章：Kafka 高级特性](#第六章kafka-高级特性)
- [第七章：Kafka 性能优化](#第七章kafka-性能优化)
- [第八章：Kafka 监控与运维](#第八章kafka-监控与运维)
- [第九章：Kafka 生态集成](#第九章kafka-生态集成)
- [第十章：Kafka 最佳实践](#第十章kafka-最佳实践)

---

## 第一章：Kafka 概述

### 1.1 什么是 Kafka？

Apache Kafka 是一个分布式流处理平台，最初由 LinkedIn 开发，现已成为 Apache 顶级项目。它是一个高性能、高吞吐量、可持久化的分布式消息队列系统。

```
Kafka 定位
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                   Kafka 核心能力                      │    │
│  ├─────────────────────────────────────────────────────┤    │
│  │                                                     │    │
│  │  ┌─────────┐  ┌─────────┐  ┌─────────┐          │    │
│  │  │ 消息队列 │  │ 流处理   │  │ 存储系统 │          │    │
│  │  │         │  │         │  │         │          │    │
│  │  └─────────┘  └─────────┘  └─────────┘          │    │
│  │                                                     │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.2 Kafka 架构

```
Kafka 架构图
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│                      ZooKeeper 集群                          │
│  ┌──────────┐   ┌──────────┐   ┌──────────┐             │
│  │  ZooKeeper│   │  ZooKeeper│   │  ZooKeeper│            │
│  │  (Leader) │   │ (Follower)│   │ (Follower)│            │
│  └──────────┘   └──────────┘   └──────────┘             │
│                         │                                   │
│                         ▼                                   │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                  Kafka 集群                          │    │
│  │                                                     │    │
│  │   ┌─────────────────────────────────────────────┐  │    │
│  │   │              Broker (代理节点)                │  │    │
│  │   │  ┌────────┐  ┌────────┐  ┌────────┐      │  │    │
│  │   │  │ Broker1│  │ Broker2│  │ Broker3│      │  │    │
│  │   │  │Topic-P0│  │Topic-P1│  │Topic-P2│      │  │    │
│  │   │  │Topic-P1│  │Topic-P2│  │Topic-P0│      │  │    │
│  │   │  │Topic-P2│  │Topic-P0│  │Topic-P1│      │  │    │
│  │   │  └────────┘  └────────┘  └────────┘      │  │    │
│  │   └─────────────────────────────────────────────┘  │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                   │
│     ┌───────────────────┼───────────────────┐              │
│     ▼                   ▼                   ▼                │
│  ┌──────────┐      ┌──────────┐      ┌──────────┐       │
│  │ Producer │      │ Producer │      │ Producer │       │
│  │ (生产者)  │      │ (生产者)  │      │ (生产者)  │       │
│  └──────────┘      └──────────┘      └──────────┘       │
│                         │                                   │
│     ┌───────────────────┼───────────────────┐              │
│     ▼                   ▼                   ▼                │
│  ┌──────────┐      ┌──────────┐      ┌──────────┐       │
│  │ Consumer │      │ Consumer │      │ Consumer │       │
│  │ (消费者)  │      │ (消费者)  │      │ (消费者)  │       │
│  └──────────┘      └──────────┘      └──────────┘       │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.3 Kafka 核心特性

```
Kafka 核心特性
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 高吞吐量                                                │
│     - 单机可达百万级消息/秒                                 │
│     - 顺序写入，零拷贝技术                                  │
│     - 批量处理和压缩                                       │
│                                                             │
│  2. 持久化                                                  │
│     - 消息持久化到磁盘                                      │
│     - 可配置保留策略                                        │
│     - 支持消息回溯                                          │
│                                                             │
│  3. 分布式                                                  │
│     - 分区机制                                              │
│     - 副本机制                                              │
│     - Leader/Follower 选举                                  │
│                                                             │
│  4. 伸缩性                                                  │
│     - 支持动态扩展分区                                      │
│     - 支持动态增减 Broker                                   │
│                                                             │
│  5. 可靠性                                                  │
│     - 多副本机制                                            │
│     - ISR 同步机制                                          │
│     - ACK 确认机制                                          │
│                                                             │
│  6. 兼容性                                                  │
│     - 丰富的客户端 SDK                                       │
│     - 生态丰富                                              │
│     - 成熟稳定                                              │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.4 Kafka 版本与演进

| 版本 | 时间 | 主要特性 |
|------|------|----------|
| Kafka 0.8 | 2014 | 基础版本，复制机制引入 |
| Kafka 0.9 | 2015 | 安全机制，Consumer 重新设计 |
| Kafka 0.10 | 2016 | Streams API 引入 |
| Kafka 0.11 | 2017 | Exactly Once 语义 |
| Kafka 1.0/2.0 | 2017-2018 | Streams 改进 |
| Kafka 2.0+ | 2018+ | 性能优化，KRaft 模式 |

---

## 第二章：Kafka 核心概念

### 2.1 核心概念

```
Kafka 核心概念
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  Broker (代理节点)                                          │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • Kafka 集群中的每个服务器                           │    │
│  │  • 负责消息存储和处理                                 │    │
│  │  • 接收生产者的消息                                   │    │
│  │  • 向消费者提供消息                                   │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Topic (主题)                                               │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 消息的分类主题                                     │    │
│  │  • 生产者和消费者通过 Topic 进行交互                   │    │
│  │  • 每个 Topic 可以有多个分区                         │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Partition (分区)                                           │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • Topic 的物理分组                                   │    │
│  │  • 每个分区是一个有序队列                             │    │
│  │  • 每条消息有唯一序号（offset）                       │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Producer (生产者)                                          │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 负责发布消息到 Topic                              │    │
│  │  • 可指定分区或使用负载均衡策略                       │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Consumer (消费者)                                          │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 负责订阅 Topic 并消费消息                         │    │
│  │  • 消费者组机制实现负载均衡                           │    │
│  │  • 通过 offset 追踪消费进度                         │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Replication (副本)                                          │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 分区的副本机制                                     │    │
│  │  • 提高可靠性                                         │    │
│  │  • ISR (In-Sync Replicas) 同步策略                   │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Offset (偏移量)                                            │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 消息在分区中的唯一序号                             │    │
│  │  • 消费者通过 offset 追踪消费位置                     │    │
│  │  • 可以手动控制 offset 实现消息回溯                   │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.2 分区与副本机制

```
分区副本分配策略
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  Topic: orders  (3 分区, 3 副本)                           │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                  Broker 1                            │    │
│  │  ┌─────────────┐                                    │    │
│  │  │ Partition 0 │ (Leader)                            │    │
│  │  └─────────────┘                                    │    │
│  │  ┌─────────────┐  ┌─────────────┐                 │    │
│  │  │ Partition 1 │  │ Partition 2 │ (Follower)       │    │
│  │  │ (Follower)  │  │            │                   │    │
│  │  └─────────────┘  └─────────────┘                 │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                  Broker 2                            │    │
│  │  ┌─────────────┐  ┌─────────────┐                 │    │
│  │  │ Partition 0 │  │ Partition 1 │ (Leader)       │    │
│  │  │ (Follower)  │  │            │                   │    │
│  │  └─────────────┘  └─────────────┘                 │    │
│  │  ┌─────────────┐                                   │    │
│  │  │ Partition 2 │ (Leader)                          │    │
│  │  └─────────────┘                                   │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                  Broker 3                            │    │
│  │  ┌─────────────┐  ┌─────────────┐                 │    │
│  │  │ Partition 1 │  │ Partition 2 │ (Follower)       │    │
│  │  │ (Leader)    │  │            │                   │    │
│  │  └─────────────┘  └─────────────┘                 │    │
│  │  ┌─────────────┐                                   │    │
│  │  │ Partition 0 │ (Follower)                        │    │
│  │  └─────────────┘                                   │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  每个分区的多个副本中有一个 Leader，其他为 Follower         │
│  所有读写操作都通过 Leader 完成                             │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.3 消息写入流程

```
Producer 消息发送流程
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 创建消息                                                │
│     ┌──────────┐                                           │
│     │ Producer │ ──── ProducerRecord(topic, value)        │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  2. 序列化                                                 │
│     ┌──────────┐                                           │
│     │ Serializer│ ──── 序列化为字节数组                    │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  3. 分区计算                                               │
│     ┌──────────┐                                           │
│     │ Partitioner│ ──── 确定分区                           │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  4. 构建批次                                                │
│     ┌──────────────────────────────────┐                  │
│     │  Topic-Partition → Batch        │                  │
│     │  [msg1, msg2, msg3, ...]       │                  │
│     └──────────────────────────────────┘                  │
│            │                                                │
│            ▼                                                │
│  5. 发送到 Broker                                          │
│     ┌──────────┐                                           │
│     │   Broker │ ──── Leader 分区                          │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  6. ACK 确认                                              │
│     ┌──────────┐                                           │
│     │   ACK    │ ──── acks=0/1/all                       │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  7. 返回结果                                               │
│     ┌──────────┐                                           │
│     │ RecordMeta│ ──── offset, partition                  │
│     └──────────┘                                           │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.4 消息消费流程

```
Consumer 消费流程
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 订阅 Topic                                             │
│     ┌──────────┐                                           │
│     │ Consumer │ ──── subscribe("topic")                  │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  2. 拉取数据                                               │
│     ┌──────────┐                                           │
│     │  poll()  │ ──── 从 Leader 拉取数据                 │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  3. 反序列化                                               │
│     ┌──────────┐                                           │
│     │Deserializer│ ──── 反序列化为对象                    │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  4. 处理消息                                               │
│     ┌──────────┐                                           │
│     │  Process │ ──── 业务处理                            │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  5. 提交 Offset                                            │
│     ┌──────────┐                                           │
│     │ commit │ ──── 同步/异步提交                         │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  6. 继续拉取                                               │
│     ┌──────────┐                                           │
│     │  poll()  │ ──── 循环拉取                            │
│     └──────────┘                                           │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第三章：Kafka 集群部署

### 3.1 单机部署

```bash
# 1. 下载 Kafka
wget https://downloads.apache.org/kafka/3.6.1/kafka_2.13-3.6.1.tgz
tar -xzf kafka_2.13-3.6.1.tgz -C /usr/local/
ln -s /usr/local/kafka_2.13-3.6.1 /usr/local/kafka

# 2. 启动 ZooKeeper
cd /usr/local/kafka
bin/zookeeper-server-start.sh config/zookeeper.properties

# 3. 启动 Kafka Broker
bin/kafka-server-start.sh config/server.properties

# 4. 创建 Topic
bin/kafka-topics.sh --create \
  --topic test-topic \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1

# 5. 查看 Topic
bin/kafka-topics.sh --describe \
  --topic test-topic \
  --bootstrap-server localhost:9092

# 6. 生产消息
bin/kafka-console-producer.sh \
  --topic test-topic \
  --bootstrap-server localhost:9092

# 7. 消费消息
bin/kafka-console-consumer.sh \
  --topic test-topic \
  --from-beginning \
  --bootstrap-server localhost:9092
```

### 3.2 集群部署

```properties
# server.properties 配置

# Broker ID（每个节点唯一）
broker.id=0

# 监听地址
listeners=PLAINTEXT://localhost:9092

# ZooKeeper 连接
zookeeper.connect=zk1:2181,zk2:2181,zk3:2181/kafka

# 日志目录
log.dirs=/data/kafka/logs

# Topic 默认配置
num.network.threads=3
num.io.threads=8
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600

# 分区和副本配置
num.partitions=3
default.replication.factor=1

# 日志保留配置
log.retention.hours=168
log.retention.check.interval.ms=300000
log.segment.bytes=1073741824

# 副本配置
replica.lag.time.max.ms=30000
replica.socket.timeout.ms=30000
replica.socket.receive.buffer.bytes=65536

# 压缩配置
compression.type=producer
```

### 3.3 生产环境配置

```properties
# server.properties 生产环境配置

# Broker ID
broker.id=1

# 监听地址（内网+外网）
listeners=PLAINTEXT://内网IP:9092
advertised.listeners=PLAINTEXT://外网IP:9092

# ZooKeeper
zookeeper.connect=zookeeper1:2181,zookeeper2:2181,zookeeper3:2181/kafka

# 内存配置
heap.opts=-Xmx8g -Xms8g

# 网络和线程
num.network.threads=9
num.io.threads=24
socket.send.buffer.bytes=1048576
socket.receive.buffer.bytes=1048576
socket.request.max.bytes=104857600

# 日志配置
log.dirs=/data1/kafka,/data2/kafka,/data3/kafka
num.partitions=6
default.replication.factor=3

# 副本配置
min.insync.replicas=2
replica.lag.time.max.ms=30000

# 清理配置
log.retention.hours=168
log.retention.check.interval.ms=300000
log.segment.bytes=536870912
log.cleanup.policy=delete
log.cleaner.enable=true

# 压缩
compression.type=lz4

# 安全配置（可选）
# security.inter.broker.protocol=SSL
# ssl.keystore.location=/path/to/keystore
# ssl.keystore.password=password
```

### 3.4 KRaft 模式（Kafka 3.x）

```properties
# Kafka 3.x 使用 KRaft 模式无需 ZooKeeper

# 生成集群 ID
KAFKA_CLUSTER_ID=$(bin/kafka-storage.sh random-uuid)

# 格式化存储
bin/kafka-storage.sh format -t $KAFKA_CLUSTER_ID -c config/kraft/server.properties

# 启动 Kafka
bin/kafka-server-start.sh config/kraft/server.properties
```

```properties
# kraft/server.properties 配置
process.roles=broker,controller
node.id=1
listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
advertised.listeners=PLAINTEXT://localhost:9092
controller.quorum.voters=1@localhost:9093
controller.listener.names=CONTROLLER
log.dirs=/data/kafka/kraft-combined
```

---

## 第四章：Kafka 生产者开发

### 4.1 Java 生产者

```java
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.Future;

public class KafkaProducerDemo {
    
    private static final String TOPIC = "test-topic";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    
    public static void main(String[] args) {
        // 创建配置
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        
        // 可靠性配置
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        
        // 性能配置
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        
        // 超时配置
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);
        
        // 创建生产者
        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        
        try {
            // 发送消息 - 异步发送
            for (int i = 0; i < 100; i++) {
                String key = "key-" + i;
                String value = "message-" + i;
                
                ProducerRecord<String, String> record = 
                    new ProducerRecord<>(TOPIC, key, value);
                
                // 回调方式发送
                producer.send(record, (metadata, exception) -> {
                    if (exception == null) {
                        System.out.println("Sent: key=" + key + 
                            ", partition=" + metadata.partition() + 
                            ", offset=" + metadata.offset());
                    } else {
                        exception.printStackTrace();
                    }
                });
            }
            
            // 同步发送
            ProducerRecord<String, String> syncRecord = 
                new ProducerRecord<>(TOPIC, "sync-key", "sync-value");
            Future<RecordMetadata> future = producer.send(syncRecord);
            RecordMetadata metadata = future.get();
            System.out.println("Sync sent: " + metadata.offset());
            
            // 等待发送完成
            Thread.sleep(5000);
            
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            // 关闭生产者
            producer.close();
        }
    }
}
```

### 4.2 Spring Boot 集成

```java
// 配置类
@Configuration
public class KafkaProducerConfig {
    
    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;
    
    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.ACKS_CONFIG, "all");
        configProps.put(ProducerConfig.RETRIES_CONFIG, 3);
        configProps.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        configProps.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        configProps.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        return new DefaultKafkaProducerFactory<>(configProps);
    }
    
    @Bean
    public KafkaTemplate<String, String> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}

// 发送服务
@Service
public class KafkaMessageService {
    
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    
    // 异步发送
    public void sendMessage(String topic, String key, String value) {
        kafkaTemplate.send(topic, key, value)
            .whenComplete((result, ex) -> {
                if (ex == null) {
                    System.out.println("Sent: " + result.getRecordMetadata());
                } else {
                    ex.printStackTrace();
                }
            });
    }
    
    // 同步发送
    public SendResult<String, String> sendMessageSync(String topic, String key, String value) 
            throws ExecutionException, InterruptedException {
        return kafkaTemplate.send(topic, key, value).get();
    }
    
    // 批量发送
    public void sendBatch(String topic, List<String> messages) {
        List<ProducerRecord<String, String>> records = messages.stream()
            .map(msg -> new ProducerRecord<>(topic, msg))
            .collect(Collectors.toList());
        
        kafkaTemplate.send(records).whenComplete((results, ex) -> {
            results.forEach(r -> System.out.println(r.getRecordMetadata()));
        });
    }
}
```

### 4.3 自定义分区器

```java
import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.utils.Utils;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

public class CustomPartitioner implements Partitioner {
    
    private final AtomicInteger counter = new AtomicInteger(0);
    
    @Override
    public int partition(String topic, Object key, byte[] keyBytes, 
                         Object value, byte[] valueBytes, Cluster cluster) {
        
        List<PartitionInfo> partitions = cluster.partitionsForTopic(topic);
        int numPartitions = partitions.size();
        
        // 没有 key 时使用轮询
        if (keyBytes == null) {
            int count = counter.getAndIncrement();
            return count % numPartitions;
        }
        
        // 有 key 时使用 hash
        return Math.abs(Utils.murmur2(keyBytes)) % numPartitions;
    }
    
    @Override
    public void close() {
    }
    
    @Override
    public void configure(Map<String, ?> configs) {
    }
}
```

### 4.4 拦截器

```java
import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.util.Map;

public class ProducerInterceptorDemo implements ProducerInterceptor<String, String> {
    
    private long sendSuccess = 0;
    private long sendFailure = 0;
    
    @Override
    public ProducerRecord<String, String> onSend(ProducerRecord<String, String> record) {
        // 可以在发送前修改记录
        String modifiedValue = "intercepted-" + record.value();
        return new ProducerRecord<>(
            record.topic(),
            record.partition(),
            record.timestamp(),
            record.key(),
            modifiedValue,
            record.headers()
        );
    }
    
    @Override
    public void onAcknowledgement(RecordMetadata metadata, Exception exception) {
        if (exception == null) {
            sendSuccess++;
        } else {
            sendFailure++;
        }
    }
    
    @Override
    public void close() {
        System.out.println("Success: " + sendSuccess + ", Failure: " + sendFailure);
    }
    
    @Override
    public void configure(Map<String, ?> configs) {
    }
}
```

---

## 第五章：Kafka 消费者开发

### 5.1 Java 消费者

```java
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.*;

public class KafkaConsumerDemo {
    
    private static final String TOPIC = "test-topic";
    private static final String GROUP_ID = "my-consumer-group";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    
    public static void main(String[] args) {
        // 创建配置
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        
        // 偏移量管理
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 5000);
        
        // 消费配置
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10000);
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3000);
        
        // 创建消费者
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        
        // 订阅 Topic
        consumer.subscribe(Collections.singletonList(TOPIC));
        // 或使用正则订阅
        // consumer.subscribe(Pattern.compile("topic-.*"));
        
        try {
            while (true) {
                // 拉取消息
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                
                // 处理消息
                for (ConsumerRecord<String, String> record : records) {
                    System.out.println("Received: topic=" + record.topic() + 
                        ", partition=" + record.partition() + 
                        ", offset=" + record.offset() + 
                        ", key=" + record.key() + 
                        ", value=" + record.value());
                    
                    // 业务处理
                    processMessage(record);
                }
                
                // 手动提交偏移量（如果关闭了自动提交）
                // consumer.commitSync();
            }
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            consumer.close();
        }
    }
    
    private static void processMessage(ConsumerRecord<String, String> record) {
        // 业务逻辑处理
    }
}
```

### 5.2 消费者组

```
消费者组机制
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  Topic: test-topic (3 分区)                               │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐  │
│  │              Consumer Group: group1                   │  │
│  │  ┌─────────┐  ┌─────────┐  ┌─────────┐             │  │
│  │  │Consumer1│  │Consumer2│  │Consumer3│             │  │
│  │  │  P0     │  │  P1     │  │  P2     │             │  │
│  │  └─────────┘  └─────────┘  └─────────┘             │  │
│  └─────────────────────────────────────────────────────┘  │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐  │
│  │              Consumer Group: group2                   │  │
│  │  ┌─────────┐  ┌─────────┐                           │  │
│  │  │Consumer4│  │Consumer5│                           │  │
│  │  │  P0,P1 │  │  P2     │                           │  │
│  │  └─────────┘  └─────────┘                           │  │
│  └─────────────────────────────────────────────────────┘  │
│                                                             │
│  同一消费者组内：分区分配给不同消费者，实现负载均衡         │
│  不同消费者组：各自独立消费，互不影响                       │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 5.3 Spring Boot 消费者

```java
// 配置类
@Configuration
public class KafkaConsumerConfig {
    
    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;
    
    @Bean
    public ConsumerFactory<String, String> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "my-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
        return new DefaultKafkaConsumerFactory<>(props);
    }
    
    @Bean
    public KafkaListenerContainerFactory<ConcurrentMessageListenerContainer<String, String>> 
            kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.setConcurrency(3);
        factory.getContainerProperties().setPollTimeout(3000);
        return factory;
    }
}

// 消费者服务
@Service
public class KafkaConsumerService {
    
    // 简单监听
    @KafkaListener(topics = "test-topic", groupId = "my-group")
    public void listen(ConsumerRecord<String, String> record) {
        System.out.println("Received: " + record.value());
    }
    
    // 批量监听
    @KafkaListener(topics = "test-topic", groupId = "my-group")
    public void listenBatch(List<ConsumerRecord<String, String>> records) {
        for (ConsumerRecord<String, String> record : records) {
            System.out.println("Received: " + record.value());
        }
    }
    
    // 指定分区
    @KafkaListener(
        topicPartitions = {
            @TopicPartition(topic = "test-topic", partitions = {"0", "1"})
        },
        groupId = "my-group"
    )
    public void listenPartition(ConsumerRecord<String, String> record) {
        System.out.println("Partition: " + record.partition() + ", Value: " + record.value());
    }
    
    // 带Header
    @KafkaListener(topics = "test-topic")
    public void listenWithHeaders(
            @Payload String message,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {
        System.out.println("Partition: " + partition + ", Offset: " + offset + ", Message: " + message);
    }
}
```

### 5.4 偏移量管理

```java
// 手动提交偏移量
public class ManualOffsetCommit {
    
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);  // 关闭自动提交
        
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList("test-topic"));
        
        try {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                
                for (ConsumerRecord<String, String> record : records) {
                    processMessage(record);
                }
                
                // 同步提交
                consumer.commitSync();
                
                // 或异步提交
                consumer.commitAsync((offsets, ex) -> {
                    if (ex != null) {
                        System.out.println("Commit failed: " + ex.getMessage());
                    }
                });
            }
        } finally {
            consumer.close();
        }
    }
}

// 消费特定偏移量
public class SeekOffset {
    
    public static void main(String[] args) {
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList("test-topic"));
        
        // 消费到最早期
        consumer.seekToBeginning(consumer.assignment());
        
        // 消费到最新
        consumer.seekToEnd(consumer.assignment());
        
        // 消费特定偏移量
        consumer.seek(new TopicPartition("test-topic", 0), 100);
        
        // 从特定时间开始消费
        List<TopicPartition> partitions = consumer.assignment();
        consumer.seekToBeginning(partitions);
        
        // 获取消费进度
        for (TopicPartition partition : partitions) {
            long offset = consumer.position(partition);
            System.out.println("Partition: " + partition + ", Offset: " + offset);
        }
    }
}
```

---

## 第六章：Kafka 高级特性

### 6.1 事务

```java
// 生产者事务
public class KafkaTransactionProducer {
    
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        
        // 开启事务
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "my-transactional-id");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        
        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        producer.initTransactions();
        
        try {
            producer.beginTransaction();
            
            // 发送多条消息作为事务
            for (int i = 0; i < 10; i++) {
                producer.send(new ProducerRecord<>("topic1", "key-" + i, "value-" + i));
                producer.send(new ProducerRecord<>("topic2", "key-" + i, "value-" + i));
            }
            
            producer.commitTransaction();
        } catch (Exception e) {
            producer.abortTransaction();
            e.printStackTrace();
        } finally {
            producer.close();
        }
    }
}

// 消费者事务
public class KafkaTransactionConsumer {
    
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList("topic1"));
        
        while (true) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
            
            // 处理消息
            for (ConsumerRecord<String, String> record : records) {
                System.out.println("Processing: " + record.value());
            }
            
            // 提交偏移量
            consumer.commitSync();
        }
    }
}
```

### 6.2 拦截器

```java
// 消费者拦截器
public class ConsumerInterceptorDemo implements ConsumerInterceptor<String, String> {
    
    @Override
    public ConsumerRecord<String, String> onConsume(ConsumerRecord<String, String> record) {
        // 可以在消费前修改记录
        return record;
    }
    
    @Override
    public void onCommit(Map<TopicPartition, OffsetAndMetadata> offsets) {
        // 提交后回调
        offsets.forEach((tp, offset) -> 
            System.out.println("Committed: " + tp + " -> " + offset.offset()));
    }
    
    @Override
    public void close() {
    }
    
    @Override
    public void configure(Map<String, ?> configs) {
    }
}
```

### 6.3 序列化器

```java
// JSON 序列化器
public class JsonSerializer<T> implements Serializer<T> {
    
    private ObjectMapper objectMapper = new ObjectMapper();
    
    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
    }
    
    @Override
    public byte[] serialize(String topic, T data) {
        try {
            return objectMapper.writeValueAsBytes(data);
        } catch (JsonProcessingException e) {
            throw new SerializationException("Error serializing JSON", e);
        }
    }
    
    @Override
    public void close() {
    }
}

// JSON 反序列化器
public class JsonDeserializer<T> implements Deserializer<T> {
    
    private ObjectMapper objectMapper = new ObjectMapper();
    private Class<T> clazz;
    
    public JsonDeserializer(Class<T> clazz) {
        this.clazz = clazz;
    }
    
    @Override
    public T deserialize(String topic, byte[] data) {
        try {
            return objectMapper.readValue(data, clazz);
        } catch (Exception e) {
            throw new SerializationException("Error deserializing JSON", e);
        }
    }
}
```

### 6.4 压缩

```java
// 压缩配置
Properties props = new Properties();
props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");  // 可选: gzip, snappy, lz4, zstd

// 分区器压缩（按批次压缩）
// Kafka 自动在批次级别进行压缩
// 压缩在生产者端进行，解压在消费者端进行
```

---

## 第七章：Kafka 性能优化

### 7.1 生产端优化

```java
// 优化配置
Properties props = new Properties();
props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

// 批量发送
props.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);     // 批次大小 32KB
props.put(ProducerConfig.LINGER_MS_CONFIG, 20);          // 等待时间 20ms
props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 67108864); // 缓冲区 64MB

// 压缩
props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4"); // 压缩类型

// 并发
props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION_CONFIG, 5); // 每个连接最大请求数

// 重试
props.put(ProducerConfig.RETRIES_CONFIG, 3);
props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 100);

// 可靠性
props.put(ProducerConfig.ACKS_CONFIG, "all");
props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

// 序列化优化
// 使用更高效的序列化方式，如 Avro, Protobuf
```

### 7.2 消费端优化

```java
// 优化配置
Properties props = new Properties();
props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
props.put(ConsumerConfig.GROUP_ID_CONFIG, "my-group");

// 拉取配置
props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);    // 每次拉取最大记录数
props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000); // 最大拉取间隔
props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1);       // 最小拉取字节
props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);   // 最大等待时间

// 心跳配置
props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 30000);
props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 5000);

// 并发消费
// 多个消费者实例或设置并发数
```

### 7.3 Broker 优化

```properties
# Broker 配置优化

# 网络线程
num.network.threads=8
num.io.threads=32

# 日志
log.segment.bytes=536870912  # 512MB
log.index.size.max.bytes=10485760

# 清理
log.cleaner.enable=true
log.cleaner.threads=4

# 副本
replica.socket.timeout.ms=30000
replica.lag.time.max.ms=10000

# 限流
quota.consumer.default=1073741824
quota.producer.default=1073741824
```

### 7.4 JVM 优化

```bash
# Kafka JVM 优化
export KAFKA_HEAP_OPTS="-Xmx6g -Xms6g -XX:+UseG1GC \
  -XX:MaxGCPauseMillis=20 \
  -XX:InitiatingHeapOccupancyPercent=35 \
  -XX:+DisableExplicitGC \
  -Djava.awt.headless=true"

# G1GC 调优参数
# -XX:MaxGCPauseMillis=20 最大 GC 暂停时间
# -XX:InitiatingHeapOccupancyPercent=35 触发 GC 的堆使用比例
```

---

## 第八章：Kafka 监控与运维

### 8.1 常用命令

```bash
# Topic 管理
# 创建 Topic
kafka-topics.sh --create \
  --topic my-topic \
  --bootstrap-server localhost:9092 \
  --partitions 6 \
  --replication-factor 3

# 查看 Topic
kafka-topics.sh --list --bootstrap-server localhost:9092
kafka-topics.sh --describe --topic my-topic --bootstrap-server localhost:9092

# 修改 Topic
kafka-topics.sh --alter \
  --topic my-topic \
  --partitions 12 \
  --bootstrap-server localhost:9092

# 删除 Topic
kafka-topics.sh --delete --topic my-topic --bootstrap-server localhost:9092

# 生产者/消费者测试
kafka-console-producer.sh --topic my-topic --bootstrap-server localhost:9092
kafka-console-consumer.sh --topic my-topic --from-beginning --bootstrap-server localhost:9092

# 消费者组
kafka-consumer-groups.sh --list --bootstrap-server localhost:9092
kafka-consumer-groups.sh --describe --group my-group --bootstrap-server localhost:9092
kafka-consumer-groups.sh --reset-offsets \
  --topic my-topic \
  --group my-group \
  --to-earliest \
  --bootstrap-server localhost:9092
```

### 8.2 监控指标

```
Kafka 监控指标
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  Broker 指标                                                │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • UnderReplicatedPartitions                        │    │
│  │  • OfflineLogDirectories                           │    │
│  │  • ActiveControllerCount                           │    │
│  │  • LeaderElectionRateAndTimeMs                    │    │
│  │  • NetworkProcessorAvgIdlePercent                 │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Producer 指标                                              │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • record-send-rate                               │    │
│  │  • request-latency-avg                           │    │
│  │  • outgoing-byte-rate                             │    │
│  │  • record-error-rate                             │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Consumer 指标                                              │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • records-consumed-rate                          │    │
│  │  • fetch-rate                                    │    │
│  │  • commit-latency-avg                            │    │
│  │  • records-lag-max                              │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  监控工具                                                   │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • Kafka Manager / Kafka Eagle                    │    │
│  │  • Prometheus + Grafana                           │    │
│  │  • Confluent Control Center                       │    │
│  │  • JMX                                            │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 8.3 常见问题处理

```bash
# 分区副本不同步
# 1. 检查 UnderReplicatedPartitions
kafka-topics.sh --describe --topic my-topic --under-replicated

# 2. 检查 Broker 日志
# 3. 增加副本数
kafka-leader-election.sh --election-type PREFERRED

# 消息积压
# 1. 增加消费者数量
# 2. 增加消费者并行度
# 3. 优化消费逻辑

# 磁盘空间不足
# 1. 减少日志保留时间
kafka-configs.sh --alter --add-config 'retention.ms=86400000' --topic my-topic
# 2. 清理旧数据
kafka-log-dirs.sh --bootstrap-server localhost:9092 --describe

# 分区Leader不均衡
kafka-leader-election.sh --election-type PREFERRED
```

---

## 第九章：Kafka 生态集成

### 9.1 Kafka Connect

```bash
# Standalone 模式
bin/connect-standalone.sh config/connect-standalone.properties

# Distributed 模式
bin/connect-distributed.sh config/connect-distributed.properties
```

```json
// File Source 配置 (connect-file-source.properties)
name=local-file-source
connector.class=FileStreamSource
tasks.max=1
file=/tmp/test.txt
topic=connect-test
```

```json
// File Sink 配置
{
  "name": "local-file-sink",
  "config": {
    "connector.class": "FileStreamSink",
    "tasks.max": "1",
    "file": "/tmp/test.sink.txt",
    "topics": "connect-test"
  }
}
```

### 9.2 Kafka Streams

```java
// Kafka Streams 示例
public class WordCountStream {
    
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "wordcount-stream");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        
        StreamsBuilder builder = new StreamsBuilder();
        
        // 从 Kafka 读取
        KStream<String, String> source = builder.stream("text-input");
        
        // 处理
        KTable<String, Long> counts = source
            .flatMapValues(value -> Arrays.asList(value.toLowerCase().split("\\W+")))
            .groupBy((key, word) -> word, Grouped.with(Serdes.String(), Serdes.String()))
            .count(Materialized.as("counts-store"));
        
        // 输出到 Kafka
        counts.toStream().to("wordcount-output", Produced.with(Serdes.String(), Serdes.Long()));
        
        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();
    }
}
```

### 9.3 与 Spark/Flink 集成

```scala
// Spark Structured Streaming 读取 Kafka
val df = spark.readStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "localhost:9092")
  .option("subscribe", "topic1")
  .load()

df.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
  .writeStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "localhost:9092")
  .option("topic", "output-topic")
  .start()
```

```java
// Flink Kafka Connector
DataStream<String> stream = env.addSource(new FlinkKafkaConsumer<>(
    "input-topic",
    new SimpleStringSchema(),
    props
));
```

---

## 第十章：Kafka 最佳实践

### 10.1 Topic 设计最佳实践

```bash
# 1. 分区数量设计
# 考虑因素：消费者数量、吞吐量需求、磁盘性能
# 建议：分区数 = 消费者数 或 分区数 = 吞吐量目标 / 单分区吞吐

# 2. 副本因子设计
# 生产环境：3
# 测试环境：1
# 副本数 < Broker 数量

# 3. 消息保留策略
# 按时间：log.retention.hours=168 (7天)
# 按大小：log.retention.bytes=-1 (无限制)
# 最小保留：至少保留 24 小时数据

# 4. 分区命名规范
# 业务名-数据类型-版本
# order-events-v1
# user-actions-v1
```

### 10.2 生产最佳实践

```java
// 1. 使用合适的分区策略
// 有序要求：自定义分区器
// 无要求：使用默认hash分区或轮询

// 2. 批量发送
// 设置 batch.size 和 linger.ms

// 3. 压缩
// 建议使用 lz4 或 zstd

// 4. 幂等性
// 开启 enable.idempotence=true

// 5. 错误处理
producer.send(record, (metadata, exception) -> {
    if (exception != null) {
        // 重试或记录到死信队列
    }
});
```

### 10.3 消费最佳实践

```java
// 1. 合理设置消费者数量
// 消费者数 <= 分区数

// 2. 手动提交偏移量
// 重要业务场景需要手动控制

// 3. 优雅关闭
Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    consumer.wakeup();
    try {
        consumer.close();
    } catch (Exception e) {
        e.printStackTrace();
    }
}));

// 4. 处理消息顺序
// 同一 key 的消息发送到同一分区
// 或在应用层处理
```

### 10.4 Kafka 学习路径

```
Kafka 学习路径
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  初级 (1-2个月)                                              │
│  ├── Kafka 基础概念与架构                                    │
│  ├── 单机/集群部署                                          │
│  ├── Topic 和分区概念                                       │
│  ├── 生产者基础开发                                          │
│  ├── 消费者基础开发                                          │
│  └── 命令行工具使用                                          │
│                                                             │
│  中级 (2-3个月)                                              │
│  ├── 生产者高级特性                                          │
│  ├── 消费者组机制                                           │
│  ├── 分区与副本策略                                         │
│  ├── 事务与 Exactly-Once                                    │
│  └── 性能优化                                               │
│                                                             │
│  高级 (3-6个月)                                              │
│  ├── Kafka Streams 开发                                      │
│  ├── Kafka Connect                                          │
│  ├── 安全配置                                                │
│  ├── 监控与运维                                              │
│  └── 集群高可用                                             │
│                                                             │
│  专家 (持续学习)                                             │
│  ├── 源码分析                                               │
│  ├── 性能调优                                               │
│  ├── 架构设计                                               │
│  └── 云原生 Kafka                                           │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
