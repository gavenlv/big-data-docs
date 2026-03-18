# Flink 流处理 - 从零基础到专家

## 目录

- [第一章：Flink 概述](#第一章flink-概述)
- [第二章：Flink 核心概念](#第二章flink-核心概念)
- [第三章：Flink DataStream API](#第三章flink-datastream-api)
- [第四章：Flink DataSet API](#第四章flink-dataset-api)
- [第五章：Flink SQL](#第五章flink-sql)
- [第六章：Flink 窗口与时间](#第六章flink-窗口与时间)
- [第七章：Flink 状态管理与容错](#第七章flink-状态管理与容错)
- [第八章：Flink 集群部署](#第八章flink-集群部署)
- [第九章：Flink 性能优化](#第九章flink-性能优化)
- [第十章：Flink 最佳实践](#第十章flink-最佳实践)

---

## 第一章：Flink 概述

### 1.1 什么是 Flink？

Apache Flink 是一个分布式流处理框架，用于对无界和有界数据流进行有状态计算。它提供精确一次（Exactly-Once）的处理能力，支持事件时间处理和低延迟、高吞吐量的流处理应用。

```
Flink 定位
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                    Flink 核心能力                      │    │
│  ├─────────────────────────────────────────────────────┤    │
│  │                                                     │    │
│  │  ┌─────────┐  ┌─────────┐  ┌─────────┐          │    │
│  │  │ 流处理   │  │ 批处理   │  │ 复杂事件 │          │    │
│  │  │         │  │         │  │ 处理     │          │    │
│  │  └─────────┘  └─────────┘  └─────────┘          │    │
│  │                                                     │    │
│  │  ┌─────────────────────────────────────────────┐  │    │
│  │  │         有状态流处理引擎                     │  │    │
│  │  │    精确一次 | 低延迟 | 高吞吐               │  │    │
│  │  └─────────────────────────────────────────────┘  │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.2 Flink 特点

```
Flink 核心特性
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 精确一次语义                                            │
│     - 支持精确一次（Exactly-Once）状态一致性                │
│     - Checkpoint 机制确保精确一次                          │
│     - 分布式快照算法（Chandy-Lamport）                    │
│                                                             │
│  2. 事件时间处理                                            │
│     - 支持 Event Time 语义                                 │
│     - 水位线（Watermark）处理乱序事件                      │
│     - 迟到数据处理机制                                     │
│                                                             │
│  3. 灵活窗口                                                │
│     - 滚动窗口（Tumbling）                                 │
│     - 滑动窗口（Sliding）                                  │
│     - 会话窗口（Session）                                  │
│     - 全局窗口（Global）                                   │
│                                                             │
│  4. 状态管理                                                │
│     - 键控状态（Keyed State）                              │
│     - 算子状态（Operator State）                           │
│     - 状态后端（State Backend）                            │
│                                                             │
│  5. 高性能                                                  │
│     - 低延迟毫秒级处理                                     │
│     - 高吞吐量可达百万级/秒                                │
│     - 内存计算，数据在内存中处理                            │
│                                                             │
│  6. 多种部署模式                                           │
│     - Standalone 集群                                      │
│     - YARN 集群                                           │
│     - Kubernetes 部署                                      │
│     - 云原生支持                                           │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.3 Flink 与其他框架对比

| 特性 | Flink | Spark Streaming | Storm |
|------|-------|-----------------|-------|
| 计算模型 | 流优先 | 微批处理 | 纯流处理 |
| 延迟 | 毫秒级 | 秒级 | 毫秒级 |
| 吞吐 | 高 | 高 | 中 |
| 状态管理 | 内置 | RDD Checkpoint | 不支持 |
| 事件时间 | 原生支持 | DStream | 不支持 |
| 窗口 | 丰富 | 基本 | 较丰富 |
| 容错 | Checkpoint | Checkpoint | Ack机制 |

### 1.4 Flink 生态

| 组件 | 说明 |
|------|------|
| Flink Core | 核心引擎 |
| Flink SQL | SQL 查询 |
| Flink DataStream | 流处理 API |
| Flink DataSet | 批处理 API |
| Table API | 统一表 API |
| CEP | 复杂事件处理 |
| ML | 机器学习库 |
| Gelly | 图计算 |

---

## 第二章：Flink 核心概念

### 2.1 Flink 架构

```
Flink 架构图
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│                      JobManager (主节点)                     │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • JobMaster                                        │    │
│  │  • ResourceManager                                 │    │
│  │  • Dispatcher                                      │    │
│  │  • Restful Endpoint                                │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                    │
│         ┌───────────────┼───────────────┐                   │
│         ▼               ▼               ▼                    │
│  ┌────────────┐   ┌────────────┐   ┌────────────┐        │
│  │   TaskManager │   │ TaskManager │   │ TaskManager │       │
│  │   (从节点)   │   │  (从节点)   │   │  (从节点)   │       │
│  │ ┌────────┐ │   │ ┌────────┐ │   │ ┌────────┐ │       │
│  │ │ Slot   │ │   │ │ Slot   │ │   │ │ Slot   │ │       │
│  │ │(资源单元)│ │   │ │(资源单元)│ │   │ │(资源单元)│ │       │
│  │ └────────┘ │   │ └────────┘ │   │ └────────┘ │       │
│  └────────────┘   └────────────┘   └────────────┘        │
│                                                             │
│  TaskManager 数量 × 每个 TaskManager 的 Slot 数量           │
│  = 集群总 Slot 数量                                         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.2 核心概念

```
Flink 核心概念
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  Stream (数据流)                                            │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 无界数据：持续产生的数据序列                       │    │
│  │  • 有界数据：有限的数据集合                          │    │
│  │  • 分布式：分布在多个节点                           │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Operator (算子)                                            │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • Source：数据源                                   │    │
│  │  • Transformation：数据转换                         │    │
│  │  • Sink：数据输出                                   │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Job (作业)                                                 │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 一个完整的 Flink 程序                            │    │
│  │  • 包含一个或多个算子                               │    │
│  │  • 生成一个 JobGraph                               │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Task (任务)                                                │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • JobGraph 的物理执行单元                         │    │
│  │  • 是算子的并行实例                                │    │
│  │  • 在 TaskManager 的 Slot 中执行                   │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Slot (槽位)                                                │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • TaskManager 的资源单元                           │    │
│  │  • 决定 Task 的并行能力                            │    │
│  │  • 可以运行多个子任务                              │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Checkpoint (检查点)                                        │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • Flink 的容错机制                                │    │
│  │  • 定期保存状态快照                               │    │
│  │  • 支持精确一次语义                                │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Savepoint (保存点)                                         │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 用户手动触发的检查点                             │    │
│  │  • 用于应用升级、集群迁移等                        │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.3 数据流编程模型

```
Flink 编程模型
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                   Data Source                         │    │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐        │    │
│  │  │  Kafka   │  │  Socket  │  │  Files   │        │    │
│  │  └──────────┘  └──────────┘  └──────────┘        │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                    │
│                         ▼                                    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │               Transformations                        │    │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐        │    │
│  │  │   Map    │  │  Filter  │  │  Window  │        │    │
│  │  └──────────┘  └──────────┘  └──────────┘        │    │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐        │    │
│  │  │  Join   │  │  Reduce   │  │ Aggregate│        │    │
│  │  └──────────┘  └──────────┘  └──────────┘        │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                    │
│                         ▼                                    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                   Data Sink                          │    │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐        │    │
│  │  │  Kafka   │  │  Files   │  │  Print   │        │    │
│  │  └──────────┘  └──────────┘  └──────────┘        │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.4 Flink 程序执行流程

```
执行流程
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 程序编写                                                │
│     ┌──────────┐                                           │
│     │  Stream  │ ──── DataStream API / Flink SQL           │
│     │  Program │                                           │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  2. 生成 StreamGraph                                        │
│     ┌──────────┐                                           │
│     │StreamGraph│ ──── 用户代码转换                         │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  3. 生成 JobGraph                                          │
│     ┌──────────┐                                           │
│     │  JobGraph │ ──── 算子链优化                         │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  4. 转换为 ExecutionGraph                                  │
│     ┌──────────┐                                           │
│     │Execution  │ ──── 并行化处理                          │
│     │  Graph   │                                           │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  5. 部署到集群                                              │
│     ┌──────────┐                                           │
│     │Deploy    │ ──── JobManager 分配资源                  │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  6. Task 执行                                               │
│     ┌──────────────────────────────────────────┐           │
│     │  TaskManager 执行 Task                    │           │
│  └──────────────────────────────────────────────────────┘  │
│            │                                                │
│            ▼                                                │
│  7. 结果输出                                                │
│     ┌──────────┐                                           │
│     │   Sink   │                                           │
│     └──────────┘                                           │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第三章：Flink DataStream API

### 3.1 环境创建与数据源

```java
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class FlinkDataStreamDemo {
    
    public static void main(String[] args) throws Exception {
        // 创建执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // 配置执行环境
        env.setParallelism(2);  // 全局并行度
        env.getConfig().setAutoWatermarkInterval(1000);  // 水位线间隔
        
        // 从集合创建数据流
        DataStreamSource<Integer> collectionSource = env.fromCollection(
            Arrays.asList(1, 2, 3, 4, 5)
        );
        
        // 从元素创建
        DataStreamSource<String> elementSource = env.fromElements(
            "hello", "flink", "stream"
        );
        
        // 从文件读取
        DataStreamSource<String> fileSource = env.readTextFile("/path/to/file");
        
        // 从 Socket 读取
        DataStreamSource<String> socketSource = env.socketTextStream(
            "localhost", 9999
        );
        
        // 从 Kafka 读取
        DataStream<String> kafkaSource = env.addSource(
            new FlinkKafkaConsumer<>(
                "topic",
                new SimpleStringSchema(),
                props
            )
        );
        
        // 执行
        env.execute("Flink DataStream Demo");
    }
}
```

### 3.2 转换操作

```java
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

// Map 转换
DataStream<Integer> mapped = source.map(new MapFunction<String, Integer>() {
    @Override
    public Integer map(String value) throws Exception {
        return Integer.parseInt(value);
    }
});

// Lambda 表达式
DataStream<Integer> lambdaMapped = source.map(s -> Integer.parseInt(s));

// Filter 转换
DataStream<String> filtered = source.filter(s -> s.startsWith("a"));

// FlatMap 转换
DataStream<String> flatMapped = source.flatMap(new FlatMapFunction<String, String>() {
    @Override
    public void flatMap(String value, Collector<String> out) throws Exception {
        for (String word : value.split(" ")) {
            out.collect(word);
        }
    }
});

// KeyBy - 按键分区
DataStream<Tuple2<String, Integer>> keyed = source
    .map(s -> new Tuple2<>(s, 1))
    .keyBy(0);  // 按第一个字段分区

// Reduce - 聚合
DataStream<Tuple2<String, Integer>> reduced = keyed.reduce(
    new ReduceFunction<Tuple2<String, Integer>>() {
        @Override
        public Tuple2<String, Integer> reduce(
                Tuple2<String, Integer> value1,
                Tuple2<String, Integer> value2) throws Exception {
            return new Tuple2<>(value1.f0, value1.f1 + value2.f1);
        }
    }
);

// Union - 合并多个流
DataStream<String> stream1 = env.fromElements("a", "b");
DataStream<String> stream2 = env.fromElements("c", "d");
DataStream<String> union = stream1.union(stream2);

// Connect - 连接两个流
DataStream<String> streamA = env.fromElements("a", "b", "c");
DataStream<Integer> streamB = env.fromElements(1, 2, 3);
DataStream<String> connected = streamA.connect(streamB)
    .map(new CoMapFunction<String, Integer, String>() {
        @Override
        public String map1(String value) throws Exception {
            return "String: " + value;
        }
        
        @Override
        public String map2(Integer value) throws Exception {
            return "Integer: " + value;
        }
    });
```

### 3.3 物理分区

```java
// ReBalance - 轮询分区
DataStream<String> rebalanced = source.rebalance();

// Random - 随机分区
DataStream<String> random = source.shuffle();

// Rescale - 局部轮询（上下游并行度成比例时更高效）
DataStream<String> rescaled = source.rescale();

// Broadcast - 广播
DataStream<String> broadcast = source.broadcast();

// Custom - 自定义分区
DataStream<String> custom = source.partitionCustom(
    new Partitioner<String>() {
        @Override
        public int partition(String key, int numPartitions) {
            return Math.abs(key.hashCode() % numPartitions);
        }
    },
    s -> s
);
```

### 3.4 Sink 输出

```java
// 打印到标准输出
source.print();
source.printToErr();  // 打印到错误输出

// 写入文件
source.writeAsText("/path/to/output");
source.writeAsCsv("/path/to/output", WriteMode.OVERWRITE);

// 写入 Kafka
source.addSink(new FlinkKafkaProducer<>(
    "topic",
    new SimpleStringSerializer(),
    kafkaProps
));

// 自定义 Sink
source.addSink(new SinkFunction<String>() {
    @Override
    public void invoke(String value, Context context) throws Exception {
        // 自定义输出逻辑
        System.out.println("Output: " + value);
    }
});

// 使用 Rich 函数
source.addSink(new RichSinkFunction<String>() {
    private Connection connection;
    
    @Override
    public void open(Configuration parameters) throws Exception {
        // 初始化连接
        connection = DriverManager.getConnection(url, user, password);
    }
    
    @Override
    public void invoke(String value) throws Exception {
        // 写入数据库
        PreparedStatement stmt = connection.prepareStatement("INSERT INTO table VALUES (?)");
        stmt.setString(1, value);
        stmt.execute();
    }
    
    @Override
    public void close() throws Exception {
        if (connection != null) {
            connection.close();
        }
    }
});
```

---

## 第四章：Flink DataSet API

### 4.1 DataSet 环境

```java
import org.apache.flink.api.java.ExecutionEnvironment;

public class FlinkDataSetDemo {
    
    public static void main(String[] args) throws Exception {
        // 创建批处理执行环境
        ExecutionEnvironment env = ExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        
        // 从集合创建
        DataSet<String> collection = env.fromElements("a", "b", "c");
        DataSet<Integer> fromCollection = env.fromCollection(Arrays.asList(1, 2, 3, 4, 5));
        
        // 从文件读取
        DataSet<String> text = env.readTextFile("/path/to/input");
        DataSet<Tuple2<String, String>> csv = env.readCsvFile("/path/to/input")
            .fieldDelimiter(",")
            .includeFields(true, true)
            .types(String.class, String.class);
        
        // 执行
        env.execute("Flink DataSet Demo");
    }
}
```

### 4.2 DataSet 转换

```java
// Map
DataSet<Integer> mapped = text
    .map(new MapFunction<String, Integer>() {
        @Override
        public Integer map(String value) throws Exception {
            return Integer.parseInt(value);
        }
    });

// FlatMap
DataSet<String> flatMapped = text.flatMap(
    new FlatMapFunction<String, String>() {
        @Override
        public void flatMap(String value, Collector<String> out) throws Exception {
            for (String word : value.split(" ")) {
                out.collect(word);
            }
        }
    }
);

// Filter
DataSet<String> filtered = text.filter(s -> s.startsWith("a"));

// Reduce - 全局聚合
DataSet<Integer> reduced = fromCollection.reduce(
    new ReduceFunction<Integer>() {
        @Override
        public Integer reduce(Integer v1, Integer v2) throws Exception {
            return v1 + v2;
        }
    }
);

// GroupBy + Reduce - 分组聚合
DataSet<Tuple2<String, Integer>> data = env.fromElements(
    new Tuple2<>("a", 1),
    new Tuple2<>("b", 2),
    new Tuple2<>("a", 3)
);
DataSet<Tuple2<String, Integer>> grouped = data
    .groupBy(0)
    .reduce(new GroupReduceFunction<Tuple2<String, Integer>, Tuple2<String, Integer>>() {
        @Override
        public void reduce(Iterable<Tuple2<String, Integer>> values, 
                          Collector<Tuple2<String, Integer>> out) throws Exception {
            String key = null;
            int sum = 0;
            for (Tuple2<String, Integer> v : values) {
                key = v.f0;
                sum += v.f1;
            }
            out.collect(new Tuple2<>(key, sum));
        }
    });
```

### 4.3 Join 操作

```java
// 内连接
DataSet<Tuple2<String, String>> joined = ds1.join(ds2)
    .where(0)  // ds1 的连接字段
    .equalTo(0)  // ds2 的连接字段
    .with(new JoinFunction<Tuple2<String, Integer>, 
                           Tuple2<String, String>, 
                           Tuple2<String, String>>() {
        @Override
        public Tuple2<String, String> join(
                Tuple2<String, Integer> first,
                Tuple2<String, String> second) throws Exception {
            return new Tuple2<>(first.f0, first.f1 + ":" + second.f1);
        }
    });

// 左外连接
DataSet<Tuple2<String, String>> leftJoined = ds1.leftOuterJoin(ds2)
    .where(0)
    .equalTo(0)
    .with(new LeftJoinFunction<...>());

// 右外连接
DataSet<Tuple2<String, String>> rightJoined = ds1.rightOuterJoin(ds2)
    .where(0)
    .equalTo(0)
    .with(new RightJoinFunction<...>());

// 全外连接
DataSet<Tuple2<String, String>> fullJoined = ds1.fullOuterJoin(ds2)
    .where(0)
    .equalTo(0)
    .with(new FullJoinFunction<...>());

// Cross - 笛卡尔积
DataSet<Tuple2<String, String>> crossed = ds1.cross(ds2);
```

### 4.4 分布式缓存

```java
// 注册分布式缓存
env.registerCachedFile("/path/to/file", "cacheFile");

// 使用分布式缓存
DataSet<String> result = text.map(new MapFunction<String, String>() {
    private HashMap<String, String> cacheData;
    
    @Override
    public void open(Configuration parameters) throws Exception {
        // 读取缓存文件
        File cacheFile = getRuntimeContext().getDistributedCache()
            .getFile("cacheFile");
        cacheData = new HashMap<>();
        // 加载数据到缓存
    }
    
    @Override
    public String map(String value) throws Exception {
        return cacheData.getOrDefault(value, value);
    }
});
```

---

## 第五章：Flink SQL

### 5.1 Flink SQL 环境

```java
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableEnvironment;

public class FlinkSQLDemo {
    
    public static void main(String[] args) {
        // 创建流处理 Table 环境
        EnvironmentSettings settings = EnvironmentSettings.newInstance()
            .inStreamingMode()
            .build();
        TableEnvironment tableEnv = TableEnvironment.create(settings);
        
        // 或批处理环境
        EnvironmentSettings batchSettings = EnvironmentSettings.newInstance()
            .inBatchMode()
            .build();
        TableEnvironment batchTableEnv = TableEnvironment.create(batchSettings);
        
        // 注册表
        tableEnv.executeSql("CREATE TABLE source_table (" +
            "  id INT," +
            "  name STRING," +
            "  timestamp BIGINT," +
            "  WATERMARK FOR timestamp AS timestamp - INTERVAL '5' SECOND" +
            ") WITH (" +
            "  'connector' = 'datagen'," +
            "  'rows-per-second' = '5'" +
            ")");
        
        // 执行 SQL 查询
        Table result = tableEnv.sqlQuery("SELECT * FROM source_table");
        
        // 输出到 Sink
        tableEnv.executeSql("CREATE TABLE sink_table (" +
            "  id INT," +
            "  name STRING," +
            "  cnt BIGINT" +
            ") WITH (" +
            "  'connector' = 'print'" +
            ")");
        
        tableEnv.executeSql("INSERT INTO sink_table " +
            "SELECT id, name, COUNT(*) as cnt " +
            "FROM source_table " +
            "GROUP BY id, name");
    }
}
```

### 5.2 Flink SQL 查询

```sql
-- 基础查询
SELECT * FROM source_table;
SELECT id, name FROM source_table WHERE age > 20;

-- 聚合查询
SELECT 
    id, 
    COUNT(*) as cnt, 
    AVG(price) as avg_price,
    SUM(amount) as total_amount
FROM source_table
GROUP BY id;

-- 时间窗口查询
-- 滚动窗口
SELECT 
    TUMBLE_START(event_time, INTERVAL '1' MINUTE) as window_start,
    TUMBLE_END(event_time, INTERVAL '1' MINUTE) as window_end,
    product_id,
    SUM(price) as total_price
FROM orders
GROUP BY TUMBLE(event_time, INTERVAL '1' MINUTE), product_id;

-- 滑动窗口
SELECT 
    HOP_START(event_time, INTERVAL '1' MINUTE, INTERVAL '5' MINUTE) as window_start,
    HOP_END(event_time, INTERVAL '1' MINUTE, INTERVAL '5' MINUTE) as window_end,
    product_id,
    SUM(price) as total_price
FROM orders
GROUP BY HOP(event_time, INTERVAL '1' MINUTE, INTERVAL '5' MINUTE), product_id;

-- 会话窗口
SELECT 
    SESSION_START(event_time, INTERVAL '5' MINUTE) as session_start,
    SESSION_END(event_time, INTERVAL '5' MINUTE) as session_end,
    user_id,
    COUNT(*) as click_count
FROM user_actions
GROUP BY SESSION(event_time, INTERVAL '5' MINUTE), user_id;

-- JOIN 查询
SELECT 
    o.order_id,
    o.product_id,
    p.product_name
FROM orders o
JOIN products p ON o.product_id = p.id;

-- 窗口 JOIN
SELECT 
    o.order_id,
    o.product_id,
    p.product_name
FROM orders o
JOIN LATERAL TABLE(TUMBLE(p.event_time, INTERVAL '5' MINUTE)) p ON true;

-- 维表 JOIN
SELECT 
    o.order_id,
    o.product_id,
    d.dim_name
FROM orders o
LEFT JOIN dim_table FOR SYSTEM_TIME AS OF o.proc_time AS d
ON o.product_id = d.product_id;

-- 复杂查询
SELECT 
    window_start,
    window_end,
    product_id,
    SUM(price) as total_price,
    COUNT(*) as order_count,
    ROW_NUMBER() OVER (PARTITION BY window_start ORDER BY SUM(price) DESC) as rank
FROM (
    SELECT 
        TUMBLE_START(event_time, INTERVAL '1' HOUR) as window_start,
        TUMBLE_END(event_time, INTERVAL '1' HOUR) as window_end,
        product_id,
        price
    FROM orders
)
GROUP BY window_start, window_end, product_id;
```

### 5.3 Table API

```java
import org.apache.flink.table.api.*;
import static org.apache.flink.table.api.Expressions.*;

// 创建表
Table sourceTable = tableEnv.from("source_table");

// Table API 查询
Table result = sourceTable
    .filter($("age").isGreater(20))
    .groupBy($("id"))
    .select($("id"), $("name"), $("age").sum().as("total_age"));

// 窗口查询
Table windowResult = sourceTable
    .window(Tumble.over(lit(1).minute()).on($("timestamp")).as("w"))
    .groupBy($("w"), $("product_id"))
    .select(
        $("w").start().as("window_start"),
        $("w").end().as("window_end"),
        $("product_id"),
        $("price").sum().as("total_price")
    );

// 转换为 DataStream
DataStream<Row> stream = tableEnv.toDataStream(result);
DataStream<Row> streamWithWatermark = tableEnv.toDataStream(
    result, 
    Row.class
);
```

### 5.4 连接器

```java
// Kafka 连接器
tableEnv.executeSql("CREATE TABLE kafka_source (" +
    "  id STRING," +
    "  timestamp TIMESTAMP(3)," +
    "  WATERMARK FOR timestamp AS timestamp - INTERVAL '5' SECOND" +
    ") WITH (" +
    "  'connector' = 'kafka'," +
    "  'topic' = 'orders'," +
    "  'properties.bootstrap.servers' = 'localhost:9092'," +
    "  'properties.group.id' = 'flink-group'," +
    "  'format' = 'json'" +
    ")");

// File 连接器
tableEnv.executeSql("CREATE TABLE file_source (" +
    "  id STRING," +
    "  name STRING" +
    ") WITH (" +
    "  'connector' = 'filesystem'," +
    "  'path' = 'file:///path/to/source'," +
    "  'format' = 'csv'" +
    ")");

// JDBC 连接器
tableEnv.executeSql("CREATE TABLE jdbc_sink (" +
    "  id INT," +
    "  name STRING" +
    ") WITH (" +
    "  'connector' = 'jdbc'," +
    "  'url' = 'jdbc:mysql://localhost:3306/db'," +
    "  'table-name' = 'sink_table'," +
    "  'username' = 'root'," +
    "  'password' = 'password'" +
    ")");

// Elasticsearch 连接器
tableEnv.executeSql("CREATE TABLE es_sink (" +
    "  id STRING," +
    "  name STRING" +
    ") WITH (" +
    "  'connector' = 'elasticsearch-7'," +
    "  'hosts' = 'http://localhost:9200'," +
    "  'index' = 'flink-sink'" +
    ")");
```

---

## 第六章：Flink 窗口与时间

### 6.1 窗口类型

```
窗口类型
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  滚动窗口 (Tumbling Window)                                 │
│  ┌──────┐ ┌──────┐ ┌──────┐ ┌──────┐                    │
│  │ 0-5m │ │5-10m │ │10-15m│ │15-20m│                    │
│  └──────┘ └──────┘ └──────┘ └──────┘                    │
│  无重叠                                                      │
│                                                             │
│  滑动窗口 (Sliding Window)                                   │
│  ┌──────────┐    ┌──────────┐    ┌──────────┐           │
│  │  0-10m  │    │  5-15m   │    │ 10-20m  │           │
│  └──────────┘    └──────────┘    └──────────┘           │
│  有重叠                                                      │
│                                                             │
│  会话窗口 (Session Window)                                   │
│  ┌────┐        ┌────┐     ┌────┐                        │
│  │    │   gap   │    │  gap  │    │                       │
│  └────┘        └────┘     └────┘                        │
│  基于间隙                                                     │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 6.2 时间语义

```java
// 设置时间语义
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

// 事件时间（Event Time）
env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime);

// 处理时间（Processing Time）
env.setStreamTimeCharacteristic(TimeCharacteristic.ProcessingTime);

// 摄入时间（Ingestion Time）
env.setStreamTimeCharacteristic(TimeCharacteristic.IngestionTime);

// 提取事件时间和水位线
DataStream<Event> events = source
    .assignTimestampsAndWatermarks(
        WatermarkStrategy
            .<Event>forBoundedOutOfOrderness(Duration.ofSeconds(10))
            .withTimestampAssigner((event, timestamp) -> event.getTimestamp())
    );
```

### 6.3 水位线

```java
// 固定延迟水位线
DataStream<Event> withWatermark = source
    .assignTimestampsAndWatermarks(
        WatermarkStrategy
            .<Event>forBoundedOutOfOrderness(Duration.ofSeconds(10))
            .withTimestampAssigner((event, timestamp) -> event.getTimestamp())
    );

// 单调递增水位线
DataStream<Event> monotonicWatermark = source
    .assignTimestampsAndWatermarks(
        WatermarkStrategy
            .<Event>forMonotonousTimestamps()
            .withTimestampAssigner((event, timestamp) -> event.getTimestamp())
    );

// 自定义水位线策略
DataStream<Event> customWatermark = source
    .assignTimestampsAndWatermarks(
        new WatermarkStrategy<Event>() {
            @Override
            public WatermarkGenerator<Event> createWatermarkGenerator(
                    WatermarkGeneratorSupplier.Context context) {
                return new WatermarkGenerator<Event>() {
                    private long maxTimestamp = Long.MIN_VALUE;
                    
                    @Override
                    public void onEvent(Event event, long timestamp, WatermarkOutput output) {
                        maxTimestamp = Math.max(maxTimestamp, event.getTimestamp());
                    }
                    
                    @Override
                    public void onPeriodicEmit(WatermarkOutput output) {
                        output.emitWatermark(
                            new Watermark(maxTimestamp - 10000 - 1)
                        );
                    }
                };
            }
        }
    );
```

### 6.4 窗口操作

```java
// 滚动窗口
DataStream<Integer> tumblingWindow = source
    .keyBy(s -> s)
    .window(TumblingEventTimeWindows.of(Time.minutes(5)))
    .sum(0);

// 滑动窗口
DataStream<Integer> slidingWindow = source
    .keyBy(s -> s)
    .window(SlidingEventTimeWindows.of(Time.minutes(10), Time.minutes(5)))
    .sum(0);

// 会话窗口
DataStream<Integer> sessionWindow = source
    .keyBy(s -> s)
    .window(EventTimeSessionWindows.withGap(Time.minutes(10)))
    .sum(0);

// 全局窗口
DataStream<Integer> globalWindow = source
    .keyBy(s -> s)
    .window(GlobalWindows.create())
    .trigger(CountTrigger.of(100))
    .sum(0);
```

---

## 第七章：Flink 状态管理与容错

### 7.1 状态类型

```
状态类型
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  键控状态 (Keyed State)                                     │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 与 Key 相关联的状态                              │    │
│  │  • 只在 KeyedStream 上使用                         │    │
│  │  • 状态随 key 分区分布                            │    │
│  │  • 支持多种数据结构                                 │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  算子状态 (Operator State)                                   │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 与 Key 无关的状态                                │    │
│  │  • 算子实例级别                                    │    │
│  │  • 所有算子都可以使用                              │    │
│  │  • 支持 ListState / UnionListState / BroadcastState│    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 7.2 键控状态

```java
// ValueState - 单值状态
DataStream<Tuple2<String, Integer>> keyedStream = source
    .keyBy(0)
    .map(new RichMapFunction<Tuple2<String, Integer>, Tuple2<String, Integer>>() {
        
        private ValueState<Integer> countState;
        
        @Override
        public void open(Configuration parameters) throws Exception {
            ValueStateDescriptor<Integer> descriptor = 
                new ValueStateDescriptor<>("count", Integer.class);
            countState = getRuntimeContext().getState(descriptor);
        }
        
        @Override
        public Tuple2<String, Integer> map(Tuple2<String, Integer> value) throws Exception {
            Integer currentCount = countState.value();
            if (currentCount == null) {
                currentCount = 0;
            }
            countState.update(currentCount + 1);
            return new Tuple2<>(value.f0, currentCount + 1);
        }
    });

// ListState - 列表状态
ListStateDescriptor<String> listDescriptor = 
    new ListStateDescriptor<>("list", String.class);
ListState<String> listState = getRuntimeContext().getListState(listDescriptor);

// MapState - 映射状态
MapStateDescriptor<String, Integer> mapDescriptor = 
    new MapStateDescriptor<>("map", String.class, Integer.class);
MapState<String, Integer> mapState = getRuntimeContext().getMapState(mapDescriptor);

// ReducingState - 聚合状态
ReducingStateDescriptor<Integer> reducingDescriptor = 
    new ReducingStateDescriptor<>("reducing", (a, b) -> a + b, Integer.class);
ReducingState<Integer> reducingState = getRuntimeContext().getReducingState(reducingDescriptor);

// AggregatingState - 聚合状态
AggregatingStateDescriptor<Integer, Integer, Integer> aggDescriptor = 
    new AggregatingStateDescriptor<>("agg", 
        new AggregateFunction<Integer, Integer, Integer>() {
            @Override
            public Integer createAccumulator() { return 0; }
            @Override
            public Integer add(Integer value, Integer accumulator) { return value + accumulator; }
            @Override
            public Integer getResult(Integer accumulator) { return accumulator; }
            @Override
            public Integer merge(Integer a, Integer b) { return a + b; }
        }, Integer.class);
AggregatingState<Integer, Integer> aggState = getRuntimeContext().getAggregatingState(aggDescriptor);
```

### 7.3 Checkpoint 机制

```java
// 启用 Checkpoint
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env.enableCheckpointing(60000);  // 每60秒检查一次

// Checkpoint 配置
CheckpointConfig checkpointConfig = env.getCheckpointConfig();
checkpointConfig.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
checkpointConfig.setMinPauseBetweenCheckpoints(30000);  // 最小间隔30秒
checkpointConfig.setCheckpointTimeout(600000);  // 超时10分钟
checkpointConfig.setMaxConcurrentCheckpoints(1);  // 最大并发数
checkpointConfig.setTolerableCheckpointFailureNumber(3);  // 容忍失败数

// 高级配置
env.setStateBackend(new EmbeddedRocksDBStateBackend());  // 状态后端
env.getCheckpointConfig().setExternalizedCheckpointCleanup(
    ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION  // 取消时保留
);

// 保存点
env.execute();

// 触发保存点
env.savepoint("checkpoint_id");

// 从保存点恢复
env.execute("job", SavepointLocation);
```

### 7.4 状态后端

```java
// 内存状态后端（适用于小状态）
env.setStateBackend(new MemoryStateBackend());

// Fs 状态后端（适用于大状态）
env.setStateBackend(new FsStateBackend("hdfs://namenode:9000/checkpoints"));

// RocksDB 状态后端（适用于超大状态）
env.setStateBackend(new EmbeddedRocksDBStateBackend());

// 增量 Checkpoint（RocksDB）
env.getCheckpointConfig().setIncrementalCheckpoints(true);
```

---

## 第八章：Flink 集群部署

### 8.1 Standalone 集群

```bash
# 1. 下载 Flink
wget https://downloads.apache.org/flink/flink-1.18.1/flink-1.18.1-bin-scala_2.12.tgz
tar -xzf flink-1.18.1-bin-scala_2.12.tgz -C /usr/local/
ln -s /usr/local/flink-1.18.1 /usr/local/flink

# 2. 配置 flink-conf.yaml
cat > conf/flink-conf.yaml << EOF
jobmanager.memory.process.size: 1600m
taskmanager.memory.process.size: 1728m
taskmanager.numberOfTaskSlots: 4
parallelism.default: 2
state.backend: rocksdb
state.checkpoints.dir: hdfs://namenode:9000/flink/checkpoints
state.savepoints.dir: hdfs://namenode:9000/flink/savepoints
EOF

# 3. 配置 workers
cat > conf/workers << EOF
worker1
worker2
worker3
EOF

# 4. 启动集群
/usr/local/flink/bin/start-cluster.sh

# 5. 访问 Web UI
# http://localhost:8081
```

### 8.2 YARN 集群

```bash
# Session 模式
/usr/local/flink/bin/yarn-session.sh \
  -n 4 \
  -tm 4096 \
  -s 2 \
  -d

# Application 模式
/usr/local/flink/bin/flink run-application \
  -t yarn-application \
  -Dyarn.provided.lib.dirs="hdfs://path/to/flink-lib" \
  hdfs://path/to/jar/application.jar

# Per-Job 模式（已废弃）
/usr/local/flink/bin/flink run \
  --target yarn-per-job \
  --parallelism 4 \
  /path/to/jar/job.jar
```

### 8.3 Kubernetes 部署

```yaml
# Flink Session Kubernetes 部署
apiVersion: v1
kind: ConfigMap
metadata:
  name: flink-config
data:
  flink-conf.yaml: |
    taskmanager.numberOfTaskSlots: 2
    state.backend: rocksdb
    state.checkpoints.dir: hdfs:///flink/checkpoints
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: flink-session
spec:
  replicas: 1
  selector:
    matchLabels:
      app: flink-session
  template:
    metadata:
      labels:
        app: flink-session
    spec:
      containers:
      - name: jobmanager
        image: flink:1.18.1
        ports:
        - containerPort: 8081
        env:
        - name: JOB_MANAGER_RPC_ADDRESS
          value: flink-session
        args: ["jobmanager"]
      - name: taskmanager
        image: flink:1.18.1
        args: ["taskmanager"]
        env:
        - name: JOB_MANAGER_RPC_ADDRESS
          value: flink-session
```

### 8.4 Flink SQL Gateway

```bash
# 启动 SQL Gateway
/usr/local/flink/bin/sql-gateway.sh start

# 通过 REST API 提交 SQL
curl -X POST http://localhost:8083/v1/statements \
  -H "Content-Type: application/json" \
  -d '{
    "statement": "SELECT * FROM source_table"
  }'
```

---

## 第九章：Flink 性能优化

### 9.1 并行度设置

```java
// 设置算子级别并行度
source.map(...).setParallelism(4);
source.filter(...).setParallelism(4);
source.keyBy(...).window(...).sum(...).setParallelism(8);

// 设置全局默认并行度
env.setParallelism(4);

// 设置算子链
env.disableOperatorChaining();  // 禁用链
source.map(...).startNewChain();  // 开启新链
```

### 9.2 状态优化

```java
// 使用增量 Checkpoint
env.getCheckpointConfig().setIncrementalCheckpoints(true);

// 使用 RocksDB 状态后端
env.setStateBackend(new EmbeddedRocksDBStateBackend());

// 配置 RocksDB 内存
env.getConfig().setStateBackend(
    new EmbeddedRocksDBStateBackend(true)  // 增量
);

// 状态压缩
env.getConfig().setAutoStateSchemaEvolutionEnabled(true);
```

### 9.3 网络缓冲优化

```java
// 网络缓冲配置
env.getConfig().setTaskManagerMemoryInMB(4096);
env.getConfig().setNumberOfTaskSlots(8);

// 内存配置
env.getConfig().setManagedMemoryFraction(0.6);

// TaskManager 网络缓冲
// flink-conf.yaml
taskmanager.network.memory.fraction: 0.1
taskmanager.network.memory.min: 128mb
taskmanager.network.memory.max: 1gb
```

### 9.4 反压处理

```java
// 反压监控
// 通过 Flink Web UI 查看反压状态

// 处理反压
// 1. 增加并行度
// 2. 增加缓冲区
// 3. 优化业务逻辑
// 4. 增加资源

// 水位线对齐
source.assignTimestampsAndWatermarks(
    WatermarkStrategy
        .<Event>forMonotonousTimestamps()
        .withTimestampAssigner((event, ts) -> event.getTimestamp())
).setParallelism(1);  // 减少反压
```

---

## 第十章：Flink 最佳实践

### 10.1 开发最佳实践

```java
// 1. 使用 Rich 函数管理资源
public class MyRichFunction extends RichMapFunction<String, String> {
    private Connection connection;
    
    @Override
    public void open(Configuration parameters) throws Exception {
        connection = createConnection();
    }
    
    @Override
    public void close() throws Exception {
        if (connection != null) {
            connection.close();
        }
    }
    
    @Override
    public String map(String value) throws Exception {
        // 处理逻辑
        return value;
    }
}

// 2. 使用 ProcessFunction 处理迟到数据
public class LateDataProcess extends KeyedProcessFunction<String, Event, Result> {
    
    private ValueState<Event> lastEventState;
    
    @Override
    public void processElement(Event value, Context ctx, Collector<Result> out) throws Exception {
        // 获取当前水位线
        long watermark = ctx.timerService().currentWatermark();
        
        // 检查是否迟到
        if (value.getTimestamp() < watermark) {
            // 处理迟到数据
            // 发送到侧输出流
            ctx.output(lateDataTag, value);
        } else {
            // 正常处理
            out.collect(processNormal(value));
        }
    }
}

// 3. 使用侧输出流处理异常数据
OutputTag<Event> lateDataTag = new OutputTag<Event>("late-data"){};

source
    .process(new LateDataProcess())
    .getSideOutput(lateDataTag)
    .addSink(lateDataSink);
```

### 10.2 生产环境配置

```java
// 生产环境配置
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

// Checkpoint
env.enableCheckpointing(60000, CheckpointingMode.EXACTLY_ONCE);
env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000);
env.getCheckpointConfig().setCheckpointTimeout(600000);
env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
env.getCheckpointConfig().setTolerableCheckpointFailureNumber(3);

// 状态后端
env.setStateBackend(new EmbeddedRocksDBStateBackend());

// 重启策略
env.setRestartStrategy(
    RestartStrategies.failureRateRestart(
        3,  // 失败率
        Duration.ofMinutes(5),  // 时间窗口
        Duration.ofSeconds(10)  // 延迟
    )
);

// 内存管理
env.getConfig().setObjectReuseEnabled(true);
```

### 10.3 监控与告警

```java
// 指标监控
env.getConfig().setMetricReporterConfiguration(
    "{\"reporter.class\": \"org.apache.flink.metrics.prometheus.PrometheusReporter\"}"
);

// 自定义指标
public class MetricMapper extends RichMapFunction<Event, Result> {
    private Counter counter;
    private Histogram histogram;
    private Gauge<Integer> gauge;
    
    @Override
    public void open(Configuration parameters) {
        getRuntimeContext().getMetricGroup()
            .addGroup("myGroup")
            .counter("myCounter");
        
        getRuntimeContext().getMetricGroup()
            .addGroup("myGroup")
            .histogram("myHistogram", new Histogram() { /* ... */ });
    }
}
```

### 10.4 Flink 学习路径

```
Flink 学习路径
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  初级 (1-2个月)                                              │
│  ├── Flink 基础概念与架构                                   │
│  ├── 环境搭建                                               │
│  ├── DataStream API 基础                                   │
│  ├── Source 与 Sink 开发                                   │
│  ├── 转换操作                                               │
│  └── 窗口基础                                               │
│                                                             │
│  中级 (2-3个月)                                              │
│  ├── 时间和水位线                                           │
│  ├── 状态管理                                               │
│  ├── Checkpoint 与容错                                     │
│  ├── Flink SQL 基础                                        │
│  └── 集群部署                                               │
│                                                             │
│  高级 (3-6个月)                                              │
│  ├── 复杂事件处理 CEP                                      │
│  ├── 状态后端调优                                           │
│  ├── 性能优化                                               │
│  ├── 反压处理                                               │
│  └── 与 Kafka 集成                                          │
│                                                             │
│  专家 (持续学习)                                             │
│  ├── Flink 内核源码                                        │
│  ├── 网络栈优化                                             │
│  ├── 内存管理                                               │
│  ├── 云原生 Flink                                          │
│  └── 大数据实时平台架构设计                                  │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
