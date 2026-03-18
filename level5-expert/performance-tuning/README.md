# 大数据性能调优 - 从零基础到专家

## 目录

- [第一章：性能调优概述](#第一章性能调优概述)
- [第二章：Hadoop性能调优](#第二章hadoop性能调优)
- [第三章：Spark性能调优](#第三章spark性能调优)
- [第四章：Flink性能调优](#第四章flink性能调优)
- [第五章：Hive性能调优](#第五章hive性能调优)
- [第六章：存储优化](#第六章存储优化)
- [第七章：网络与IO优化](#第七章网络与io优化)
- [第八章：JVM调优](#第八章jvm调优)
- [第九章：性能监控与诊断](#第九章性能监控与诊断)

---

## 第一章：性能调优概述

### 1.1 性能调优的目标

性能调优旨在提升大数据系统的处理能力、降低资源消耗、缩短任务执行时间，主要包括：

1. **降低延迟**：缩短查询响应时间
2. **提高吞吐**：增加单位时间处理的数据量
3. **资源优化**：提高资源利用率，降低成本
4. **稳定性**：减少任务失败和超时

### 1.2 性能调优方法论

```
┌─────────────────────────────────────────────────────────────┐
│                    性能调优方法论                            │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  1. 性能监控                                                │
│     • 收集系统指标（CPU、内存、IO、网络）                   │
│     • 收集应用指标（任务执行时间、吞吐量）                  │
│     • 建立性能基线                                          │
│                                                             │
│  2. 瓶颈分析                                                │
│     • 识别性能瓶颈                                          │
│     • 分析资源使用模式                                      │
│     • 定位慢任务和热点                                      │
│                                                             │
│  3. 优化实施                                                │
│     • 配置优化                                              │
│     • 代码优化                                              │
│     • 架构优化                                              │
│                                                             │
│  4. 效果验证                                                │
│     • 对比优化前后指标                                      │
│     • 回归测试                                              │
│     • 持续监控                                              │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.3 常见性能瓶颈

```
┌─────────────────────────────────────────────────────────────┐
│                    常见性能瓶颈                              │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  CPU瓶颈                                                    │
│  ├── 复杂计算（排序、聚合、JOIN）                           │
│  ├── 序列化/反序列化开销                                    │
│  └── 垃圾回收频繁                                           │
│                                                             │
│  内存瓶颈                                                   │
│  ├── 内存不足导致频繁 spill                                 │
│  ├── 内存泄漏                                               │
│  └── 大对象分配                                             │
│                                                             │
│  IO瓶颈                                                     │
│  ├── 磁盘IO（小文件过多、随机读写）                         │
│  ├── 网络IO（数据倾斜、跨节点传输）                         │
│  └── HDFS读写瓶颈                                           │
│                                                             │
│  数据倾斜                                                   │
│  ├── 热点Key                                                │
│  ├── 分区不均衡                                             │
│  └── 任务分配不均                                           │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第二章：Hadoop性能调优

### 2.1 HDFS调优

```xml
<!-- hdfs-site.xml 核心配置 -->
<configuration>
    <!-- 块大小设置 -->
    <property>
        <name>dfs.blocksize</name>
        <value>268435456</value>  <!-- 256MB，大文件场景 -->
        <description>HDFS块大小，根据文件大小调整</description>
    </property>
    
    <!-- 副本数 -->
    <property>
        <name>dfs.replication</name>
        <value>3</value>
    </property>
    
    <!-- NameNode性能优化 -->
    <property>
        <name>dfs.namenode.handler.count</name>
        <value>100</value>  <!-- RPC处理线程数 -->
    </property>
    
    <property>
        <name>dfs.namenode.service.handler.count</name>
        <value>100</value>
    </property>
    
    <!-- DataNode性能优化 -->
    <property>
        <name>dfs.datanode.handler.count</name>
        <value>20</value>
    </property>
    
    <property>
        <name>dfs.datanode.max.transfer.threads</name>
        <value>8192</value>  <!-- 传输线程数 -->
    </property>
    
    <!-- 短路读取（同一节点） -->
    <property>
        <name>dfs.client.read.shortcircuit</name>
        <value>true</value>
    </property>
    
    <property>
        <name>dfs.domain.socket.path</name>
        <value>/var/lib/hadoop-hdfs/dn_socket</value>
    </property>
    
    <!-- 写入优化 -->
    <property>
        <name>dfs.datanode.socket.write.timeout</name>
        <value>0</value>  <!-- 禁用写超时 -->
    </property>
</configuration>
```

### 2.2 YARN调优

```xml
<!-- yarn-site.xml 核心配置 -->
<configuration>
    <!-- 资源管理 -->
    <property>
        <name>yarn.nodemanager.resource.memory-mb</name>
        <value>65536</value>  <!-- NodeManager总内存 -->
    </property>
    
    <property>
        <name>yarn.nodemanager.resource.cpu-vcores</name>
        <value>32</value>  <!-- NodeManager总vCPU -->
    </property>
    
    <!-- 容器资源限制 -->
    <property>
        <name>yarn.scheduler.minimum-allocation-mb</name>
        <value>1024</value>  <!-- 最小容器内存 -->
    </property>
    
    <property>
        <name>yarn.scheduler.maximum-allocation-mb</name>
        <value>32768</value>  <!-- 最大容器内存 -->
    </property>
    
    <property>
        <name>yarn.scheduler.minimum-allocation-vcores</name>
        <value>1</value>
    </property>
    
    <property>
        <name>yarn.scheduler.maximum-allocation-vcores</name>
        <value>16</value>
    </property>
    
    <!-- 调度器选择 -->
    <property>
        <name>yarn.resourcemanager.scheduler.class</name>
        <value>org.apache.hadoop.yarn.server.resourcemanager.scheduler.capacity.CapacityScheduler</value>
    </property>
    
    <!-- 抢占机制 -->
    <property>
        <name>yarn.resourcemanager.scheduler.monitor.enable</name>
        <value>true</value>
    </property>
    
    <!-- AM资源 -->
    <property>
        <name>yarn.app.mapreduce.am.resource.mb</name>
        <value>4096</value>
    </property>
    
    <property>
        <name>yarn.app.mapreduce.am.command-opts</name>
        <value>-Xmx3276m</value>  <!-- AM堆内存 -->
    </property>
</configuration>
```

### 2.3 MapReduce调优

```xml
<!-- mapred-site.xml 核心配置 -->
<configuration>
    <!-- Map任务内存 -->
    <property>
        <name>mapreduce.map.memory.mb</name>
        <value>4096</value>
    </property>
    
    <property>
        <name>mapreduce.map.java.opts</name>
        <value>-Xmx3276m</value>  <!-- Map堆内存（0.8 * memory.mb） -->
    </property>
    
    <!-- Reduce任务内存 -->
    <property>
        <name>mapreduce.reduce.memory.mb</name>
        <value>8192</value>
    </property>
    
    <property>
        <name>mapreduce.reduce.java.opts</name>
        <value>-Xmx6556m</value>
    </property>
    
    <!-- Map输出压缩 -->
    <property>
        <name>mapreduce.map.output.compress</name>
        <value>true</value>
    </property>
    
    <property>
        <name>mapreduce.map.output.compress.codec</name>
        <value>org.apache.hadoop.io.compress.SnappyCodec</value>
    </property>
    
    <!-- Shuffle优化 -->
    <property>
        <name>mapreduce.task.io.sort.mb</name>
        <value>512</value>  <!-- Map排序缓冲区 -->
    </property>
    
    <property>
        <name>mapreduce.task.io.sort.factor</name>
        <value>100</value>  <!-- 合并因子 -->
    </property>
    
    <property>
        <name>mapreduce.reduce.shuffle.parallelcopies</name>
        <value>20</value>  <!-- Shuffle并行度 -->
    </property>
    
    <!-- JVM重用 -->
    <property>
        <name>mapreduce.job.jvm.numtasks</name>
        <value>10</value>  <!-- 每个JVM运行任务数 -->
    </property>
    
    <!-- 推测执行 -->
    <property>
        <name>mapreduce.map.speculative</name>
        <value>true</value>
    </property>
    
    <property>
        <name>mapreduce.reduce.speculative</name>
        <value>true</value>
    </property>
    
    <!-- 小文件合并 -->
    <property>
        <name>mapreduce.job.input.fileinputformat.split.minsize</name>
        <value>134217728</value>  <!-- 128MB -->
    </property>
</configuration>
```

---

## 第三章：Spark性能调优

### 3.1 内存调优

```python
# Spark内存配置
spark = SparkSession.builder \
    .appName("SparkTuning") \
    .config("spark.executor.memory", "8g") \
    .config("spark.executor.memoryOverhead", "2g") \
    .config("spark.driver.memory", "4g") \
    .config("spark.driver.memoryOverhead", "1g") \
    .config("spark.memory.fraction", "0.8") \
    .config("spark.memory.storageFraction", "0.3") \
    .getOrCreate()

"""
内存分配详解：

Executor内存 = 8g
├── 堆内内存 (6.4g = 8g * 0.8)
│   ├── Execution Memory (4.48g = 6.4g * 0.7)  # Shuffle、Join、Sort
│   └── Storage Memory (1.92g = 6.4g * 0.3)    # Cache、Broadcast
├── 预留内存 (1.6g = 8g * 0.2)                  # 用户数据结构、Spark内部
└── Overhead (2g)                               # 堆外内存、Netty等
"""
```

### 3.2 数据倾斜处理

```python
# 1. 识别数据倾斜
from pyspark.sql import functions as F

# 查看Key分布
df.groupBy("key_column") \
  .count() \
  .orderBy(F.desc("count")) \
  .show(20)

# 2. 加盐处理数据倾斜
from pyspark.sql.functions import rand, concat, lit, col

# 给倾斜的Key添加随机前缀
salt_count = 10  # 盐的数量

df_salted = df.withColumn(
    "salted_key",
    concat(col("skewed_key"), lit("_"), (rand() * salt_count).cast("int"))
)

# 3. 两阶段聚合
# 阶段1：局部聚合（加盐）
partial_agg = df_salted.groupBy("salted_key").agg(
    F.sum("value").alias("partial_sum")
)

# 阶段2：全局聚合（去盐）
final_agg = partial_agg.withColumn(
    "original_key",
    F.split(col("salted_key"), "_")[0]
).groupBy("original_key").agg(
    F.sum("partial_sum").alias("total_sum")
)

# 4. 使用AQE自动优化倾斜Join
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256MB")

# 5. 广播Join避免Shuffle
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "100MB")

# 对于小表，强制广播
from pyspark.sql.functions import broadcast
result = large_df.join(broadcast(small_df), "join_key")
```

### 3.3 Shuffle优化

```python
# Shuffle优化配置
spark.conf.set("spark.sql.shuffle.partitions", "200")  # 根据数据量调整
spark.conf.set("spark.default.parallelism", "200")

# 减少Shuffle的操作
# ❌ 产生多次Shuffle
df1 = df.groupBy("a").agg(F.sum("b"))
df2 = df1.groupBy("a").agg(F.avg("c"))

# ✅ 合并聚合
df_result = df.groupBy("a").agg(
    F.sum("b").alias("sum_b"),
    F.avg("c").alias("avg_c")
)

# 使用mapPartitions减少函数调用开销
def process_partition(iterator):
    result = []
    for row in iterator:
        # 批量处理
        processed = heavy_computation(row)
        result.append(processed)
    return iter(result)

optimized_df = df.rdd.mapPartitions(process_partition).toDF()

# 预聚合减少Shuffle数据量
from pyspark.sql.functions import spark_partition_id

df_with_partition = df.withColumn("partition_id", spark_partition_id())
local_aggregated = df_with_partition.groupBy("partition_id", "group_key").agg(
    F.sum("value").alias("local_sum")
)
global_aggregated = local_aggregated.groupBy("group_key").agg(
    F.sum("local_sum").alias("global_sum")
)
```

### 3.4 文件格式与压缩

```python
# Parquet优化
# 写入Parquet
(df.write
   .option("compression", "zstd")  # zstd压缩率高且快
   .option("parquet.block.size", "256MB")  # 行组大小
   .option("parquet.page.size", "1MB")  # 页大小
   .parquet("/path/to/output"))

# 读取Parquet优化
spark.conf.set("spark.sql.files.maxPartitionBytes", "256MB")
spark.conf.set("spark.sql.files.openCostInBytes", "4MB")

# 分区裁剪和列裁剪
df = spark.read.parquet("/path/to/data") \
    .filter(col("date") == "2024-01-01") \  # 分区裁剪
    .select("user_id", "amount")  # 列裁剪

# ORC优化
(df.write
   .option("compression", "zlib")
   .option("orc.stripe.size", "256MB")
   .option("orc.row.index.stride", "10000")
   .orc("/path/to/output"))
```

---

## 第四章：Flink性能调优

### 4.1 Checkpoint优化

```java
// Checkpoint配置
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

// 启用Checkpoint
env.enableCheckpointing(60000);  // 1分钟间隔

// Checkpoint模式
env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);

// 超时时间
env.getCheckpointConfig().setCheckpointTimeout(600000);  // 10分钟

// 最小间隔
env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000);  // 30秒

// 最大并发Checkpoint数
env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);

// 外部化Checkpoint
env.getCheckpointConfig().enableExternalizedCheckpoints(
    ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
);

// 非对齐Checkpoint（高反压场景）
env.getCheckpointConfig().enableUnalignedCheckpoints();
env.getCheckpointConfig().setAlignmentTimeout(Duration.ofSeconds(30));

// State Backend配置
env.setStateBackend(new HashMapStateBackend());
env.getCheckpointConfig().setCheckpointStorage("hdfs://namenode:9000/flink/checkpoints");

// RocksDB State Backend（大状态场景）
EmbeddedRocksDBStateBackend rocksDbBackend = new EmbeddedRocksDBStateBackend(true);
env.setStateBackend(rocksDbBackend);
```

### 4.2 网络缓冲优化

```java
// 网络缓冲配置
Configuration config = new Configuration();

// 网络内存比例
config.setString("taskmanager.memory.network.fraction", "0.15");
config.setString("taskmanager.memory.network.min", "128mb");
config.setString("taskmanager.memory.network.max", "512mb");

// 网络缓冲数量
config.setInteger("taskmanager.memory.network.memory.max", 256 << 20);  // 256MB

// 信用-based流控制
config.setBoolean("taskmanager.network.memory.floating-buffers-enabled", true);

// 反压优化
config.setInteger("taskmanager.network.memory.buffer-debloat.period", 500);
config.setBoolean("taskmanager.network.memory.buffer-debloat.enabled", true);

StreamExecutionEnvironment env = 
    StreamExecutionEnvironment.getExecutionEnvironment(config);
```

### 4.3 序列化优化

```java
// 使用Avro序列化（兼容性更好）
env.getConfig().enableForceAvro();

// 使用Kryo序列化（性能更好）
env.getConfig().registerTypeWithKryoSerializer(MyType.class, MySerializer.class);

// POJO类型优化
public class UserEvent {
    // 使用public字段或getter/setter
    public long userId;
    public String eventType;
    public long timestamp;
    
    // 空参构造器
    public UserEvent() {}
    
    // 全参构造器
    public UserEvent(long userId, String eventType, long timestamp) {
        this.userId = userId;
        this.eventType = eventType;
        this.timestamp = timestamp;
    }
}

// 避免使用Object类型
// ❌ 性能差
DataStream<Object> stream = ...;

// ✅ 性能优
DataStream<UserEvent> stream = ...;
```

### 4.4 窗口优化

```java
// 增量聚合函数
DataStream<Result> result = stream
    .keyBy(event -> event.userId)
    .window(TumblingEventTimeWindows.of(Time.minutes(5)))
    .aggregate(new AverageAggregate());

// 增量聚合实现
public static class AverageAggregate 
    implements AggregateFunction<Event, AverageAccumulator, Result> {
    
    @Override
    public AverageAccumulator createAccumulator() {
        return new AverageAccumulator();
    }
    
    @Override
    public AverageAccumulator add(Event value, AverageAccumulator accumulator) {
        accumulator.sum += value.amount;
        accumulator.count++;
        return accumulator;
    }
    
    @Override
    public Result getResult(AverageAccumulator accumulator) {
        return new Result(accumulator.sum / accumulator.count);
    }
    
    @Override
    public AverageAccumulator merge(AverageAccumulator a, AverageAccumulator b) {
        a.sum += b.sum;
        a.count += b.count;
        return a;
    }
}

// 允许延迟数据
stream
    .keyBy(event -> event.userId)
    .window(TumblingEventTimeWindows.of(Time.minutes(5)))
    .allowedLateness(Time.minutes(10))  // 允许10分钟延迟
    .sideOutputLateData(lateDataTag)     // 侧输出流处理延迟数据
    .aggregate(new MyAggregate());

// 会话窗口优化（动态gap）
stream
    .keyBy(event -> event.userId)
    .window(EventTimeSessionWindows.withDynamicGap(
        (Event element) -> Time.minutes(element.activityDuration)
    ))
    .aggregate(new MyAggregate());
```

---

## 第五章：Hive性能调优

### 5.1 执行引擎选择

```sql
-- 设置执行引擎
SET hive.execution.engine = tez;  -- 或 spark

-- Tez优化
SET tez.am.resource.memory.mb = 4096;
SET tez.am.java.opts = -Xmx3276m;
SET tez.task.resource.memory.mb = 4096;
SET tez.task.java.opts = -Xmx3276m;

-- Spark优化
SET hive.spark.driver.memory = 4g;
SET hive.spark.executor.memory = 8g;
SET hive.spark.executor.cores = 4;
SET hive.spark.executor.instances = 10;
```

### 5.2 分区与分桶优化

```sql
-- 动态分区优化
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.exec.max.dynamic.partitions = 10000;
SET hive.exec.max.dynamic.partitions.pernode = 1000;

-- 分桶优化
CREATE TABLE user_events_bucketed (
    user_id BIGINT,
    event_time TIMESTAMP,
    event_type STRING
)
CLUSTERED BY (user_id) INTO 256 BUCKETS
STORED AS ORC;

-- 分桶表JOIN优化
SET hive.optimize.bucketmapjoin = true;
SET hive.auto.convert.sortmerge.join = true;
SET hive.optimize.bucketmapjoin.sortedmerge = true;

-- 分桶表采样
SELECT * FROM user_events_bucketed 
TABLESAMPLE(BUCKET 1 OUT OF 32 ON user_id);
```

### 5.3 向量化查询

```sql
-- 启用向量化查询
SET hive.vectorized.execution.enabled = true;
SET hive.vectorized.execution.reduce.enabled = true;

-- 检查向量化是否生效
EXPLAIN VECTORIZATION SELECT ...;

-- 批量大小
SET hive.vectorized.adaptor.usage.mode = chosen;  -- all, none, chosen
SET hive.vectorized.input.format.excludes = ;  -- 排除某些格式
```

### 5.4 CBO优化

```sql
-- 启用CBO（基于代价的优化）
SET hive.cbo.enable = true;
SET hive.compute.query.using.stats = true;
SET hive.stats.fetch.column.stats = true;
SET hive.stats.fetch.partition.stats = true;

-- 收集统计信息
ANALYZE TABLE users COMPUTE STATISTICS;
ANALYZE TABLE users COMPUTE STATISTICS FOR COLUMNS;

-- 查看统计信息
DESCRIBE FORMATTED users;

-- 连接优化
SET hive.auto.convert.join = true;
SET hive.auto.convert.join.noconditionaltask = true;
SET hive.auto.convert.join.noconditionaltask.size = 10000000;

-- MapJoin提示
SELECT /*+ MAPJOIN(small_table) */ *
FROM large_table l
JOIN small_table s ON l.id = s.id;
```

---

## 第六章：存储优化

### 6.1 小文件合并

```python
# Spark小文件合并
# 方法1：使用coalesce
(df.coalesce(10)  # 减少到10个文件
   .write
   .parquet("/path/to/output"))

# 方法2：使用repartition（更均衡）
(df.repartition(10)
   .write
   .parquet("/path/to/output"))

# 方法3：按列分区减少文件数
(df.write
   .partitionBy("date")
   .option("maxRecordsPerFile", 1000000)
   .parquet("/path/to/output"))

# Hive小文件合并
SET hive.merge.mapfiles = true;
SET hive.merge.mapredfiles = true;
SET hive.merge.size.per.task = 256000000;  -- 256MB
SET hive.merge.smallfiles.avgsize = 16000000;  -- 16MB

-- 手动合并
INSERT OVERWRITE TABLE target_table
SELECT * FROM target_table;
```

### 6.2 数据压缩

```python
# 压缩格式选择
"""
压缩格式对比：
┌──────────┬──────────┬──────────┬──────────┬──────────┐
│ 格式     │ 压缩率   │ 压缩速度 │ 解压速度 │ 是否可分 │
├──────────┼──────────┼──────────┼──────────┼──────────┤
│ Gzip     │ 高       │ 中       │ 中       │ 否       │
│ Snappy   │ 中       │ 快       │ 快       │ 否       │
│ LZO      │ 中       │ 快       │ 快       │ 是       │
│ LZ4      │ 中       │ 很快     │ 很快     │ 否       │
│ Zstd     │ 高       │ 快       │ 快       │ 否       │
│ Bzip2    │ 很高     │ 慢       │ 中       │ 是       │
└──────────┴──────────┴──────────┴──────────┴──────────┘

推荐：
- 计算密集型：Snappy、LZ4
- 存储密集型：Zstd、Gzip
- 需要分片：LZO、Bzip2
"""

# Spark压缩配置
spark.conf.set("spark.sql.parquet.compression.codec", "zstd")
spark.conf.set("spark.sql.orc.compression.codec", "zlib")
spark.conf.set("spark.io.compression.codec", "zstd")
spark.conf.set("spark.io.compression.zstd.level", 3)

# MapReduce压缩
# mapred-site.xml
"""
mapreduce.map.output.compress = true
mapreduce.map.output.compress.codec = org.apache.hadoop.io.compress.SnappyCodec
mapreduce.output.fileoutputformat.compress = true
mapreduce.output.fileoutputformat.compress.codec = org.apache.hadoop.io.compress.ZStandardCodec
"""
```

### 6.3 数据分区策略

```python
# 合理的分区策略
# ❌ 分区过多
df.write.partitionBy("timestamp")  # 每秒一个分区，太多！

# ✅ 按天分区
df.withColumn("date", F.to_date("timestamp")) \
  .write \
  .partitionBy("date")

# ✅ 多级分区
df.write \
  .partitionBy("year", "month", "day") \
  .parquet("/path/to/output")

# 分区裁剪优化
# 查询时指定分区过滤
spark.read.parquet("/path/to/data") \
    .filter(col("date").between("2024-01-01", "2024-01-31")) \
    .show()

# 动态分区覆盖
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
```

---

## 第七章：网络与IO优化

### 7.1 网络优化

```bash
# Linux网络参数优化
# /etc/sysctl.conf

# TCP缓冲区大小
net.core.rmem_max = 134217728
net.core.wmem_max = 134217728
net.ipv4.tcp_rmem = 4096 87380 134217728
net.ipv4.tcp_wmem = 4096 65536 134217728

# 连接跟踪
net.netfilter.nf_conntrack_max = 1000000
net.ipv4.tcp_max_syn_backlog = 65536

# 端口范围
net.ipv4.ip_local_port_range = 1024 65535

# 启用快速回收
net.ipv4.tcp_tw_reuse = 1
net.ipv4.tcp_tw_recycle = 1

# 应用配置
sysctl -p
```

### 7.2 磁盘IO优化

```bash
# 磁盘调度算法
echo deadline > /sys/block/sda/queue/scheduler

# 预读大小
blockdev --setra 16384 /dev/sda

# 文件系统挂载选项
# /etc/fstab
UUID=xxx /data ext4 defaults,noatime,nodiratime 0 0

# HDFS DataNode磁盘均衡
hdfs diskbalancer -plan datanode-host
hdfs diskbalancer -execute plan.json
```

### 7.3 HDFS短路读取

```xml
<!-- hdfs-site.xml -->
<property>
    <name>dfs.client.read.shortcircuit</name>
    <value>true</value>
</property>

<property>
    <name>dfs.domain.socket.path</name>
    <value>/var/lib/hadoop-hdfs/dn_socket</value>
</property>

<property>
    <name>dfs.client.read.shortcircuit.buffer.size</name>
    <value>131072</value>  <!-- 128KB -->
</property>
```

---

## 第八章：JVM调优

### 8.1 GC调优

```bash
# G1GC配置（推荐用于大内存）
-XX:+UseG1GC
-XX:MaxGCPauseMillis=200
-XX:G1HeapRegionSize=16m
-XX:InitiatingHeapOccupancyPercent=35
-XX:G1ReservePercent=15

# CMS配置（低延迟场景）
-XX:+UseConcMarkSweepGC
-XX:CMSInitiatingOccupancyFraction=70
-XX:+UseCMSInitiatingOccupancyOnly
-XX:+CMSParallelRemarkEnabled

# ZGC配置（JDK 11+，超低延迟）
-XX:+UseZGC
-XX:+ZGenerational  # JDK 21+

# GC日志
-XX:+PrintGCDetails
-XX:+PrintGCDateStamps
-XX:+PrintGCTimeStamps
-Xloggc:/var/log/gc.log
-XX:+UseGCLogFileRotation
-XX:NumberOfGCLogFiles=10
-XX:GCLogFileSize=100M
```

### 8.2 内存调优

```bash
# 堆内存设置
-Xms32g  # 初始堆内存
-Xmx32g  # 最大堆内存

# 新生代设置
-Xmn12g  # 新生代大小
-XX:SurvivorRatio=8
-XX:MaxTenuringThreshold=15

# 元空间
-XX:MetaspaceSize=256m
-XX:MaxMetaspaceSize=512m

# 堆外内存
-XX:MaxDirectMemorySize=8g

# OOM时生成堆转储
-XX:+HeapDumpOnOutOfMemoryError
-XX:HeapDumpPath=/var/log/heapdump.hprof

# 退出时执行Full GC（释放内存）
-XX:+ExplicitGCInvokesConcurrent
```

### 8.3 Spark JVM配置

```bash
# spark-defaults.conf
spark.executor.extraJavaOptions=-XX:+UseG1GC -XX:MaxGCPauseMillis=200 -XX:+UnlockDiagnosticVMOptions -XX:+DebugNonSafepoints
spark.driver.extraJavaOptions=-XX:+UseG1GC -XX:MaxGCPauseMillis=200

# 动态内存分配
spark.shuffle.service.enabled=true
spark.dynamicAllocation.enabled=true
spark.dynamicAllocation.minExecutors=2
spark.dynamicAllocation.maxExecutors=100
spark.dynamicAllocation.initialExecutors=10
spark.dynamicAllocation.executorIdleTimeout=60s
```

---

## 第九章：性能监控与诊断

### 9.1 监控指标

```python
# Spark性能监控
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

# 获取Spark UI信息
sc = spark.sparkContext
print(f"Application ID: {sc.applicationId}")
print(f"Spark UI: {sc.uiWebUrl}")

# 获取任务统计
status = sc.statusTracker()
print(f"Active Jobs: {len(status.getActiveJobsIds())}")
print(f"Active Stages: {len(status.getActiveStageIds())}")

# 自定义指标收集
from pyspark.sql.functions import spark_partition_id

# 分析数据倾斜
skew_analysis = df.withColumn("partition_id", spark_partition_id()) \
    .groupBy("partition_id") \
    .count() \
    .orderBy("count", ascending=False)

skew_analysis.show()

# 计算倾斜度
stats = skew_analysis.selectExpr(
    "max(count) as max_count",
    "min(count) as min_count",
    "avg(count) as avg_count",
    "stddev(count) as stddev_count"
).collect()[0]

skew_ratio = stats["max_count"] / stats["avg_count"]
print(f"数据倾斜度: {skew_ratio:.2f}")
```

### 9.2 诊断工具

```python
# 1. Spark History Server分析
# 查看已完成任务的详细信息

# 2. 火焰图生成（Linux）
# 使用async-profiler
# ./profiler.sh -d 60 -f /tmp/flamegraph.html <pid>

# 3. GC日志分析
# 使用GCViewer或GCEasy

# 4. 堆转储分析
# 使用Eclipse MAT或VisualVM

# 5. 性能分析脚本
import subprocess
import json

def analyze_spark_job(app_id):
    """分析Spark作业性能"""
    # 获取REST API数据
    cmd = f"curl -s http://spark-history-server:18080/api/v1/applications/{app_id}"
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    
    if result.returncode == 0:
        app_info = json.loads(result.stdout)
        
        # 分析关键指标
        analysis = {
            "app_id": app_id,
            "duration": app_info.get("attempts", [{}])[0].get("duration"),
            "num_tasks": 0,
            "failed_tasks": 0,
            "stages": []
        }
        
        # 获取stages信息
        stages_cmd = f"curl -s http://spark-history-server:18080/api/v1/applications/{app_id}/stages"
        stages_result = subprocess.run(stages_cmd, shell=True, capture_output=True, text=True)
        
        if stages_result.returncode == 0:
            stages = json.loads(stages_result.stdout)
            for stage in stages:
                analysis["num_tasks"] += stage.get("numTasks", 0)
                analysis["failed_tasks"] += stage.get("numFailedTasks", 0)
                analysis["stages"].append({
                    "stage_id": stage.get("stageId"),
                    "duration": stage.get("duration"),
                    "input_bytes": stage.get("inputBytes"),
                    "shuffle_read": stage.get("shuffleReadBytes"),
                    "shuffle_write": stage.get("shuffleWriteBytes")
                })
        
        return analysis
    
    return None

# 使用示例
# analysis = analyze_spark_job("application_1234567890_0001")
# print(json.dumps(analysis, indent=2))
```

### 9.3 性能调优检查清单

```
┌─────────────────────────────────────────────────────────────┐
│                    性能调优检查清单                          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  数据层面                                                   │
│  □ 数据格式是否最优（Parquet/ORC）                          │
│  □ 压缩算法是否合适                                         │
│  □ 分区策略是否合理                                         │
│  □ 是否存在小文件问题                                       │
│  □ 是否存在数据倾斜                                         │
│                                                             │
│  计算层面                                                   │
│  □ 并行度是否合适                                           │
│  □ Shuffle操作是否必要                                      │
│  □ 广播Join是否生效                                         │
│  □ 缓存使用是否合理                                         │
│  □ UDF是否高效                                              │
│                                                             │
│  资源层面                                                   │
│  □ 内存配置是否合理                                         │
│  □ CPU利用率是否充分                                        │
│  □ 网络IO是否瓶颈                                           │
│  □ 磁盘IO是否瓶颈                                           │
│  □ GC是否频繁                                               │
│                                                             │
│  配置层面                                                   │
│  □ 序列化方式是否最优                                       │
│  □ 网络缓冲区大小                                           │
│  □ 文件块大小                                               │
│  □ JVM参数优化                                              │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 9.4 学习路径

```
┌─────────────────────────────────────────────────────────────┐
│                    性能调优学习路径                          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  初级                                                        │
│  ├── 理解性能调优基本概念                                   │
│  ├── 掌握常用监控工具                                       │
│  ├── 了解常见性能瓶颈                                       │
│  └── 能够进行基础配置优化                                   │
│                                                             │
│  中级                                                        │
│  ├── 深入理解JVM原理和GC机制                                │
│  ├── 掌握数据倾斜处理方法                                   │
│  ├── 能够进行存储格式优化                                   │
│  ├── 熟练使用性能分析工具                                   │
│  └── 能够诊断和解决常见性能问题                             │
│                                                             │
│  高级                                                        │
│  ├── 深入理解分布式计算原理                                 │
│  ├── 掌握内核和网络调优                                     │
│  ├── 能够设计高性能架构                                     │
│  ├── 具备源码级调优能力                                     │
│  └── 能够建立性能测试体系                                   │
│                                                             │
│  专家                                                        │
│  ├── 大规模集群性能优化                                     │
│  ├── 全链路性能调优                                         │
│  ├── 性能建模和预测                                         │
│  ├── 自动化性能优化                                         │
│  └── 性能调优方法论建设                                     │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
