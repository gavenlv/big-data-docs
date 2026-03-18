# Spark 大数据处理 - 从零基础到专家

## 目录

- [第一章：Spark 概述](#第一章spark-概述)
- [第二章：Spark 核心概念](#第二章spark-核心概念)
- [第三章：RDD 编程](#第三章rdd-编程)
- [第四章：DataFrame 与 Dataset](#第四章dataframe-与-dataset)
- [第五章：Spark SQL](#第五章spark-sql)
- [第六章：Spark Streaming](#第六章spark-streaming)
- [第七章：Spark 集群部署](#第七章spark-集群部署)
- [第八章：Spark 性能优化](#第八章spark-性能优化)
- [第九章：Spark 高级特性](#第九章spark-高级特性)
- [第十章：Spark 最佳实践](#第十章spark-最佳实践)

---

## 第一章：Spark 概述

### 1.1 什么是 Spark？

Apache Spark 是一个统一的大数据处理引擎，提供分布式、容错的数据处理能力，支持批处理、流处理、机器学习、图计算等多种数据处理模式。

```
Spark 定位
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                    Spark 生态系统                     │    │
│  ├─────────────────────────────────────────────────────┤    │
│  │                                                     │    │
│  │  ┌─────────┐  ┌─────────┐  ┌─────────┐          │    │
│  │  │Spark SQL│  │Streaming│  │  MLlib  │          │    │
│  │  │ 批处理   │  │ 流处理  │  │ 机器学习 │          │    │
│  │  └─────────┘  └─────────┘  └─────────┘          │    │
│  │                                                     │    │
│  │  ┌─────────────────────────────────────────────┐  │    │
│  │  │         Spark Core (核心引擎)               │  │    │
│  │  │    RDD | DAG | 调度器 | 内存管理           │  │    │
│  │  └─────────────────────────────────────────────┘  │    │
│  │                                                     │    │
│  │  ┌─────────────────────────────────────────────┐  │    │
│  │  │        Spark Commons (底层支撑)             │  │    │
│  │  │         Hadoop YARN | Kubernetes            │  │    │
│  │  └─────────────────────────────────────────────┘  │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.2 Spark 特点

```
Spark 核心特性
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 速度快                                                  │
│     - 基于内存计算，比 Hadoop MapReduce 快 10-100倍         │
│     - 支持 DAG 优化，减少数据落盘                           │
│     - 增量计算和缓存机制                                    │
│                                                             │
│  2. 易用性                                                  │
│     - 支持 Java、Scala、Python、R 语言                     │
│     - 丰富的 API                                           │
│     - 支持 SQL 查询                                         │
│                                                             │
│  3. 通用性                                                  │
│     - 批处理（Spark Core）                                 │
│     - 流处理（Spark Streaming / Structured Streaming）    │
│     - 机器学习（MLlib）                                    │
│     - 图计算（GraphX）                                      │
│                                                             │
│  4. 兼容性                                                  │
│     - 支持 YARN、Kubernetes、Mesos 调度                   │
│     - 可访问 HDFS、Hive、HBase、Cassandra 等数据源        │
│     - 独立部署模式                                          │
│                                                             │
│  5. 容错性                                                  │
│     - 基于 RDD 血缘关系实现容错                            │
│     - 支持 Checkpoint 机制                                 │
│     - 数据副本和重试机制                                    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.3 Spark 与 Hadoop 对比

| 特性 | Hadoop MapReduce | Spark |
|------|------------------|-------|
| 计算模型 | 批量处理 | 批处理+流处理 |
| 内存使用 | 磁盘 IO 密集 | 内存计算 |
| 速度 | 较慢 | 快 10-100 倍 |
| 编程模型 | Map+Reduce | RDD DAG |
| 容错 | Task 级别 | RDD 血缘 |
| 生态丰富度 | 成熟 | 快速完善 |
| 学习曲线 | 较陡 | 较平缓 |

### 1.4 Spark 版本与生态

| 版本 | 发布年份 | 主要特性 |
|------|----------|----------|
| Spark 1.x | 2014-2015 | 基础 RDD、Spark SQL、MLlib |
| Spark 2.x | 2016-2019 | Dataset API、Structured Streaming、SparkSession |
| Spark 3.x | 2020+ | GPU 加速、Adaptive Query Execution、SQL 增强 |

---

## 第二章：Spark 核心概念

### 2.1 Spark 架构

```
Spark 架构图
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│                      Driver (驱动器)                         │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • SparkContext                                      │    │
│  │  • DAGScheduler                                      │    │
│  │  • TaskScheduler                                     │    │
│  │  • SparkSession                                      │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                    │
│                         ▼                                    │
│                   Master (主节点)                            │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 资源管理                                          │    │
│  │  • Application 注册                                   │    │
│  │  • Worker 监控                                       │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                    │
│         ┌───────────────┼───────────────┐                   │
│         ▼               ▼               ▼                   │
│  ┌────────────┐   ┌────────────┐   ┌────────────┐          │
│  │  Executor  │   │  Executor  │   │  Executor  │          │
│  │   (执行器)  │   │   (执行器)  │   │   (执行器)  │          │
│  │  ┌──────┐  │   │  ┌──────┐  │   │  ┌──────┐  │          │
│  │  │ Task │  │   │  │ Task │  │   │  │ Task │  │          │
│  │  └──────┘  │   │  └──────┘  │   │  └──────┘  │          │
│  │  ┌──────┐  │   │  ┌──────┐  │   │  ┌──────┐  │          │
│  │  │ Cache│  │   │  │ Cache│  │   │  │ Cache│  │          │
│  │  └──────┘  │   │  └──────┘  │   │  └──────┘  │          │
│  └────────────┘   └────────────┘   └────────────┘          │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.2 核心组件

```
Spark 核心组件说明
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  SparkContext / SparkSession                                │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 应用程序入口                                      │    │
│  │  • 与集群管理器通信                                  │    │
│  │  • 创建 RDD/DataFrame                               │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  DAGScheduler                                               │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 将作业转换为 DAG                                  │    │
│  │  • 划分 Stage                                        │    │
│  │  • 优化执行计划                                      │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  TaskScheduler                                              │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 任务调度与执行                                    │    │
│  │  • 失败任务重试                                      │    │
│  │  • 数据本地性优化                                    │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Executor                                                   │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 执行具体计算任务                                  │    │
│  │  • 缓存数据                                          │    │
│  │  • 向 Driver 汇报状态                               │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.3 RDD 概念

```markdown
RDD (Resilient Distributed Dataset) 弹性分布式数据集

核心特性：
- 分布式：数据存储在集群多个节点
- 弹性：支持数据重算和容错
- 不可变：数据创建后不可修改
- 并行：支持分布式并行计算

RDD 创建方式：
1. 从外部数据源创建
   val rdd = sc.textFile("hdfs://path/to/file")
   
2. 从集合创建
   val rdd = sc.parallelize(List(1, 2, 3, 4, 5))
   
3. 从其他 RDD 转换
   val rdd2 = rdd1.map(x => x * 2)
```

### 2.4 Spark 执行流程

```
Spark 执行流程
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 应用提交                                                │
│     ┌──────────┐                                           │
│     │  Client  │ ──── spark-submit                         │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  2. SparkContext 初始化                                    │
│     ┌──────────┐                                           │
│     │ SparkCtx │ ──── 创建 DAGScheduler                     │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  3. 提交 Job                                               │
│     ┌──────────┐                                           │
│     │ Action   │ ──── 触发 Job 提交                        │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  4. DAG 构建                                               │
│     ┌──────────┐                                           │
│     │DAGScheduler│ ──── 构建 DAG                           │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  5. Stage 划分                                            │
│     ┌──────────┐                                           │
│     │ Stage 划分 │ ──── 宽依赖划分 Stage                   │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  6. Task 调度                                             │
│     ┌──────────┐                                           │
│     │TaskSched │ ──── 提交 TaskSet 到集群                  │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  7. Task 执行                                              │
│     ┌──────────────────────────────────────────┐           │
│     │  Executor 执行 Task                        │           │
│     │  ┌─────┐  ┌─────┐  ┌─────┐              │           │
│     │  │Task1│  │Task2│  │Task3│              │           │
│     │  └─────┘  └─────┘  └─────┘              │           │
│     └──────────────────────────────────────────┘           │
│            │                                                │
│            ▼                                                │
│  8. 结果返回                                               │
│     ┌──────────┐                                           │
│     │ 返回结果 │                                           │
│     └──────────┘                                           │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第三章：RDD 编程

### 3.1 RDD 创建

```scala
import org.apache.spark.{SparkConf, SparkContext}

object RDDCreation {
  def main(args: Array[String]): Unit = {
    // 创建 Spark 配置
    val conf = new SparkConf()
      .setAppName("RDD Creation Demo")
      .setMaster("local[*]")
    
    // 创建 SparkContext
    val sc = new SparkContext(conf)
    
    // 方法1：从集合创建
    val rdd1 = sc.parallelize(List(1, 2, 3, 4, 5))
    val rdd2 = sc.makeRDD(Array(1, 2, 3, 4, 5))
    
    // 方法2：从文件创建
    val textRDD = sc.textFile("hdfs://path/to/file.txt")
    val textRDD2 = sc.textFile("hdfs://path/to/dir/*")
    val wholeRDD = sc.wholeTextFiles("hdfs://path/to/dir")
    
    // 方法3：从其他 RDD 转换
    val mappedRDD = rdd1.map(_ * 2)
    
    // 方法4：从 Hive 表读取
    val hiveRDD = sc.sql("SELECT * FROM table_name").rdd
    
    // 方法5：从 JDBC 读取
    val jdbcRDD = new JdbcRDD(
      sc,
      () => DriverManager.getConnection("jdbc:mysql://localhost:3306/db"),
      "SELECT * FROM table WHERE id >= ? AND id <= ?",
      1, 100, 10,
      r => (r.getInt(1), r.getString(2))
    )
    
    sc.stop()
  }
}
```

### 3.2 转换操作

```scala
// 基础转换
val rdd = sc.parallelize(List(1, 2, 3, 4, 5))

// map: 对每个元素进行转换
val mapped = rdd.map(_ * 2)  // List(2, 4, 6, 8, 10)

// filter: 过滤元素
val filtered = rdd.filter(_ > 2)  // List(3, 4, 5)

// flatMap: 扁平化映射
val words = sc.parallelize(List("hello world", "spark is fast"))
val flatMapped = words.flatMap(_.split(" "))  // List(hello, world, spark, is, fast)

// mapPartitions: 按分区处理（适合数据库连接等）
val partitioned = rdd.mapPartitions(iter => {
  iter.map(_ * 2)
}, preservesPartitioning = true)

// union: 并集
val rdd1 = sc.parallelize(List(1, 2, 3))
val rdd2 = sc.parallelize(List(3, 4, 5))
val unionRDD = rdd1.union(rdd2)  // List(1, 2, 3, 3, 4, 5)

// intersection: 交集
val intersectRDD = rdd1.intersection(rdd2)  // List(3)

// subtract: 差集
val subtractRDD = rdd1.subtract(rdd2)  // List(1, 2)

// distinct: 去重
val distinctRDD = unionRDD.distinct()  // List(1, 2, 3, 4, 5)

// sample: 采样
val sampled = rdd.sample(withReplacement = false, fraction = 0.5)

// coalesce / repartition: 重分区
val coalesced = rdd.coalesce(2)
val repartitioned = rdd.repartition(10)

// sortBy: 排序
val sorted = rdd.sortBy(x => x, ascending = false)
```

### 3.3 行动操作

```scala
val rdd = sc.parallelize(List(1, 2, 3, 4, 5))

// collect: 返回所有元素到 Driver
val data = rdd.collect()  // Array(1, 2, 3, 4, 5)

// count: 统计元素个数
val count = rdd.count()  // 5

// first / take: 返回第一个/前N个元素
val first = rdd.first()  // 1
val take3 = rdd.take(3)  // Array(1, 2, 3)

// reduce: 聚合
val sum = rdd.reduce(_ + _)  // 15

// fold: 带初始值的聚合
val sumWithZero = rdd.fold(0)(_ + _)  // 15

// aggregate: 更通用的聚合
val avg = rdd.aggregate((0, 0))(
  (acc, value) => (acc._1 + value, acc._2 + 1),
  (acc1, acc2) => (acc1._1 + acc2._1, acc1._2 + acc2._2)
)
val result = avg._1.toDouble / avg._2  // 3.0

// foreach / foreachPartition: 遍历
rdd.foreach(println)
rdd.foreachPartition(iter => {
  iter.foreach(println)
})

// countByKey: 按键统计
val pairRDD = sc.parallelize(List(("a", 1), ("b", 2), ("a", 3)))
val keyCounts = pairRDD.countByKey()  // Map(a -> 2, b -> 1)

// saveAsTextFile: 保存为文本文件
rdd.saveAsTextFile("hdfs://path/to/output")

// saveAsSequenceFile: 保存为 SequenceFile
rdd.saveAsSequenceFile("hdfs://path/to/output")
```

### 3.4 键值对 RDD 操作

```scala
val pairRDD = sc.parallelize(
  List(("a", 1), ("b", 2), ("a", 3), ("b", 4), ("c", 5))
)

// groupByKey: 按键分组
val grouped = pairRDD.groupByKey()  // Map(a -> [1, 3], b -> [2, 4], c -> [5])

// reduceByKey: 按键聚合（推荐，效率更高）
val reduced = pairRDD.reduceByKey(_ + _)  // Map(a -> 4, b -> 6, c -> 5)

// aggregateByKey: 更通用的按键聚合
val aggregated = pairRDD.aggregateByKey((0, 0))(
  (acc, value) => (acc._1 + value, acc._2 + 1),
  (acc1, acc2) => (acc1._1 + acc2._1, acc1._2 + acc2._2)
)  // Map(a -> (4, 2), b -> (6, 2), c -> (5, 1))

// foldByKey: 带初始值的按键聚合
val folded = pairRDD.foldByKey(0)(_ + _)  // Map(a -> 4, b -> 6, c -> 5)

// sortByKey: 按键排序
val sorted = pairRDD.sortByKey()  // Map(a -> [1, 3], b -> [2, 4], c -> [5])

// join: 连接操作
val rdd1 = sc.parallelize(List(("a", 1), ("b", 2)))
val rdd2 = sc.parallelize(List(("a", 10), ("c", 30)))
val joined = rdd1.join(rdd2)  // Map(a -> (1, 10))

// leftOuterJoin / rightOuterJoin
val leftJoined = rdd1.leftOuterJoin(rdd2)  // Map(a -> (1, Some(10)), b -> (2, None))
val rightJoined = rdd1.rightOuterJoin(rdd2)  // Map(a -> (Some(1), 10), c -> (None, 30))

// cogroup: 按键协同分组
val cogrouped = rdd1.cogroup(rdd2)  // 协同分组
```

---

## 第四章：DataFrame 与 Dataset

### 4.1 DataFrame 概述

```
DataFrame 特性
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  DataFrame = RDD + Schema                                  │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  列名1    │  列名2    │  列名3    │  列名4         │    │
│  ├───────────┼───────────┼───────────┼───────────────┤    │
│  │   数据    │   数据    │   数据    │   数据         │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  特点：                                                     │
│  - 分布式表格数据结构                                        │
│  - 带有 Schema 信息（列名、类型）                           │
│  - 支持 SQL 查询                                            │
│  - 优化执行计划（Catalyst 优化器）                         │
│  - 支持多种语言 API                                         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 4.2 DataFrame 创建

```scala
import org.apache.spark.sql.{SparkSession, Row}
import org.apache.spark.sql.types._

val spark = SparkSession.builder()
  .appName("DataFrame Demo")
  .master("local[*]")
  .getOrCreate()

// 从集合创建
val df1 = spark.createDataFrame(List(
  (1, "Alice", 25),
  (2, "Bob", 30),
  (3, "Charlie", 35)
)).toDF("id", "name", "age")

// 使用 SparkSession 创建
val data = Seq(
  (1, "Alice", 25),
  (2, "Bob", 30),
  (3, "Charlie", 35)
)
val df2 = spark.createDataFrame(data)
  .toDF("id", "name", "age")

// 使用 Row 和 Schema
val schema = StructType(List(
  StructField("id", IntegerType, false),
  StructField("name", StringType, true),
  StructField("age", IntegerType, true)
))
val rows = List(
  Row(1, "Alice", 25),
  Row(2, "Bob", 30),
  Row(3, "Charlie", 35)
)
val df3 = spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)

// 从文件读取
val jsonDF = spark.read.json("path/to/file.json")
val csvDF = spark.read.csv("path/to/file.csv")
val parquetDF = spark.read.parquet("path/to/file.parquet")

// 从 Hive 表读取
val hiveDF = spark.table("hive_table_name")

// 从 JDBC 读取
val jdbcDF = spark.read.format("jdbc")
  .option("url", "jdbc:mysql://localhost:3306/db")
  .option("dbtable", "table_name")
  .option("user", "username")
  .option("password", "password")
  .load()
```

### 4.3 DataFrame 操作

```scala
val df = spark.read.json("path/to/data.json")

// 查看数据
df.show()                    // 显示数据
df.show(10, false)          // 显示10行，不截断
df.printSchema()             // 显示表结构
df.columns                   // 列名数组
df.dtypes                   // 列名和类型

// 选择列
df.select("name", "age")               // 选择指定列
df.select($"name", $"age" + 1)         // 使用 Column 表达式
df.select(col("name"), col("age") * 2) // 使用 col 函数

// 过滤数据
df.filter($"age" > 25)                 // 条件过滤
df.where($"name" === "Alice")          // where 别名
df.filter($"name".startsWith("A"))     // 字符串函数

// 去重
df.distinct()                          // 全局去重
df.dropDuplicates("name")              // 按列去重

// 排序
df.orderBy($"age".desc)                // 降序排序
df.sort($"age".asc, $"name".desc)      // 多列排序

// 限制
df.limit(10)                           // 限制返回行数

// 重命名列
df.withColumnRenamed("name", "newName")
df.withColumn("ageDouble", $"age" * 2)  // 添加新列

// 删除列
df.drop("age")

// 聚合
df.groupBy("dept").count()             // 分组计数
df.groupBy("dept").avg("salary")       // 分组平均
df.groupBy("dept").agg(
  "salary" -> "avg",
  "age" -> "max"
)                                      // 多聚合

// join 操作
val df1 = spark.createDataFrame(...).toDF("id", "name")
val df2 = spark.createDataFrame(...).toDF("id", "salary")

df1.join(df2, "id")                    // 内连接
df1.join(df2, Seq("id"), "left")       // 左外连接
df1.join(df2, $"df1.id" === $"df2.id") // 条件连接

// SQL 查询
df.createOrReplaceTempView("people")
val result = spark.sql("SELECT name, age FROM people WHERE age > 25")
```

### 4.4 Dataset 编程

```scala
// Dataset = RDD + DataFrame (强类型)
case class Person(id: Int, name: String, age: Int)

// 创建 Dataset
val personDS = spark.createDataset[List](
  Person(1, "Alice", 25),
  Person(2, "Bob", 30)
)

// 从 DataFrame 转换
val df = spark.read.json("path/to/data.json")
val ds = df.as[Person]

// Dataset 操作
val filtered = ds.filter(p => p.age > 25)
val mapped = ds.map(p => (p.name, p.age * 2))

// RDD 与 Dataset 互转
val rdd = ds.rdd
val dsFromRDD = spark.createDataset(rdd)

// DataFrame 与 Dataset 互转
val dfFromDS = ds.toDF()
val dsFromDF = df.as[Person]
```

---

## 第五章：Spark SQL

### 5.1 Spark SQL 概述

```
Spark SQL 架构
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│                      Spark SQL                              │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                    SQL Parser                         │    │
│  │               (SQL 解析器)                            │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                    │
│                         ▼                                    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                Catalyst Optimizer                    │    │
│  │                  (Catalyst 优化器)                    │    │
│  │  ┌─────────────┐  ┌─────────────┐                  │    │
│  │  │  逻辑计划   │  │  物理计划   │                  │    │
│  │  │  Logical   │  │  Physical   │                  │    │
│  │  └─────────────┘  └─────────────┘                  │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                    │
│                         ▼                                    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                    Code Generation                   │    │
│  │                  (代码生成)                          │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                    │
│                         ▼                                    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                    Execution                          │    │
│  │                   (执行引擎)                          │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 5.2 Spark SQL 查询

```scala
val spark = SparkSession.builder()
  .appName("Spark SQL Demo")
  .enableHiveSupport()
  .getOrCreate()

// 创建临时视图
val df = spark.read.json("path/to/people.json")
df.createOrReplaceTempView("people")

// 基本查询
spark.sql("SELECT * FROM people").show()
spark.sql("SELECT name, age FROM people WHERE age > 25").show()

// 聚合查询
spark.sql("""
  SELECT dept, AVG(salary) as avg_salary, COUNT(*) as count
  FROM employees
  GROUP BY dept
  HAVING COUNT(*) > 10
""").show()

// JOIN 查询
spark.sql("""
  SELECT e.name, d.dept_name
  FROM employees e
  JOIN departments d ON e.dept_id = d.dept_id
""").show()

// 子查询
spark.sql("""
  SELECT name, salary
  FROM employees
  WHERE salary > (SELECT AVG(salary) FROM employees)
""").show()

// 窗口函数
spark.sql("""
  SELECT 
    name,
    dept,
    salary,
    AVG(salary) OVER (PARTITION BY dept) as dept_avg_salary,
    RANK() OVER (PARTITION BY dept ORDER BY salary DESC) as dept_rank
  FROM employees
""").show()
```

### 5.3 DataFrame 与 SQL 混合编程

```scala
// DataFrame API
import org.apache.spark.sql.functions._

val df = spark.read.json("path/to/employees.json")

// 使用 DSL
df.select($"name", $"salary", $"dept")
  .filter($"salary" > 5000)
  .groupBy($"dept")
  .agg(avg($"salary").as("avg_salary"))
  .orderBy($"avg_salary".desc)
  .show()

// 与 SQL 混合
df.createOrReplaceTempView("emp")

// 使用 SQL 函数
spark.sql("""
  SELECT 
    name,
    salary,
    CASE 
      WHEN salary > 10000 THEN 'A'
      WHEN salary > 5000 THEN 'B'
      ELSE 'C'
    END as grade
  FROM emp
""").show()

// 使用内置函数
import org.apache.spark.sql.functions._
df.select(
  $"name",
  upper($"name").as("name_upper"),
  concat_ws("-", $"dept", $"title").as("dept_title"),
  datediff(current_date(), $"hire_date").as("days_employed"),
  when($"salary" > 10000, "high")
    .when($"salary" > 5000, "medium")
    .otherwise("low")
    .as("salary_level")
).show()
```

### 5.4 数据源

```scala
// 读取多种数据源
val jsonDF = spark.read.format("json").load("path/to/data.json")
val parquetDF = spark.read.format("parquet").load("path/to/data.parquet")
val csvDF = spark.read.format("csv")
  .option("header", "true")
  .option("delimiter", ",")
  .load("path/to/data.csv")
val orcDF = spark.read.format("orc").load("path/to/data.orc")

// JDBC 数据源
val jdbcDF = spark.read.format("jdbc")
  .option("url", "jdbc:mysql://localhost:3306/db")
  .option("dbtable", "(SELECT * FROM table) as t")
  .option("user", "username")
  .option("password", "password")
  .option("numPartitions", 10)
  .option("partitionColumn", "id")
  .option("lowerBound", 1)
  .option("upperBound", 10000)
  .load()

// 写入数据
df.write.format("parquet")
  .mode("overwrite")
  .partitionBy("year", "month")
  .save("path/to/output")

// 写入模式
// overwrite: 覆盖
// append: 追加
// ignore: 忽略（如果存在）
// error: 报错（默认）
df.write.mode("overwrite").saveAsTable("table_name")

// 写入 Hive 表
df.write.mode("overwrite")
  .partitionBy("dept")
  .saveAsTable("hive_table_name")
```

---

## 第六章：Spark Streaming

### 6.1 Spark Streaming 概述

```
Spark Streaming 工作流程
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                   Input DStream                      │    │
│  │         (输入数据流，微批次)                          │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                    │
│                         ▼                                    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                   DStream                            │    │
│  │  ┌───────┐  ┌───────┐  ┌───────┐  ┌───────┐       │    │
│  │  │Batch 1│  │Batch 2│  │Batch 3│  │Batch 4│       │    │
│  │  │  RDD  │  │  RDD  │  │  RDD  │  │  RDD  │       │    │
│  │  └───────┘  └───────┘  └───────┘  └───────┘       │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                    │
│                         ▼                                    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │               Transformation                         │    │
│  │         (DStream 转换操作)                           │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                    │
│                         ▼                                    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                 Output                               │    │
│  │              (输出操作)                              │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  批处理间隔：默认 1 秒，可配置                               │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 6.2 DStream 编程

```scala
import org.apache.spark.streaming.{Seconds, StreamingContext}
import org.apache.spark.streaming.kafka010.KafkaUtils

val ssc = new StreamingContext(spark.sparkContext, Seconds(1))

// 从 Socket 创建 DStream
val socketStream = ssc.socketTextStream("localhost", 9999)

// 从文件创建 DStream
val fileStream = ssc.textFileStream("hdfs://path/to/directory")

// DStream 转换操作
val words = socketStream.flatMap(_.split(" "))
val pairs = words.map(word => (word, 1))
val wordCounts = pairs.reduceByKey(_ + _)

// DStream 输出操作
wordCounts.print()
wordCounts.saveAsTextFiles("hdfs://path/to/output", "txt")
wordCounts.foreachRDD { rdd =>
  val count = rdd.collect().sum
  println(s"Total words: $count")
}

// 窗口操作
// 窗口大小：10秒，滑动间隔：5秒
val windowed = socketStream.window(Seconds(10), Seconds(5))
val windowCounts = socketStream.countByWindow(Seconds(10), Seconds(5))
val windowWordCounts = socketStream
  .flatMap(_.split(" "))
  .map((_, 1))
  .reduceByKeyAndWindow(_ + _, _ - _, Seconds(10), Seconds(5))

// 状态管理
def updateFunction(newValues: Seq[Int], runningCount: Option[Int]): Option[Int] = {
  val newCount = runningCount.getOrElse(0) + newValues.sum
  Some(newCount)
}

val runningCounts = socketStream
  .map((_, 1))
  .updateStateByKey(updateFunction)

// 缓存和持久化
socketStream.cache()

// 启动和停止
ssc.start()
ssc.awaitTermination()
// ssc.stop(stopSparkContext = true)
```

### 6.3 Kafka 集成

```scala
import org.apache.spark.streaming.kafka010._
import org.apache.spark.streaming.kafka010.LocationStrategies.PreferConsistent
import org.apache.spark.streaming.kafka010.ConsumerStrategies.Subscribe

val kafkaParams = Map(
  "bootstrap.servers" -> "localhost:9092",
  "group.id" -> "spark-streaming-group",
  "auto.offset.reset" -> "latest",
  "enable.auto.commit" -> "false"
)

val topics = Array("topic1", "topic2")

// 创建 Kafka DStream
val kafkaStream = KafkaUtils.createDirectStream[
  String,
  String,
  StringDecoder,
  StringDecoder
](ssc, kafkaParams, topics)

// 处理 Kafka 数据
kafkaStream.map(record => (record.key, record.value))
  .mapPartitions(records => {
    records.map { case (key, value) =>
      // 处理逻辑
      parseJson(value)
    }
  })
  .print()

// 使用 Kafka 存储偏移量
kafkaStream.foreachRDD { rdd =>
  val offsetRanges = rdd.asInstanceOf[HasOffsetRanges].offsetRanges
  
  rdd.foreachPartition { iter =>
    // 处理消息
  }
  
  // 提交偏移量
  stream.asInstanceOf[CanCommitOffsets].commitAsync(offsetRanges)
}

// 结构化流方式（推荐）
import org.apache.spark.sql.functions._

val spark = SparkSession.builder().getOrCreate()

val df = spark.readStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "localhost:9092")
  .option("subscribe", "topic1")
  .load()

val query = df.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
  .writeStream
  .format("console")
  .start()

query.awaitTermination()
```

### 6.4 结构化流

```scala
import org.apache.spark.sql.functions._

val spark = SparkSession.builder()
  .appName("Structured Streaming Demo")
  .getOrCreate()

// 从 Kafka 读取
val kafkaDF = spark.readStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "localhost:9092")
  .option("subscribe", "events")
  .load()

// 处理数据
val processedDF = kafkaDF
  .selectExpr("CAST(value AS STRING)")
  .withColumn("timestamp", current_timestamp())
  .withColumn("event_type", split(col("value"), ",").getItem(0))
  .withColumn("data", split(col("value"), ",").getItem(1))

// 聚合查询
val windowedDF = processedDF
  .groupBy(
    window(col("timestamp"), "1 minute"),
    col("event_type")
  )
  .count()

// 输出到 Kafka
val query = windowedDF
  .selectExpr("CAST(window AS STRING)", "CAST(event_type AS STRING)", "CAST(count AS STRING)")
  .writeStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "localhost:9092")
  .option("topic", "output-topic")
  .option("checkpointLocation", "hdfs://path/to/checkpoint")
  .start()

// 输出到文件系统
val fileQuery = processedDF
  .writeStream
  .format("parquet")
  .option("path", "hdfs://path/to/output")
  .option("checkpointLocation", "hdfs://path/to/checkpoint")
  .partitionBy("event_type", "year")
  .start()

// 输出到内存
val memoryQuery = windowedDF
  .writeStream
  .format("memory")
  .queryName("events")
  .start()

// 查询内存表
spark.sql("SELECT * FROM events ORDER BY window DESC").show()

// 管理查询
query.stop()
spark.streams.active.foreach { query =>
  println(s"Query: ${query.name}, Status: ${query.status}")
}
```

---

## 第七章：Spark 集群部署

### 7.1 Standalone 模式

```bash
# 1. 下载 Spark
wget https://downloads.apache.org/spark/spark-3.5.0/spark-3.5.0-bin-hadoop3.tgz
tar -xzf spark-3.5.0-bin-hadoop3.tgz -C /usr/local/

# 2. 配置环境变量
export SPARK_HOME=/usr/local/spark-3.5.0
export PATH=$SPARK_HOME/bin:$PATH

# 3. 配置 workers
cp $SPARK_HOME/conf/workers.template $SPARK_HOME/conf/workers
# 编辑 workers 文件，添加 worker 节点
# worker1
# worker2
# worker3

# 4. 配置 spark-env.sh
cp $SPARK_HOME/conf/spark-env.sh.template $SPARK_HOME/conf/spark-env.sh
# 添加以下内容：
export SPARK_MASTER_HOST=master-node-ip
export SPARK_WORKER_MEMORY=4g
export SPARK_WORKER_CORES=2

# 5. 启动集群
$SPARK_HOME/sbin/start-all.sh

# 6. 访问 Web UI
# http://master-node:8080
```

### 7.2 YARN 模式

```bash
# YARN 模式配置
# 确保 Hadoop 集群已启动

# 提交 Spark 作业到 YARN
spark-submit \
  --class com.example.WordCount \
  --master yarn \
  --deploy-mode cluster \
  --num-executors 4 \
  --executor-memory 4g \
  --executor-cores 2 \
  --driver-memory 2g \
  --conf spark.yarn.archive=hdfs://path/to/spark-archive.jar \
  application.jar
```

### 7.3 Kubernetes 模式

```bash
# Kubernetes 模式
spark-submit \
  --class com.example.WordCount \
  --master k8s://https://kubernetes:6443 \
  --deploy-mode cluster \
  --conf spark.kubernetes.namespace=spark \
  --conf spark.kubernetes.container.image=spark:3.5.0 \
  --conf spark.executor.instances=4 \
  --conf spark.executor.memory=4g \
  --conf spark.executor.cores=2 \
  application.jar
```

### 7.4 Spark Submit 参数

```bash
# 常用提交参数
spark-submit \
  --class <main-class>              # 主类名
  --master <master-url>             # 集群地址
  --deploy-mode <deploy-mode>       # 部署模式 (cluster/client)
  --num-executors <num>             # Executor 数量
  --executor-memory <mem>           # Executor 内存
  --executor-cores <cores>          # Executor CPU 核数
  --driver-memory <mem>             # Driver 内存
  --driver-cores <cores>            # Driver CPU 核数
  --total-executor-cores <cores>   # 总 Executor 核数
  --conf <key>=<value>              # 配置项
  --packages <group:artifact:version> # 依赖包
  application.jar [args]             # 应用包和参数
```

---

## 第八章：Spark 性能优化

### 8.1 数据序列化

```scala
// Kyro 序列化（推荐）
val conf = new SparkConf()
  .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
  .set("spark.kryo.registrationRequired", "false")
  .registerKryoClasses(Array(classOf[MyClass1], classOf[MyClass2]))

// Java 序列化
val conf = new SparkConf()
  .set("spark.serializer", "org.apache.spark.serializer.JavaSerializer")
```

### 8.2 内存优化

```scala
// 内存管理配置
val conf = new SparkConf()
  // 堆内存配置
  .set("spark.memory.fraction", "0.6")          // 执行内存占比
  .set("spark.memory.storageFraction", "0.5")   // 存储内存占比
  
  // Executor 堆外内存
  .set("spark.memory.offHeap.enabled", "true")
  .set("spark.memory.offHeap.size", "2g")
  
  // RDD 缓存
  .set("spark.rdd.compress", "true")

// 合理使用缓存
val data = sc.textFile("hdfs://path/to/data")
val cachedData = data.cache()  // 懒加载

// 缓存级别
// MEMORY_ONLY: 只存内存
// MEMORY_AND_DISK: 内存不足存磁盘
// MEMORY_ONLY_SER: 序列化后存内存
// DISK_ONLY: 只存磁盘
val rdd1 = rdd.persist(StorageLevel.MEMORY_AND_DISK)
```

### 8.3 并行度优化

```scala
// 设置并行度
val rdd = sc.textFile("hdfs://path/to/file", 100)  // 100 个分区

// 调整 Shuffle 并行度
sparkConf
  .set("spark.sql.shuffle.partitions", "200")
  .set("spark.default.parallelism", "100")

// 重分区
val coalesced = rdd.coalesce(50)    // 减少分区
val repartitioned = rdd.repartition(100)  // 增加分区
```

### 8.4 数据倾斜优化

```scala
// 方案1：增加分区数
val skewedRDD = sc.textFile("hdfs://path/to/data", 1000)

// 方案2：广播小表
val smallTable = sc.broadcast(smallTableData)
val result = largeRDD.mapPartitions(iter => {
  val data = smallTable.value
  iter.map(item => (item, data.getOrElse(item, 0)))
})

// 方案3：加盐策略
val saltedRDD = largeRDD.map(item => {
  val salt = Random.nextInt(10)
  (s"${salt}_$item", item)
}).reduceByKey(...)

// 方案4：两阶段聚合
val firstAggregated = largeRDD
  .map(item => (extractKey(item), 1))
  .reduceByKey(_ + _)
  
val result = firstAggregated
  .map { case (key, count) => (removeSalt(key), count) }
  .reduceByKey(_ + _)
```

### 8.5 优化示例

```scala
// 完整优化配置
val conf = new SparkConf()
  .setAppName("Optimized App")
  
  // 序列化
  .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
  
  // 内存
  .set("spark.memory.fraction", "0.7")
  .set("spark.memory.storageFraction", "0.3")
  
  // 并行度
  .set("spark.default.parallelism", "200")
  .set("spark.sql.shuffle.partitions", "200")
  
  // Shuffle
  .set("spark.shuffle.compress", "true")
  .set("spark.shuffle.spill.compress", "true")
  
  // 网络
  .set("spark.network.timeout", "300s")
  .set("spark.executor.heartbeatInterval", "30s")
  
  // 文件压缩
  .set("spark.rdd.compress", "true")

// 使用广播变量
val lookupData = sc.broadcast(lookupMap)

// 使用累加器
val counter = sc.longAccumulator("error-counter")
rdd.foreach { item =>
  if (isInvalid(item)) counter.add(1)
}
```

---

## 第九章：Spark 高级特性

### 9.1 共享变量

```scala
// 广播变量
val broadcastVar = sc.broadcast(Array(1, 2, 3, 4, 5))

rdd.map { x =>
  broadcastVar.value.contains(x)  // 每个节点只传输一次
}

// 累加器
val accum = sc.longAccumulator("Word Count")
rdd.foreach { line =>
  accum.add(line.split(" ").length)
}
println(accum.value)

// 自定义累加器
class CustomAccumulator extends AccumulatorV2[String, Map[String, Int]] {
  private var result = Map[String, Int]()
  
  def reset(): Unit = result = Map()
  def add(v: String): Unit = result = result + (v -> (result.getOrElse(v, 0) + 1))
  def merge(other: AccumulatorV2[String, Map[String, Int]]): Unit = {
    result = result ++ other.value
  }
  def value: Map[String, Int] = result
}

val customAcc = new CustomAccumulator
sc.register(customAcc)
```

### 9.2 高级函数

```scala
// mapPartitionsWithIndex
val indexedRDD = rdd.mapPartitionsWithIndex { (index, iter) =>
  iter.map(item => (index, item))
}

// aggregateByKey
val aggregated = pairRDD.aggregateByKey(0)(
  (acc, value) => acc + value,
  (acc1, acc2) => acc1 + acc2
)

// combineByKey
val combined = pairRDD.combineByKey(
  createCombiner = (v: Int) => (v, 1),
  mergeValue = (c: (Int, Int), v: Int) => (c._1 + v, c._2 + 1),
  mergeCombiners = (c1: (Int, Int), c2: (Int, Int)) => (c1._1 + c2._1, c1._2 + c2._2)
)

// partitionBy
val partitioned = pairRDD.partitionBy(new HashPartitioner(100))

// checkpoint
sc.setCheckpointDir("hdfs://path/to/checkpoint")
val checkpointed = rdd.checkpoint()
```

### 9.3 自定义 RDD

```scala
import org.apache.spark.rdd.RDD
import org.apache.spark.{Partition, TaskContext}

class CustomRDD[T: ClassTag](
  sc: SparkContext,
  data: Seq[T]
) extends RDD[T](sc, Nil) {

  override def getPartitions: Array[Partition] = {
    data.indices.map(new TestPartition(_)).toArray
  }

  override def compute(split: Partition, context: TaskContext): Iterator[T] = {
    data.iterator
  }
}

class TestPartition(idx: Int) extends Partition {
  override def index: Int = idx
}

// 使用自定义 RDD
val customRDD = new CustomRDD(sc, (1 to 100).toList)
```

---

## 第十章：Spark 最佳实践

### 10.1 开发最佳实践

```scala
// 1. 避免重复创建 SparkContext
object SparkSessionSingleton {
  @transient private var instance: SparkSession = _
  
  def getInstance(): SparkSession = {
    if (instance == null) {
      instance = SparkSession.builder()
        .appName("App Name")
        .master("local[*]")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    }
    instance
  }
}

// 2. 关闭 SparkContext
val spark = SparkSessionSingleton.getInstance()
import spark.implicits._
val rdd = spark.sparkContext.parallelize(Seq(1, 2, 3))
// 使用完毕
// spark.stop()

// 3. 使用局部变量而非闭包
// 推荐
val broadcastVar = sc.broadcast(expensiveObject)
rdd.map(item => process(item, broadcastVar.value))

// 4. 避免 Shuffle
// 使用 map-side 聚合
rdd.reduceByKey(_ + _)  // 优于 rdd.groupByKey().mapValues(_.sum)

// 5. 过滤早期化
rdd.filter(condition).map(transform)  // 优于 rdd.map(transform).filter(condition)
```

### 10.2 数据倾斜解决方案

```scala
// 1. 调整并行度
val adjusted = rdd.repartition(1000)

// 2. 使用随机前缀
val withSalt = rdd.map(item => (s"${Random.nextInt(100)}_$item.key", item))
val preAggregated = withSalt.reduceByKey(...)
val result = preAggregated.map { case (key, value) => (key.split("_")(1), value) }

// 3. 广播小表
val smallData = collectSmallData()
val broadcast = sc.broadcast(smallData.toMap)
val joined = largeRDD.mapPartitions(iter => {
  val lookup = broadcast.value
  iter.map(item => (item, lookup.getOrElse(item, defaultValue)))
})

// 4. 双重聚合
val firstAgg = rdd
  .map(item => (hashKey(item), 1))
  .reduceByKey(_ + _)
val result = firstAgg
  .map { case (k, v) => (k.split("_")(1), v) }
  .reduceByKey(_ + _)
```

### 10.3 性能调优清单

```scala
// 配置检查清单
val recommendedConfigs = Map(
  // 序列化
  "spark.serializer" -> "org.apache.spark.serializer.KryoSerializer",
  
  // 内存
  "spark.memory.fraction" -> "0.6",
  "spark.memory.storageFraction" -> "0.5",
  
  // 并行度
  "spark.default.parallelism" -> "200",
  "spark.sql.shuffle.partitions" -> "200",
  
  // Shuffle
  "spark.shuffle.compress" -> "true",
  "spark.shuffle.service.enabled" -> "true",
  
  // 网络
  "spark.network.timeout" -> "120s",
  
  // 文件
  "spark.rdd.compress" -> "true",
  
  // GC
  "spark.executor.extraJavaOptions" -> "-XX:+UseG1GC"
)
```

### 10.4 Spark 学习路径

```
Spark 学习路径
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  初级 (1-2个月)                                              │
│  ├── Spark 基础概念与架构                                   │
│  ├── Spark 环境搭建                                         │
│  ├── RDD 编程基础                                           │
│  ├── 转换与行动操作                                         │
│  ├── 键值对操作                                             │
│  └── DataFrame 基础                                        │
│                                                             │
│  中级 (2-3个月)                                              │
│  ├── DataFrame 高级操作                                     │
│  ├── Spark SQL 查询                                        │
│  ├── Spark Streaming 入门                                  │
│  ├── Kafka 集成                                            │
│  ├── 性能优化基础                                           │
│  └── 集群部署                                               │
│                                                             │
│  高级 (3-6个月)                                              │
│  ├── 结构化流处理                                           │
│  ├── 机器学习 MLlib                                         │
│  ├── 高级性能优化                                           │
│  ├── 数据倾斜处理                                           │
│  └── 源码分析                                               │
│                                                             │
│  专家 (持续学习)                                             │
│  ├── Spark 内核源码                                        │
│  ├── Catalyst 优化器                                       │
│  ├── Tungsten 引擎                                         │
│  ├── 云原生 Spark                                          │
│  └── 大数据平台架构设计                                     │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
