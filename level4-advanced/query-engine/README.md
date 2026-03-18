# 大数据查询引擎 - 从零基础到专家

## 目录

- [第一章：查询引擎概述](#第一章查询引擎概述)
- [第二章：Presto/Trino](#第二章prestotrino)
- [第三章：Apache Drill](#第三章apache-drill)
- [第四章：Apache Impala](#第四章apache-impala)
- [第五章：Apache Kylin](#第五章apache-kylin)
- [第六章：ClickHouse](#第六章clickhouse)
- [第七章：Doris/StarRocks](#第七章dorisstarrocks)
- [第八章：查询引擎选型与对比](#第八章查询引擎选型与对比)
- [第九章：性能优化与最佳实践](#第九章性能优化与最佳实践)

---

## 第一章：查询引擎概述

### 1.1 什么是查询引擎

查询引擎（Query Engine）是大数据生态系统中用于执行数据查询和分析计算的组件。它负责解析SQL查询、生成执行计划、优化查询、并在分布式环境中执行计算任务。

### 1.2 查询引擎解决的问题

1. **数据孤岛问题**：统一查询不同数据源的数据
2. **查询性能问题**：提供亚秒级到秒级的查询响应
3. **SQL标准化**：用标准SQL查询各种数据存储
4. **即席查询**：支持灵活的交互式数据分析
5. **海量数据查询**：处理PB级数据的快速查询

### 1.3 查询引擎的分类

```
┌─────────────────────────────────────────────────────────────┐
│                      查询引擎分类                            │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐         │
│  │ MPP数据库   │  │ SQL on      │  │ OLAP引擎    │         │
│  │             │  │ Hadoop      │  │             │         │
│  ├─────────────┤  ├─────────────┤  ├─────────────┤         │
│  │ • Greenplum │  │ • Presto    │  │ • ClickHouse│         │
│  │ • Vertica   │  │ • Impala    │  │ • Druid     │         │
│  │ • Teradata  │  │ • Drill     │  │ • Pinot     │         │
│  └─────────────┘  └─────────────┘  └─────────────┘         │
│                                                             │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐         │
│  │ 预计算引擎  │  │ 云原生引擎  │  │ 联邦查询    │         │
│  ├─────────────┤  ├─────────────┤  ├─────────────┤         │
│  │ • Kylin     │  │ • Snowflake │  │ • Trino     │         │
│  │ • Doris     │  │ • BigQuery  │  │ • PrestoDB  │         │
│  │ • StarRocks │  │ • Redshift  │  │ • Dremio    │         │
│  └─────────────┘  └─────────────┘  └─────────────┘         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.4 查询引擎核心架构

```
┌─────────────────────────────────────────────────────────────┐
│                      查询引擎架构                            │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   SQL 接口层                         │   │
│  │         (JDBC/ODBC/REST API/CLI)                    │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   SQL 解析器                         │   │
│  │     (词法分析 → 语法分析 → 抽象语法树AST)            │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   查询优化器                         │   │
│  │  (逻辑优化 → 物理优化 → 代价模型 → 执行计划)         │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   执行引擎                           │   │
│  │     (分布式执行 → 并行计算 → 结果聚合)               │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   存储层                             │   │
│  │    (HDFS/S3/本地存储/列式存储/索引)                  │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第二章：Presto/Trino

### 2.1 Presto/Trino 概述

Presto是由Facebook开源的分布式SQL查询引擎，专为高性能、低延迟的交互式查询设计。2018年Presto分裂为PrestoDB（Facebook维护）和Trino（社区维护，原名PrestoSQL）。

**核心特点：**
- 内存计算，低延迟查询
- 联邦查询：跨多个数据源统一查询
- 标准ANSI SQL支持
- 可插拔架构，支持多种连接器

### 2.2 核心概念

```
┌─────────────────────────────────────────────────────────────┐
│                   Presto/Trino 架构                          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                  Coordinator                        │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│  │  │ 查询解析器   │  │ 查询优化器   │  │ 调度器      │ │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘ │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   Discovery Service                  │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐         │
│  │   Worker    │  │   Worker    │  │   Worker    │         │
│  │  ┌───────┐  │  │  ┌───────┐  │  │  ┌───────┐  │         │
│  │  │Task 1 │  │  │  │Task 2 │  │  │  │Task 3 │  │         │
│  │  └───────┘  │  │  └───────┘  │  │  └───────┘  │         │
│  │  ┌───────┐  │  │  ┌───────┐  │  │  ┌───────┐  │         │
│  │  │Task 4 │  │  │  │Task 5 │  │  │  │Task 6 │  │         │
│  │  └───────┘  │  │  └───────┘  │  │  └───────┘  │         │
│  └─────────────┘  └─────────────┘  └─────────────┘         │
│                                                             │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐         │
│  │  Hive Metastore │  │   MySQL     │  │   Kafka     │         │
│  │  Connector  │  │  Connector  │  │  Connector  │         │
│  └─────────────┘  └─────────────┘  └─────────────┘         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

**核心组件：**
- **Coordinator**：接收查询、解析SQL、生成执行计划、调度任务
- **Worker**：执行实际的数据处理任务
- **Discovery Service**：服务发现和节点管理
- **Connector**：连接各种数据源的插件

### 2.3 安装与配置

```bash
# 下载 Trino
wget https://repo1.maven.org/maven2/io/trino/trino-server/426/trino-server-426.tar.gz
tar -xzf trino-server-426.tar.gz
cd trino-server-426

# 创建配置目录
mkdir -p etc/catalog

# coordinator 配置 etc/config.properties
cat > etc/config.properties << 'EOF'
coordinator=true
node-scheduler.include-coordinator=false
http-server.http.port=8080
query.max-memory=50GB
query.max-memory-per-node=1GB
query.max-total-memory-per-node=2GB
discovery.uri=http://localhost:8080
EOF

# worker 配置 etc/config.properties
cat > etc/config.properties << 'EOF'
coordinator=false
http-server.http.port=8080
query.max-memory=50GB
query.max-memory-per-node=1GB
query.max-total-memory-per-node=2GB
discovery.uri=http://coordinator:8080
EOF

# JVM 配置 etc/jvm.config
cat > etc/jvm.config << 'EOF'
-server
-Xmx16G
-XX:+UseG1GC
-XX:G1HeapRegionSize=32M
-XX:+UseGCOverheadLimit
-XX:+ExplicitGCInvokesConcurrent
-XX:+HeapDumpOnOutOfMemoryError
-XX:+ExitOnOutOfMemoryError
EOF

# 节点配置 etc/node.properties
cat > etc/node.properties << 'EOF'
node.environment=production
node.id=ffffffff-ffff-ffff-ffff-ffffffffffff
node.data-dir=/var/trino/data
EOF

# Hive 连接器配置 etc/catalog/hive.properties
cat > etc/catalog/hive.properties << 'EOF'
connector.name=hive
hive.metastore.uri=thrift://localhost:9083
hive.s3.aws-access-key=access_key
hive.s3.aws-secret-key=secret_key
EOF
```

### 2.4 基本使用

```sql
-- 查看所有 catalog
SHOW CATALOGS;

-- 查看 hive catalog 下的 schema
SHOW SCHEMAS FROM hive;

-- 查看表
SHOW TABLES FROM hive.default;

-- 跨数据源联邦查询
SELECT 
    h.user_id,
    h.order_amount,
    m.user_name,
    m.email
FROM hive.default.orders h
JOIN mysql.users.users m ON h.user_id = m.id
WHERE h.order_date >= DATE '2024-01-01';

-- 查询 Kafka 数据
SELECT 
    _message,
    _partition,
    _offset,
    CAST(JSON_EXTRACT_SCALAR(_message, '$.user_id') AS BIGINT) as user_id,
    JSON_EXTRACT_SCALAR(_message, '$.event_type') as event_type
FROM kafka.default.events
WHERE _partition = 0;
```

### 2.5 高级特性

```sql
-- 窗口函数
SELECT 
    user_id,
    order_date,
    amount,
    SUM(amount) OVER (PARTITION BY user_id ORDER BY order_date) as running_total,
    RANK() OVER (PARTITION BY user_id ORDER BY amount DESC) as rank,
    LAG(amount, 1) OVER (PARTITION BY user_id ORDER BY order_date) as prev_amount
FROM orders;

-- 数组和 Map 操作
SELECT 
    user_id,
    interests,
    CARDINALITY(interests) as interest_count,
    interests[1] as first_interest,
    TRANSFORM(interests, x -> UPPER(x)) as upper_interests
FROM users;

-- Lambda 表达式
SELECT 
    order_id,
    items,
    FILTER(items, x -> x.price > 100) as expensive_items,
    REDUCE(items, 0, (s, x) -> s + x.price, s -> s) as total_price
FROM orders;

-- 动态 SQL
PREPARE my_query FROM '
    SELECT * FROM orders 
    WHERE order_date BETWEEN ? AND ?
';
EXECUTE my_query USING DATE '2024-01-01', DATE '2024-12-31';
DEALLOCATE PREPARE my_query;
```

---

## 第三章：Apache Drill

### 3.1 Drill 概述

Apache Drill 是一个开源的、低延迟的SQL查询引擎，用于大规模数据集。它支持对半结构化数据（JSON、Parquet、CSV等）进行自描述查询，无需预定义schema。

**核心特点：**
- Schema-free SQL 查询
- 支持嵌套数据查询
- 直接查询文件系统（无需Hive Metastore）
- 支持多种数据源

### 3.2 核心概念

```
┌─────────────────────────────────────────────────────────────┐
│                    Apache Drill 架构                         │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                  Drillbit (节点)                     │   │
│  │  ┌─────────────────────────────────────────────┐   │   │
│  │  │              SQL Parser                     │   │   │
│  │  │         (Calcite-based)                     │   │   │
│  │  └─────────────────────────────────────────────┘   │   │
│  │                      │                              │   │
│  │                      ▼                              │   │
│  │  ┌─────────────────────────────────────────────┐   │   │
│  │  │           Logical Plan                      │   │   │
│  │  │         (优化器 - Optimizer)                 │   │   │
│  │  └─────────────────────────────────────────────┘   │   │
│  │                      │                              │   │
│  │                      ▼                              │   │
│  │  ┌─────────────────────────────────────────────┐   │   │
│  │  │           Physical Plan                     │   │   │
│  │  │      (分布式执行计划)                        │   │   │
│  │  └─────────────────────────────────────────────┘   │   │
│  │                      │                              │   │
│  │                      ▼                              │   │
│  │  ┌─────────────────────────────────────────────┐   │   │
│  │  │           Execution Engine                  │   │   │
│  │  │      (Scan → Filter → Aggregate → Join)     │   │   │
│  │  └─────────────────────────────────────────────┘   │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐         │
│  │    HDFS     │  │    S3       │  │  Local FS   │         │
│  │  (Parquet)  │  │   (JSON)    │  │   (CSV)     │         │
│  └─────────────┘  └─────────────┘  └─────────────┘         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 3.3 安装与配置

```bash
# 下载 Drill
wget https://dlcdn.apache.org/drill/1.21.1/apache-drill-1.21.1.tar.gz
tar -xzf apache-drill-1.21.1.tar.gz
cd apache-drill-1.21.1

# 启动 Drill 单节点模式
bin/drill-embedded

# 或者启动分布式模式
bin/drillbit.sh start

# 配置存储插件 conf/drill-override.conf
cat > conf/drill-override.conf << 'EOF'
drill.exec: {
  cluster-id: "drillbits1",
  zk.connect: "localhost:2181"
}
EOF
```

### 3.4 基本使用

```sql
-- 查看可用存储插件
SHOW DATABASES;

-- 查询本地文件系统
SELECT * FROM dfs.`/data/users.json` LIMIT 10;

-- 查询 HDFS 上的 Parquet 文件
SELECT 
    user_id,
    name,
    address.city,
    address.zip
FROM dfs.hdfs.`/data/users.parquet`
WHERE address.state = 'CA';

-- 查询嵌套 JSON 数据
SELECT 
    id,
    name,
    t.type,
    t.number
FROM (
    SELECT 
        id,
        name,
        FLATTEN(phoneNumbers) as t
    FROM dfs.`/data/contacts.json`
) sub
WHERE t.type = 'home';

-- 直接查询 S3 数据
SELECT 
    COUNT(*) as total_records,
    AVG(amount) as avg_amount
FROM s3.root.`bucket-name/data/*.parquet`
WHERE year = 2024;
```

### 3.5 高级查询

```sql
-- 复杂嵌套数据查询
SELECT 
    order_id,
    customer.name,
    customer.email,
    SUM(item.price * item.quantity) as total_amount
FROM (
    SELECT 
        order_id,
        customer,
        FLATTEN(items) as item
    FROM dfs.`/data/orders.json`
) sub
GROUP BY order_id, customer.name, customer.email;

-- 动态 schema 发现
SELECT 
    DISTINCT t.key as field_name,
    TYPEOF(t.value) as field_type
FROM (
    SELECT FLATTEN(KVGEN(t)) as t
    FROM dfs.`/data/dynamic.json` t
) sub;

-- 使用 CTAS 创建 Parquet 表
CREATE TABLE dfs.tmp.`/output/aggregated_orders` AS
SELECT 
    DATE_TRUNC('month', order_date) as month,
    region,
    COUNT(*) as order_count,
    SUM(amount) as total_amount
FROM dfs.`/data/orders`
GROUP BY DATE_TRUNC('month', order_date), region;
```

---

## 第四章：Apache Impala

### 4.1 Impala 概述

Apache Impala 是Cloudera开发的MPP（大规模并行处理）SQL查询引擎，专为Hadoop生态系统设计，提供对HDFS和HBase数据的低延迟、高并发的SQL查询。

**核心特点：**
- 与Hive Metastore集成，共享元数据
- C++实现，避免MapReduce开销
- 支持HDFS、HBase、Amazon S3
- 与Apache Kudu深度集成

### 4.2 核心架构

```
┌─────────────────────────────────────────────────────────────┐
│                   Apache Impala 架构                         │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              Impala Daemon (impalad)                │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│  │  │ Query Planner│  │ Query Coordinator│ │ Query Executor │ │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘ │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              Impala Statestore (statestored)        │   │
│  │         (集群状态管理和元数据广播)                    │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              Impala Catalog Service (catalogd)      │   │
│  │         (元数据管理和DDL操作)                        │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐         │
│  │    HDFS     │  │    HBase    │  │    Kudu     │         │
│  └─────────────┘  └─────────────┘  └─────────────┘         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 4.3 安装与配置

```bash
# 使用 Cloudera Manager 安装 Impala
# 或者手动安装

# 安装 Impala 服务
sudo yum install impala impala-server impala-state-store impala-catalog

# 配置 impalad
cat > /etc/impala/conf/impalad.env << 'EOF'
IMPALA_SERVER_ARGS="
    -log_dir=/var/log/impala
    -catalog_service_host=master-node
    -state_store_host=master-node
    -be_port=22000
    -fe_port=21000
    -state_store_port=24000
"
EOF

# 启动服务
sudo service impala-state-store start
sudo service impala-catalog start
sudo service impala-server start

# 验证安装
impala-shell -i impala-server-host
```

### 4.4 基本使用

```sql
-- 连接 Impala
impala-shell -i localhost

-- 查看数据库
SHOW DATABASES;

-- 使用数据库
USE default;

-- 查看表
SHOW TABLES;

-- 描述表结构
DESCRIBE users;
DESCRIBE FORMATTED users;

-- 基本查询
SELECT 
    user_id,
    name,
    age,
    city
FROM users
WHERE age > 25
ORDER BY age DESC
LIMIT 100;

-- 聚合查询
SELECT 
    city,
    COUNT(*) as user_count,
    AVG(age) as avg_age,
    MAX(age) as max_age
FROM users
GROUP BY city
HAVING COUNT(*) > 100;

-- 与 Hive 表集成（自动识别）
SELECT * FROM hive_database.hive_table LIMIT 10;

-- 查询 Kudu 表
SELECT 
    user_id,
    last_login_time,
    login_count
FROM kudu_users
WHERE last_login_time > '2024-01-01';
```

### 4.5 性能优化

```sql
-- 计算统计信息
COMPUTE STATS users;
COMPUTE INCREMENTAL STATS users PARTITION (year=2024, month=1);

-- 查看查询计划
EXPLAIN SELECT * FROM users WHERE user_id = 12345;

-- 查看详细执行计划
EXPLAIN LEVEL=VERBOSE SELECT * FROM users WHERE user_id = 12345;

-- 创建 Parquet 格式表（推荐）
CREATE TABLE users_parquet (
    user_id BIGINT,
    name STRING,
    age INT,
    city STRING
)
STORED AS PARQUET
LOCATION '/data/users_parquet';

-- 插入数据
INSERT OVERWRITE users_parquet
SELECT * FROM users;

-- 分区表
CREATE TABLE events (
    event_id STRING,
    user_id BIGINT,
    event_type STRING,
    event_time TIMESTAMP
)
PARTITIONED BY (year INT, month INT, day INT)
STORED AS PARQUET;

-- 插入分区数据
INSERT INTO events PARTITION (year=2024, month=1, day=15)
SELECT event_id, user_id, event_type, event_time
FROM raw_events
WHERE YEAR(event_time) = 2024 AND MONTH(event_time) = 1 AND DAY(event_time) = 15;
```

---

## 第五章：Apache Kylin

### 5.1 Kylin 概述

Apache Kylin 是一个开源的分布式分析引擎，提供Hadoop/Spark之上的SQL接口及多维分析（OLAP）能力，支持超大规模数据集（TB到PB级）的亚秒级查询。

**核心特点：**
- 预计算Cube，实现亚秒级查询
- 标准SQL接口
- 与BI工具集成（Tableau、PowerBI等）
- 支持超大规模数据集

### 5.2 核心概念

```
┌─────────────────────────────────────────────────────────────┐
│                    Apache Kylin 架构                         │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   Kylin Server                       │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│  │  │   REST API  │  │   Query Engine│ │ Job Engine  │ │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘ │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   Metadata Store                     │   │
│  │              (HBase/MySQL/PostgreSQL)                │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│           ┌───────────────┼───────────────┐                 │
│           ▼               ▼               ▼                 │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐         │
│  │   Source    │  │   Build     │  │   Storage   │         │
│  │  (Hive/Kafka)│  │ (MapReduce/Spark/Flink)│  │  (HBase)    │         │
│  └─────────────┘  └─────────────┘  └─────────────┘         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

**核心概念：**
- **Cube（立方体）**：多维数据模型，预计算的聚合数据
- **Model（模型）**：定义事实表和维度表的关系
- **Dimension（维度）**：分析的视角（时间、地区、产品等）
- **Measure（度量）**：聚合指标（销售额、数量等）

### 5.3 安装与配置

```bash
# 下载 Kylin
wget https://dlcdn.apache.org/kylin/apache-kylin-4.0.3/apache-kylin-4.0.3-bin-hadoop3.tar.gz
tar -xzf apache-kylin-4.0.3-bin-hadoop3.tar.gz
cd apache-kylin-4.0.3-bin-hadoop3

# 配置环境变量
export KYLIN_HOME=/path/to/apache-kylin-4.0.3-bin-hadoop3
export PATH=$PATH:$KYLIN_HOME/bin

# 检查环境
$KYLIN_HOME/bin/check-env.sh

# 启动 Kylin
$KYLIN_HOME/bin/kylin.sh start

# 停止 Kylin
$KYLIN_HOME/bin/kylin.sh stop

# 访问 Web UI
http://localhost:7070/kylin
# 默认用户名: ADMIN 密码: KYLIN
```

### 5.4 创建 Cube

```bash
# 1. 创建项目（通过Web UI或API）
# 2. 加载数据源
# 3. 创建数据模型
# 4. 创建 Cube
```

```sql
-- Kylin SQL 查询示例
-- 查询Cube数据
SELECT 
    year,
    quarter,
    region,
    product_category,
    SUM(sales_amount) as total_sales,
    COUNT(DISTINCT customer_id) as unique_customers
FROM sales_cube
WHERE year = 2024
GROUP BY year, quarter, region, product_category;

-- 时间维度查询
SELECT 
    year,
    month,
    SUM(order_amount) as total_amount,
    AVG(order_amount) as avg_amount
FROM orders_cube
WHERE year BETWEEN 2023 AND 2024
GROUP BY year, month
ORDER BY year, month;

-- Top N 查询
SELECT 
    product_name,
    SUM(quantity) as total_quantity
FROM sales_cube
WHERE year = 2024
GROUP BY product_name
ORDER BY total_quantity DESC
LIMIT 10;
```

### 5.5 Cube 优化

```
┌─────────────────────────────────────────────────────────────┐
│                    Cube 优化策略                             │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  1. 维度优化                                                │
│     • 减少高基数维度                                        │
│     • 使用衍生维度（Derived Dimensions）                    │
│     • 维度分组（Dimension Grouping）                        │
│                                                             │
│  2. 度量优化                                                │
│     • 选择合适的聚合函数                                    │
│     • 使用近似算法（HyperLogLog、Bitmap）                   │
│                                                             │
│  3. 聚合组（Aggregation Group）                             │
│     • 将维度分组，减少Cube组合                              │
│     • 设置强制维度（Mandatory Dimensions）                  │
│     • 设置层级维度（Hierarchy Dimensions）                  │
│                                                             │
│  4. 存储优化                                                │
│     • 使用字典编码（Dictionary Encoding）                   │
│     • 设置合适的Rowkey顺序                                  │
│     • 使用Shard by Column                                   │
│                                                             │
│  5. 构建优化                                                │
│     • 增量构建                                              │
│     • 分区构建                                              │
│     • 使用Spark引擎加速                                     │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第六章：ClickHouse

### 6.1 ClickHouse 概述

ClickHouse 是Yandex开发的开源列式数据库管理系统（DBMS），专为在线分析处理（OLAP）场景设计，具有极高的查询性能。

**核心特点：**
- 列式存储，高效压缩
- 向量化查询执行
- 实时数据插入
- 支持SQL，丰富的数据类型和函数

### 6.2 核心架构

```
┌─────────────────────────────────────────────────────────────┐
│                    ClickHouse 架构                           │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   Client Layer                       │   │
│  │  (HTTP Interface / Native TCP / JDBC / ODBC)        │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   Server Layer                       │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│  │  │   Parser    │  │   Optimizer │  │  Executor   │ │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘ │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   Storage Layer                      │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│  │  │ MergeTree   │  │  Log Engine │  │  Special    │ │   │
│  │  │ Family      │  │  Family     │  │  Engines    │ │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘ │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   Data Layer                         │   │
│  │  (Compressed Column Files / Parts / Replicas)       │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 6.3 安装与配置

```bash
# 安装 ClickHouse
sudo apt-get install -y apt-transport-https ca-certificates dirmngr
sudo apt-key adv --keyserver hkp://keyserver.ubuntu.com:80 --recv 8919F6BD2B48D754

echo "deb https://packages.clickhouse.com/deb stable main" | sudo tee \
    /etc/apt/sources.list.d/clickhouse.list
sudo apt-get update

sudo apt-get install -y clickhouse-server clickhouse-client

# 启动服务
sudo service clickhouse-server start

# 连接客户端
clickhouse-client

# 配置文件 /etc/clickhouse-server/config.xml
cat > /etc/clickhouse-server/config.d/custom.xml << 'EOF'
<yandex>
    <listen_host>0.0.0.0</listen_host>
    <max_connections>4096</max_connections>
    <max_concurrent_queries>100</max_concurrent_queries>
    <max_server_memory_usage>0</max_server_memory_usage>
    <max_thread_pool_size>10000</max_thread_pool_size>
    <max_server_memory_usage_to_ram_ratio>0.9</max_server_memory_usage_to_ram_ratio>
</yandex>
EOF
```

### 6.4 表引擎详解

```sql
-- MergeTree 引擎（最常用）
CREATE TABLE events (
    event_id UUID,
    user_id UInt64,
    event_type String,
    event_time DateTime,
    properties String
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (user_id, event_time)
TTL event_time + INTERVAL 3 MONTH;

-- ReplacingMergeTree（去重）
CREATE TABLE user_state (
    user_id UInt64,
    status String,
    updated_at DateTime
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY user_id;

-- SummingMergeTree（聚合）
CREATE TABLE daily_stats (
    date Date,
    user_id UInt64,
    page_views UInt64,
    clicks UInt64
)
ENGINE = SummingMergeTree()
ORDER BY (date, user_id);

-- AggregatingMergeTree（预聚合）
CREATE TABLE metrics_aggregated (
    metric_date Date,
    metric_name String,
    value AggregateFunction(avg, Float64)
)
ENGINE = AggregatingMergeTree()
ORDER BY (metric_date, metric_name);

-- 分布式表
CREATE TABLE events_local ON CLUSTER 'cluster_name' (
    event_id UUID,
    user_id UInt64,
    event_type String,
    event_time DateTime
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY user_id;

CREATE TABLE events_distributed ON CLUSTER 'cluster_name' AS events_local
ENGINE = Distributed('cluster_name', 'default', 'events_local', user_id);
```

### 6.5 高级查询

```sql
-- 数组操作
SELECT 
    user_id,
    groupArray(event_type) as events,
    arrayDistinct(events) as unique_events,
    arrayJoin(events) as event
FROM events
GROUP BY user_id;

-- 嵌套数据结构
CREATE TABLE user_actions (
    user_id UInt64,
    actions Nested (
        action_type String,
        action_time DateTime,
        action_value Float64
    )
)
ENGINE = MergeTree()
ORDER BY user_id;

-- 物化视图
CREATE MATERIALIZED VIEW events_hourly
ENGINE = SummingMergeTree()
ORDER BY (hour, event_type)
AS SELECT
    toStartOfHour(event_time) as hour,
    event_type,
    count() as event_count,
    uniqExact(user_id) as unique_users
FROM events
GROUP BY hour, event_type;

-- 窗口函数
SELECT 
    user_id,
    event_time,
    event_type,
    lagInFrame(event_type) OVER (
        PARTITION BY user_id 
        ORDER BY event_time 
        ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING
    ) as prev_event,
    neighbor(event_type, 1) as next_event
FROM events;

-- 近似计算
SELECT 
    uniqCombined(user_id) as approx_unique_users,
    quantiles(0.5, 0.9, 0.99)(response_time) as response_time_percentiles
FROM events;
```

---

## 第七章：Doris/StarRocks

### 7.1 Doris/StarRocks 概述

Apache Doris（原百度Palo）和StarRocks（Doris分支）是高性能的MPP分析型数据库，专为实时数据分析设计。

**核心特点：**
- 亚秒级查询响应
- 实时数据导入
- 支持高并发查询
- 统一批处理和流处理

### 7.2 核心架构

```
┌─────────────────────────────────────────────────────────────┐
│                 Doris/StarRocks 架构                         │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   FE (Frontend)                      │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│  │  │   Leader    │  │   Follower  │  │   Observer  │ │   │
│  │  │ (Master)    │  │ (元数据同步) │  │ (只读扩展)  │ │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘ │   │
│  │         │                                              │   │
│  │         ▼                                              │   │
│  │  ┌─────────────────────────────────────────────┐      │   │
│  │  │         Metadata (BDB JE)                   │      │   │
│  │  │  (Database/Table/Partition/Tablet 元数据)    │      │   │
│  │  └─────────────────────────────────────────────┘      │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   BE (Backend)                       │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│  │  │   Storage   │  │   Query     │  │   Compaction│ │   │
│  │  │   Engine    │  │   Engine    │  │   Engine    │ │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘ │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 7.3 安装与配置

```bash
# 下载 StarRocks
wget https://releases.starrocks.io/starrocks/StarRocks-3.1.0.tar.gz
tar -xzf StarRocks-3.1.0.tar.gz
cd StarRocks-3.1.0

# 配置 FE
mkdir -p fe/meta
cat > fe/conf/fe.conf << 'EOF'
LOG_DIR = ${STARROCKS_HOME}/log
JAVA_OPTS="-Xmx8192m -XX:+UseMembar -XX:SurvivorRatio=8"
http_port = 8030
rpc_port = 9020
query_port = 9030
edit_log_port = 9010
EOF

# 启动 FE
fe/bin/start_fe.sh --daemon

# 配置 BE
cat > be/conf/be.conf << 'EOF'
LOG_DIR = ${STARROCKS_HOME}/log
storage_root_path = ${STARROCKS_HOME}/storage
be_port = 9060
webserver_port = 8040
heartbeat_service_port = 9050
brpc_port = 8060
EOF

# 启动 BE
be/bin/start_be.sh --daemon

# 添加 BE 节点
mysql -P 9030 -h 127.0.0.1 -u root
ALTER SYSTEM ADD BACKEND "be_host:9050";
```

### 7.4 数据建模

```sql
-- 明细模型（Duplicate Key）
CREATE TABLE user_events (
    event_time DATETIME,
    user_id BIGINT,
    event_type VARCHAR(50),
    properties JSON
)
DUPLICATE KEY(event_time, user_id)
DISTRIBUTED BY HASH(user_id) BUCKETS 10
PROPERTIES ("replication_num" = "3");

-- 聚合模型（Aggregate Key）
CREATE TABLE sales_summary (
    sale_date DATE,
    region VARCHAR(50),
    product_id BIGINT,
    total_amount SUM(DECIMAL(18,2)),
    order_count SUM(INT),
    unique_users BITMAP_UNION(BITMAP)
)
AGGREGATE KEY(sale_date, region, product_id)
DISTRIBUTED BY HASH(product_id) BUCKETS 10
PROPERTIES ("replication_num" = "3");

-- 更新模型（Unique Key）
CREATE TABLE user_profile (
    user_id BIGINT,
    user_name VARCHAR(100),
    email VARCHAR(100),
    last_login DATETIME,
    status TINYINT
)
UNIQUE KEY(user_id)
DISTRIBUTED BY HASH(user_id) BUCKETS 10
PROPERTIES ("replication_num" = "3");

-- 主键模型（Primary Key）
CREATE TABLE orders (
    order_id BIGINT,
    order_date DATE,
    customer_id BIGINT,
    amount DECIMAL(18,2),
    status VARCHAR(20)
)
PRIMARY KEY(order_id)
DISTRIBUTED BY HASH(order_id) BUCKETS 10
PROPERTIES ("replication_num" = "3");
```

### 7.5 数据导入

```sql
-- Stream Load（实时导入）
curl --location-trusted -u root:password \
    -H "column_separator:," \
    -H "columns: id, name, age" \
    -T data.csv \
    http://fe_host:8030/api/db_name/table_name/_stream_load

-- Broker Load（批量导入）
LOAD LABEL db_name.label_name (
    DATA INFILE("hdfs://hdfs_host:9000/path/to/data/*")
    INTO TABLE target_table
    FORMAT AS "parquet"
    (k1, k2, k3)
)
WITH BROKER "hdfs_broker" (
    "dfs.nameservices" = "my_ha",
    "dfs.ha.namenodes.my_ha" = "nn1,nn2"
)
PROPERTIES (
    "timeout" = "3600",
    "max_filter_ratio" = "0.1"
);

-- Routine Load（Kafka 实时导入）
CREATE ROUTINE LOAD db_name.job_name ON table_name
COLUMNS TERMINATED BY ',',
COLUMNS(k1, k2, k3, v1, v2)
PROPERTIES (
    "desired_concurrent_number" = "3",
    "max_batch_interval" = "20",
    "max_batch_rows" = "300000"
)
FROM KAFKA (
    "kafka_broker_list" = "kafka1:9092,kafka2:9092",
    "kafka_topic" = "topic_name",
    "kafka_partitions" = "0,1,2,3",
    "kafka_offsets" = "OFFSET_BEGINNING"
);
```

---

## 第八章：查询引擎选型与对比

### 8.1 功能对比

| 特性 | Presto/Trino | Impala | Drill | Kylin | ClickHouse | Doris/StarRocks |
|------|-------------|--------|-------|-------|-----------|-----------------|
| **查询延迟** | 秒级 | 亚秒级-秒级 | 秒级 | 亚秒级 | 毫秒级-亚秒级 | 毫秒级-亚秒级 |
| **数据规模** | PB级 | PB级 | PB级 | PB级 | PB级 | PB级 |
| **联邦查询** | ✅ 优秀 | ⚠️ 有限 | ✅ 优秀 | ❌ 不支持 | ⚠️ 有限 | ⚠️ 有限 |
| **实时数据** | ✅ 支持 | ✅ 支持 | ✅ 支持 | ⚠️ 需构建 | ✅ 优秀 | ✅ 优秀 |
| **预计算** | ❌ 不支持 | ❌ 不支持 | ❌ 不支持 | ✅ 核心 | ⚠️ 物化视图 | ⚠️ 物化视图 |
| **标准SQL** | ✅ ANSI SQL | ✅ HiveQL | ✅ ANSI SQL | ✅ ANSI SQL | ⚠️ 扩展SQL | ✅ MySQL协议 |
| **JOIN性能** | 一般 | 良好 | 一般 | 优秀 | 良好 | 优秀 |
| **高并发** | 良好 | 良好 | 一般 | 优秀 | 优秀 | 优秀 |

### 8.2 适用场景

```
┌─────────────────────────────────────────────────────────────┐
│                    查询引擎选型指南                          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  场景1：联邦查询 + 数据探索                                  │
│  ├─ 推荐：Presto/Trino, Drill                              │
│  └─ 原因：跨数据源统一查询，Schema-on-read                  │
│                                                             │
│  场景2：Hadoop生态 + 即席查询                                │
│  ├─ 推荐：Impala, Presto                                   │
│  └─ 原因：与Hive集成，低延迟SQL查询                         │
│                                                             │
│  场景3：固定报表 + 亚秒级响应                                │
│  ├─ 推荐：Kylin, Doris/StarRocks                           │
│  └─ 原因：预计算Cube，高并发支持                            │
│                                                             │
│  场景4：实时分析 + 高吞吐写入                                │
│  ├─ 推荐：ClickHouse, Doris/StarRocks                      │
│  └─ 原因：列式存储，向量化执行，实时导入                    │
│                                                             │
│  场景5：日志分析 + 时序数据                                  │
│  ├─ 推荐：ClickHouse, Druid                                │
│  └─ 原因：高效压缩，时间序列优化                            │
│                                                             │
│  场景6：BI工具集成 + 标准SQL                                 │
│  ├─ 推荐：Presto, Impala, Doris/StarRocks                  │
│  └─ 原因：JDBC/ODBC支持，标准SQL方言                        │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第九章：性能优化与最佳实践

### 9.1 通用优化原则

```
┌─────────────────────────────────────────────────────────────┐
│                    查询性能优化原则                          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  1. 数据存储优化                                            │
│     • 使用列式存储格式（Parquet, ORC）                      │
│     • 合理的数据分区策略                                    │
│     • 适当的文件大小（避免小文件问题）                      │
│     • 数据压缩（Snappy, Zstd, LZ4）                         │
│                                                             │
│  2. 查询优化                                                │
│     • 只查询需要的列（避免 SELECT *）                       │
│     • 使用分区裁剪（Partition Pruning）                     │
│     • 谓词下推（Predicate Pushdown）                        │
│     • 合理的JOIN顺序和类型                                  │
│                                                             │
│  3. 统计信息与索引                                          │
│     • 收集表统计信息                                        │
│     • 使用适当的索引（如Min/Max索引）                       │
│     • Bloom Filter索引                                      │
│                                                             │
│  4. 资源管理                                                │
│     • 内存配置优化                                          │
│     • 并发控制                                              │
│     • 查询超时设置                                          │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 9.2 查询优化示例

```sql
-- ❌ 低效查询：全表扫描
SELECT * FROM large_table WHERE YEAR(event_time) = 2024;

-- ✅ 高效查询：分区裁剪
SELECT * FROM large_table 
WHERE event_time >= '2024-01-01' AND event_time < '2025-01-01';

-- ❌ 低效查询：大表JOIN大表
SELECT * FROM huge_table_a a
JOIN huge_table_b b ON a.id = b.id;

-- ✅ 高效查询：先过滤再JOIN
SELECT * FROM (
    SELECT * FROM huge_table_a WHERE date = '2024-01-01'
) a
JOIN (
    SELECT * FROM huge_table_b WHERE date = '2024-01-01'
) b ON a.id = b.id;

-- ❌ 低效查询：使用OR条件
SELECT * FROM table WHERE col1 = 'A' OR col2 = 'B';

-- ✅ 高效查询：使用UNION ALL
SELECT * FROM table WHERE col1 = 'A'
UNION ALL
SELECT * FROM table WHERE col2 = 'B';
```

### 9.3 学习路径

```
┌─────────────────────────────────────────────────────────────┐
│                    查询引擎学习路径                          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  初级                                                        │
│  ├── SQL基础（SELECT, JOIN, GROUP BY, 窗口函数）            │
│  ├── 理解查询引擎基本概念                                    │
│  └── 掌握至少一种查询引擎的安装和使用                        │
│                                                             │
│  中级                                                        │
│  ├── 深入理解查询执行计划                                    │
│  ├── 掌握查询优化技巧                                        │
│  ├── 理解不同存储格式的特点                                  │
│  └── 能够进行简单的性能调优                                  │
│                                                             │
│  高级                                                        │
│  ├── 深入理解查询优化器原理                                  │
│  ├── 掌握分布式执行原理                                      │
│  ├── 能够设计合理的表结构                                    │
│  └── 掌握多种查询引擎的选型                                  │
│                                                             │
│  专家                                                        │
│  ├── 查询引擎源码分析                                        │
│  ├── 自定义连接器/插件开发                                   │
│  ├── 大规模集群架构设计                                      │
│  └── 复杂场景的性能优化                                      │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
