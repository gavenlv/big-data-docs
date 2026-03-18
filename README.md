# Big Data Learning Path - 从入门到专家

大数据技术学习路线图，涵盖理论基础、实操演练和最佳实践。

---

## 目录

- [学习路线概览](#学习路线概览)
- [Level 1: 入门阶段](#level-1-入门阶段)
- [Level 2: 进阶阶段](#level-2-进阶阶段)
- [Level 3: 中级阶段](#level-3-中级阶段)
- [Level 4: 高级阶段](#level-4-高级阶段)
- [Level 5: 专家阶段](#level-5-专家阶段)
- [学习资源](#学习资源)
- [实践项目](#实践项目)

---

## 学习路线概览

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           大数据学习路线图                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Level 1          Level 2          Level 3          Level 4       Level 5  │
│  ┌──────┐        ┌──────┐        ┌──────┐        ┌──────┐      ┌──────┐   │
│  │入门  │  ───►  │进阶  │  ───►  │中级  │  ───►  │高级  │ ───► │专家  │   │
│  └──────┘        └──────┘        └──────┘        └──────┘      └──────┘   │
│                                                                             │
│  • 基础概念       • Hadoop        • Spark         • Flink        • 架构设计 │
│  • Linux基础     • HDFS          • Spark SQL     • 数据湖       • 性能调优 │
│  • 编程语言      • MapReduce     • Streaming     • 数据治理     • 云原生   │
│  • SQL基础       • YARN          • Kafka         • 数仓建模     • ML平台   │
│  • 开发工具      • Hive          • NoSQL         • 查询引擎     • 运维监控 │
│                  • 数据采集       • 消息队列       • 调度系统     • 安全治理 │
│                                                                             │
│  时间: 1-2月      时间: 2-3月      时间: 3-4月      时间: 4-6月    时间: 持续  │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Level 1: 入门阶段

> 目标：建立大数据基础认知，掌握必备技能

### 1.1 大数据基础概念

| 主题 | 内容 | 实践 |
|------|------|------|
| 什么是大数据 | 5V特征（Volume, Velocity, Variety, Veracity, Value） | 分析身边的大数据场景 |
| 分布式系统基础 | CAP理论、BASE理论、分布式一致性 | 阅读相关论文 |
| 数据处理模式 | 批处理 vs 流处理 | 对比分析两种模式 |
| 大数据生态系统 | 技术栈全景图 | 绘制技术架构图 |

### 1.2 Linux 基础

```bash
# 必备命令
文件操作: ls, cd, cp, mv, rm, mkdir, touch
文件查看: cat, less, head, tail, grep, find
权限管理: chmod, chown, chgrp
进程管理: ps, top, kill, nohup
网络操作: netstat, curl, wget, ssh, scp
磁盘管理: df, du, mount, fdisk
文本处理: awk, sed, cut, sort, uniq
```

**实践任务：**
- [ ] 在虚拟机或云服务器安装 CentOS/Ubuntu
- [ ] 配置 SSH 免密登录
- [ ] 编写 Shell 脚本实现日志分析
- [ ] 配置防火墙和网络

### 1.3 编程语言

#### Python（推荐入门）
```python
# 核心知识点
├── 基础语法
│   ├── 数据类型（list, dict, tuple, set）
│   ├── 控制流（if, for, while）
│   └── 函数与模块
├── 面向对象
│   ├── 类与对象
│   ├── 继承与多态
│   └── 魔术方法
├── 数据处理
│   ├── NumPy 数组操作
│   ├── Pandas 数据分析
│   └── 文件读写（CSV, JSON, Parquet）
└── 并发编程
    ├── 多线程与多进程
    ├── 协程（asyncio）
    └── 并行计算基础
```

#### Java（大数据生态主流）
```java
// 核心知识点
├── Java 基础
│   ├── 面向对象编程
│   ├── 集合框架
│   ├── IO/NIO
│   └── 异常处理
├── JVM
│   ├── 内存模型
│   ├── 垃圾回收机制
│   └── 性能调优参数
├── 并发编程
│   ├── 线程与线程池
│   ├── 锁机制
│   └── 并发容器
└── 构建工具
    ├── Maven
    └── Gradle
```

#### Scala（Spark 原生语言）
```scala
// 核心知识点
├── 函数式编程
│   ├── 高阶函数
│   ├── 模式匹配
│   └── Case Class
├── 集合操作
│   ├── List, Map, Set
│   └── 集合转换操作
└── 面向对象
    ├── Trait
    ├── Object 和 Class
    └── 隐式转换
```

### 1.4 数据库与 SQL 基础

```sql
-- 核心知识点
├── SQL 基础
│   ├── SELECT, INSERT, UPDATE, DELETE
│   ├── WHERE, ORDER BY, GROUP BY
│   └── 聚合函数（COUNT, SUM, AVG, MAX, MIN）
├── 多表查询
│   ├── INNER/LEFT/RIGHT/FULL JOIN
│   ├── 子查询
│   └── UNION
├── 窗口函数
│   ├── ROW_NUMBER, RANK, DENSE_RANK
│   ├── LEAD, LAG
│   └── SUM/AVG OVER
└── 数据库设计
    ├── 范式理论
    ├── 索引设计
    └── 执行计划分析
```

**实践任务：**
- [ ] 安装 MySQL/PostgreSQL
- [ ] 设计一个电商数据库（用户、商品、订单）
- [ ] 编写复杂 SQL 查询（多表关联、子查询）
- [ ] 分析 SQL 执行计划

### 1.5 开发工具与平台

#### IDE 开发环境
```
开发工具
├── IntelliJ IDEA
│   ├── Java/Scala 开发首选
│   ├── 插件生态丰富
│   └── 支持大数据插件（Big Data Tools）
├── PyCharm
│   ├── Python 开发首选
│   ├── 数据科学工具集成
│   └── 支持 Jupyter Notebook
├── VS Code
│   ├── 轻量级编辑器
│   ├── 丰富的扩展插件
│   └── 远程开发支持
└── Eclipse
    ├── 传统 Java 开发
    └── Hadoop 插件支持
```

#### 版本控制
```
Git 版本控制
├── 基础操作
│   ├── init, clone, add, commit
│   ├── push, pull, fetch
│   └── branch, merge, rebase
├── 协作平台
│   ├── GitHub：全球最大代码托管平台
│   ├── GitLab：企业级 DevOps 平台
│   └── Gitee：国内代码托管平台
└── 工作流
    ├── Git Flow
    ├── GitHub Flow
    └── GitLab Flow
```

#### 项目管理工具
```
项目管理
├── Maven
│   ├── 依赖管理
│   ├── 构建生命周期
│   ├── 多模块项目
│   └── 私服配置（Nexus）
├── Gradle
│   ├── Groovy DSL
│   ├── 增量构建
│   └── 灵活的依赖管理
└── pip/conda
    ├── Python 包管理
    ├── 虚拟环境
    └── requirements.txt
```

#### 容器基础
```
Docker 基础
├── 核心概念
│   ├── 镜像（Image）
│   ├── 容器（Container）
│   ├── 仓库（Registry）
│   └── Dockerfile
├── 常用命令
│   ├── docker build：构建镜像
│   ├── docker run：运行容器
│   ├── docker exec：进入容器
│   └── docker-compose：多容器编排
└── 大数据应用
    ├── 单机测试环境搭建
    ├── 组件快速部署
    └── 环境隔离
```

#### 虚拟化平台
```
虚拟化工具
├── VMware Workstation
│   ├── 功能强大的桌面虚拟化
│   ├── 支持快照和克隆
│   └── 适合学习环境搭建
├── VirtualBox
│   ├── 开源免费
│   ├── 跨平台支持
│   └── 轻量级虚拟化
└── Vagrant
    ├── 基础设施即代码
    ├── 快速创建虚拟机
    └── 支持多种 Provider
```

---

## Level 2: 进阶阶段

> 目标：掌握 Hadoop 生态系统核心组件

### 2.1 Hadoop 概述

```
Hadoop 生态系统架构
┌─────────────────────────────────────────────────────────────┐
│                        应用层                                │
│    ┌──────┐  ┌──────┐  ┌──────┐  ┌──────┐  ┌──────┐       │
│    │ Hive │  │Pig   │  │Mahout│  │ HBase│  │Spark │       │
│    └──────┘  └──────┘  └──────┘  └──────┘  └──────┘       │
├─────────────────────────────────────────────────────────────┤
│                        资源管理层                            │
│                    ┌──────────────┐                        │
│                    │     YARN     │                        │
│                    └──────────────┘                        │
├─────────────────────────────────────────────────────────────┤
│                        计算层                                │
│                    ┌──────────────┐                        │
│                    │  MapReduce   │                        │
│                    └──────────────┘                        │
├─────────────────────────────────────────────────────────────┤
│                        存储层                                │
│                    ┌──────────────┐                        │
│                    │     HDFS     │                        │
│                    └──────────────┘                        │
└─────────────────────────────────────────────────────────────┘
```

### 2.2 HDFS（分布式文件系统）

#### 核心原理
```
HDFS 架构
┌────────────────────────────────────────────────────────────┐
│                     NameNode（主节点）                      │
│  • 管理文件系统命名空间                                      │
│  • 存储元数据（fsimage + edits）                            │
│  • 管理数据块映射关系                                        │
│  • 处理客户端请求                                            │
└────────────────────────────────────────────────────────────┘
              │                    │                    │
              ▼                    ▼                    ▼
┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐
│   DataNode 1     │  │   DataNode 2     │  │   DataNode 3     │
│  • 存储数据块     │  │  • 存储数据块     │  │  • 存储数据块     │
│  • 块默认128MB   │  │  • 块默认128MB   │  │  • 块默认128MB   │
│  • 默认3副本     │  │  • 默认3副本     │  │  • 默认3副本     │
└──────────────────┘  └──────────────────┘  └──────────────────┘

关键概念：
├── 数据块（Block）：文件切分的基本单位，默认128MB
├── 副本机制：默认3副本，保证数据可靠性
├── 机架感知：优化副本放置策略
└── 心跳机制：DataNode定期向NameNode汇报
```

#### 实操命令
```bash
# 文件操作
hdfs dfs -ls /                    # 列出目录
hdfs dfs -mkdir -p /user/data     # 创建目录
hdfs dfs -put localfile /user/    # 上传文件
hdfs dfs -get /user/file ./       # 下载文件
hdfs dfs -rm -r /user/data        # 删除目录
hdfs dfs -cat /user/file          # 查看文件
hdfs dfs -chmod 755 /user/data    # 修改权限

# 管理命令
hdfs namenode -format             # 格式化NameNode
hdfs dfsadmin -report             # 集群报告
hdfs dfsadmin -safemode enter     # 进入安全模式
hdfs fsck /                       # 文件系统检查
```

**实践任务：**
- [ ] 搭建 Hadoop 单机/伪分布式环境
- [ ] 搭建 Hadoop 完全分布式集群（3节点）
- [ ] 理解 NameNode 高可用配置
- [ ] 分析 HDFS 读写流程源码

### 2.3 MapReduce（分布式计算框架）

#### 编程模型
```
MapReduce 执行流程

输入数据
    │
    ▼
┌─────────┐    Map阶段：将输入数据转换为键值对
│  Split  │    每个Split对应一个Map任务
└─────────┘
    │
    ▼
┌─────────┐    Map输出：中间键值对
│  Map    │    (key, value) → list(key, value)
└─────────┘
    │
    ▼
┌─────────┐    Shuffle阶段：分区、排序、分组
│ Shuffle │    相同key的数据发送到同一Reducer
└─────────┘
    │
    ▼
┌─────────┐    Reduce阶段：聚合计算
│ Reduce  │    (key, list(values)) → (key, result)
└─────────┘
    │
    ▼
输出结果
```

#### WordCount 示例
```java
public class WordCount {
    
    public static class TokenizerMapper 
        extends Mapper<Object, Text, Text, IntWritable> {
        
        private final static IntWritable one = new IntWritable(1);
        private Text word = new Text();
        
        public void map(Object key, Text value, Context context) 
            throws IOException, InterruptedException {
            
            StringTokenizer itr = new StringTokenizer(value.toString());
            while (itr.hasMoreTokens()) {
                word.set(itr.nextToken());
                context.write(word, one);
            }
        }
    }
    
    public static class IntSumReducer 
        extends Reducer<Text, IntWritable, Text, IntWritable> {
        
        private IntWritable result = new IntWritable();
        
        public void reduce(Text key, Iterable<IntWritable> values, 
                          Context context) 
            throws IOException, InterruptedException {
            
            int sum = 0;
            for (IntWritable val : values) {
                sum += val.get();
            }
            result.set(sum);
            context.write(key, result);
        }
    }
}
```

**实践任务：**
- [ ] 实现 WordCount 程序
- [ ] 实现 Sort 排序程序
- [ ] 实现 Join 操作
- [ ] 优化 MapReduce 性能（Combiner、压缩）

### 2.4 YARN（资源调度系统）

```
YARN 架构
┌────────────────────────────────────────────────────────────┐
│                   ResourceManager                          │
│  • 全局资源管理器                                           │
│  • 调度器（Scheduler）：资源分配                            │
│  • 应用管理器（ApplicationsManager）：应用启动              │
└────────────────────────────────────────────────────────────┘
                           │
           ┌───────────────┼───────────────┐
           ▼               ▼               ▼
┌──────────────────┐ ┌──────────────────┐ ┌──────────────────┐
│  NodeManager 1   │ │  NodeManager 2   │ │  NodeManager 3   │
│  • 节点资源管理   │ │  • 节点资源管理   │ │  • 节点资源管理   │
│  • Container管理 │ │  • Container管理 │ │  • Container管理 │
│  • 心跳汇报      │ │  • 心跳汇报      │ │  • 心跳汇报      │
└──────────────────┘ └──────────────────┘ └──────────────────┘
         │                   │                   │
         ▼                   ▼                   ▼
┌──────────────────┐ ┌──────────────────┐ ┌──────────────────┐
│   Container      │ │   Container      │ │   Container      │
│  资源隔离单元     │ │  资源隔离单元     │ │  资源隔离单元     │
└──────────────────┘ └──────────────────┘ └──────────────────┘

调度器类型：
├── FIFO Scheduler：先进先出
├── Capacity Scheduler：容量调度（默认）
└── Fair Scheduler：公平调度
```

### 2.5 Hive（数据仓库工具）

#### 架构原理
```
Hive 架构
┌────────────────────────────────────────────────────────────┐
│                      用户接口                               │
│    CLI  │  JDBC/ODBC  │  Web UI  │  Thrift Server         │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                      元数据存储                             │
│                    Metastore（MySQL）                       │
│  • 表定义、分区信息、列信息                                  │
│  • HDFS路径映射                                             │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                      驱动器                                 │
│  解析器 → 编译器 → 优化器 → 执行器                          │
│  SQL → AST → Query Plan → MapReduce/Tez/Spark             │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                      执行引擎                               │
│            MapReduce / Tez / Spark                         │
└────────────────────────────────────────────────────────────┘
```

#### Hive SQL 示例
```sql
-- 创建数据库
CREATE DATABASE IF NOT EXISTS ecommerce;

-- 创建表
CREATE TABLE IF NOT EXISTS orders (
    order_id BIGINT,
    user_id BIGINT,
    product_id BIGINT,
    amount DECIMAL(10, 2),
    order_time TIMESTAMP
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

-- 分区表操作
INSERT INTO TABLE orders PARTITION(dt='2024-01-01')
SELECT order_id, user_id, product_id, amount, order_time
FROM staging_orders
WHERE DATE(order_time) = '2024-01-01';

-- 窗口函数示例
SELECT 
    user_id,
    order_id,
    amount,
    SUM(amount) OVER (PARTITION BY user_id ORDER BY order_time) AS cumulative_amount,
    ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY order_time DESC) AS rn
FROM orders
WHERE dt = '2024-01-01';
```

**实践任务：**
- [ ] 搭建 Hive 环境
- [ ] 设计数仓分层架构（ODS/DWD/DWS/ADS）
- [ ] 实现增量数据导入
- [ ] 优化 Hive 查询性能

### 2.6 数据采集工具

#### Sqoop（关系数据库导入导出）
```bash
# 从 MySQL 导入到 HDFS
sqoop import \
  --connect jdbc:mysql://localhost:3306/db \
  --username root \
  --password pwd \
  --table users \
  --target-dir /user/hadoop/users \
  --m 4

# 从 HDFS 导出到 MySQL
sqoop export \
  --connect jdbc:mysql://localhost:3306/db \
  --username root \
  --password pwd \
  --table users \
  --export-dir /user/hadoop/users

# 从 MySQL 导入到 Hive
sqoop import \
  --connect jdbc:mysql://localhost:3306/db \
  --username root \
  --password pwd \
  --table orders \
  --hive-import \
  --hive-table ecommerce.orders
```

#### Flume（日志采集）
```
Flume 架构
┌────────────────────────────────────────────────────────────┐
│                      Source                                │
│  • avro：接收 Avro 事件                                    │
│  • exec：执行命令采集                                      │
│  • spooling：监控目录                                      │
│  • kafka：从 Kafka 读取                                    │
│  • netcat：监听端口                                        │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                      Channel                               │
│  • memory：内存通道（高性能，不持久化）                     │
│  • file：文件通道（持久化，可靠性高）                       │
│  • kafka：Kafka 通道                                       │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                      Sink                                  │
│  • hdfs：写入 HDFS                                         │
│  • hive：写入 Hive                                         │
│  • kafka：写入 Kafka                                       │
│  • hbase：写入 HBase                                       │
│  • logger：日志输出                                        │
└────────────────────────────────────────────────────────────┘
```

```properties
# Flume 配置示例
agent.sources = src1
agent.channels = ch1
agent.sinks = sink1

agent.sources.src1.type = exec
agent.sources.src1.command = tail -F /var/log/app.log

agent.channels.ch1.type = memory
agent.channels.ch1.capacity = 1000

agent.sinks.sink1.type = hdfs
agent.sinks.sink1.hdfs.path = hdfs://namenode:8020/logs/%Y-%m-%d
agent.sinks.sink1.hdfs.fileType = DataStream

agent.sources.src1.channels = ch1
agent.sinks.sink1.channel = ch1
```

#### Canal（MySQL binlog 同步）
```
Canal 工作原理
┌────────────────────────────────────────────────────────────┐
│                    MySQL Master                            │
│                    binlog 日志                              │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼ (模拟 MySQL Slave
┌────────────────────────────────────────────────────────────┐
│                     Canal Server                           │
│  • 解析 binlog                                             │
│  • 获取增量数据                                            │
│  • 推送到下游                                              │
└────────────────────────────────────────────────────────────┘
                           │
           ┌───────────────┼───────────────┐
           ▼               ▼               ▼
┌──────────────┐  ┌──────────────┐  ┌──────────────┐
│    Kafka     │  │   HBase      │  │    Redis     │
└──────────────┘  └──────────────┘  └──────────────┘

应用场景：
├── 数据同步：MySQL → 其他存储
├── 缓存更新：MySQL → Redis
├── 搜索索引：MySQL → Elasticsearch
└── 实时计算：MySQL → Kafka → Flink
```

#### DataX（阿里开源数据同步工具）
```json
{
  "job": {
    "setting": {
      "speed": {
        "channel": 3
      }
    },
    "content": [{
      "reader": {
        "name": "mysqlreader",
        "parameter": {
          "username": "root",
          "password": "pwd",
          "column": ["id", "name"],
          "connection": [{
            "table": ["users"],
            "jdbcUrl": ["jdbc:mysql://localhost:3306/db"]
          }]
        }
      },
      "writer": {
        "name": "hdfswriter",
        "parameter": {
          "defaultFS": "hdfs://namenode:8020",
          "fileType": "text",
          "path": "/user/hadoop/users",
          "fileName": "users",
          "column": [{"name": "id", "type": "BIGINT"}]
        }
      }
    }]
  }
}
```

### 2.7 协调服务

#### ZooKeeper（分布式协调服务）
```
ZooKeeper 架构
┌────────────────────────────────────────────────────────────┐
│                   Leader（领导者）                          │
│  • 处理写请求                                              │
│  • 发起投票                                                │
│  • 更新系统状态                                            │
└────────────────────────────────────────────────────────────┘
                           │
           ┌───────────────┼───────────────┐
           ▼               ▼               ▼
┌──────────────────┐ ┌──────────────────┐ ┌──────────────────┐
│   Follower 1     │ │   Follower 2     │ │   Follower 3     │
│  • 处理读请求     │ │  • 处理读请求     │ │  • 处理读请求     │
│  • 参与投票      │ │  • 参与投票      │ │  • 参与投票      │
└──────────────────┘ └──────────────────┘ └──────────────────┘

数据模型（树形结构）：
/
├── zookeeper
├── hadoop-ha
│   └── namenode
├── hbase
│   └── region-server
├── kafka
│   └── brokers
└── hive
    └── server2

应用场景：
├── 配置管理：集中式配置
├── 命名服务：分布式唯一 ID
├── 分布式锁：协调分布式进程
├── 集群管理：节点注册与监控
└── 选举机制：Leader 选举
```

```bash
# ZooKeeper 常用命令
zkCli.sh -server localhost:2181

ls /                    # 列出节点
get /path               # 获取节点数据
create /path data       # 创建节点
set /path data          # 更新节点数据
delete /path            # 删除节点
```

### 2.8 工作流调度

#### Oozie（Hadoop 工作流调度）
```
Oozie 工作流类型
├── Workflow：工作流，DAG 作业
├── Coordinator：协调器，定时触发
└── Bundle：束，多个 Coordinator

工作流节点：
├── Start：开始节点
├── End：结束节点
├── Kill：杀死节点
├── Fork：并行分支
├── Join：合并节点
├── Decision：判断节点
└── Action：执行节点
    ├── map-reduce
    ├── pig
    ├── hive
    ├── sqoop
    ├── shell
    └── spark
```

#### Azkaban（LinkedIn 开源调度系统）
```
Azkaban 架构
┌────────────────────────────────────────────────────────────┐
│                    Web Server                              │
│  • 用户界面                                                │
│  • 项目管理                                                │
│  • 权限控制                                                │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                   Executor Server                          │
│  • 执行工作流                                              │
│  • 任务调度                                                │
│  • 资源管理                                                │
└────────────────────────────────────────────────────────────┘

特点：
├── Web UI 界面友好
├── 支持依赖调度
├── 支持定时调度
├── 支持失败重试
└── 支持邮件告警
```

---

## Level 3: 中级阶段

> 目标：掌握实时计算和消息队列技术

### 3.1 Spark（内存计算框架）

#### 核心架构
```
Spark 架构
┌────────────────────────────────────────────────────────────┐
│                    Spark Application                        │
│  ┌────────────────────────────────────────────────────┐    │
│  │                   Driver Program                    │    │
│  │  • SparkContext                                    │    │
│  │  • DAGScheduler（构建DAG图）                        │    │
│  │  • TaskScheduler（任务调度）                        │    │
│  └────────────────────────────────────────────────────┘    │
└────────────────────────────────────────────────────────────┘
                           │
           ┌───────────────┼───────────────┐
           ▼               ▼               ▼
┌──────────────────┐ ┌──────────────────┐ ┌──────────────────┐
│   Executor 1     │ │   Executor 2     │ │   Executor 3     │
│  • ThreadPool    │ │  • ThreadPool    │ │  • ThreadPool    │
│  • RDD Cache     │ │  • RDD Cache     │ │  • RDD Cache     │
│  • Tasks         │ │  • Tasks         │ │  • Tasks         │
└──────────────────┘ └──────────────────┘ └──────────────────┘

核心概念：
├── RDD：弹性分布式数据集
├── DAG：有向无环图
├── Stage：调度阶段
├── Task：执行任务
└── Shuffle：数据重分布
```

#### RDD 编程
```scala
// RDD 创建
val rdd1 = sc.parallelize(1 to 100)           // 从集合创建
val rdd2 = sc.textFile("hdfs://path/file")    // 从HDFS创建

// Transformation（转换操作，惰性执行）
val mapped = rdd1.map(_ * 2)                  // 映射
val filtered = rdd1.filter(_ > 50)            // 过滤
val reduced = rdd1.reduce(_ + _)              // 聚合
val grouped = rdd1.groupBy(_ % 10)            // 分组

// Action（行动操作，触发执行）
rdd1.count()                                   // 计数
rdd1.collect()                                 // 收集结果
rdd1.take(10)                                  // 取前N个
rdd1.saveAsTextFile("hdfs://path/output")     // 保存

// Shuffle 操作
val rdd1 = sc.parallelize(List((1, "a"), (2, "b")))
val rdd2 = sc.parallelize(List((1, "x"), (2, "y")))
val joined = rdd1.join(rdd2)  // (1, (a, x)), (2, (b, y))
```

#### Spark SQL
```scala
// DataFrame 操作
val df = spark.read
  .option("header", "true")
  .csv("hdfs://path/data.csv")

// SQL 查询
df.createOrReplaceTempView("users")
val result = spark.sql("""
  SELECT 
    department,
    COUNT(*) as cnt,
    AVG(salary) as avg_salary
  FROM users
  GROUP BY department
  ORDER BY avg_salary DESC
""")

// DataFrame API
val result = df
  .groupBy("department")
  .agg(
    count("*").as("cnt"),
    avg("salary").as("avg_salary")
  )
  .orderBy(desc("avg_salary"))
```

#### Spark Streaming
```scala
// DStream 操作
val ssc = new StreamingContext(sc, Seconds(5))
val lines = ssc.socketTextStream("localhost", 9999)
val words = lines.flatMap(_.split(" "))
val pairs = words.map(word => (word, 1))
val wordCounts = pairs.reduceByKey(_ + _)

wordCounts.print()
ssc.start()
ssc.awaitTermination()

// Structured Streaming
val df = spark.readStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "localhost:9092")
  .option("subscribe", "topic1")
  .load()

val query = df.writeStream
  .outputMode("append")
  .format("console")
  .start()
```

**实践任务：**
- [ ] 搭建 Spark Standalone 集群
- [ ] 实现 WordCount 多种方式
- [ ] 实现 Spark SQL 数据分析
- [ ] 实现 Spark Streaming 实时处理

### 3.2 Kafka（分布式消息队列）

#### 架构原理
```
Kafka 架构
┌────────────────────────────────────────────────────────────┐
│                     Producers                              │
│              发送消息到指定 Topic                           │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                    Kafka Cluster                           │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                    Topic: orders                     │   │
│  │  ┌─────────┐  ┌─────────┐  ┌─────────┐             │   │
│  │  │Partition│  │Partition│  │Partition│             │   │
│  │  │    0    │  │    1    │  │    2    │             │   │
│  │  │ [0-100] │  │[101-200]│  │[201-300]│             │   │
│  │  └─────────┘  └─────────┘  └─────────┘             │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                            │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐        │
│  │  Broker 1   │  │  Broker 2   │  │  Broker 3   │        │
│  │  Leader     │  │  Follower   │  │  Follower   │        │
│  └─────────────┘  └─────────────┘  └─────────────┘        │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                Consumer Group                              │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐                │
│  │Consumer 1│  │Consumer 2│  │Consumer 3│                │
│  │ [P0, P1] │  │   [P2]   │  │   [P3]   │                │
│  └──────────┘  └──────────┘  └──────────┘                │
└────────────────────────────────────────────────────────────┘

核心概念：
├── Topic：消息主题，逻辑分类
├── Partition：分区，并行处理单元
├── Broker：Kafka 节点
├── Producer：消息生产者
├── Consumer：消息消费者
├── Consumer Group：消费者组，实现消费组内负载均衡
└── Offset：消息偏移量，记录消费位置
```

#### 实操命令
```bash
# Topic 管理
kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --replication-factor 3 \
  --partitions 3 \
  --topic orders

kafka-topics.sh --list --bootstrap-server localhost:9092
kafka-topics.sh --describe --topic orders --bootstrap-server localhost:9092

# 消息生产
kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders

# 消息消费
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --from-beginning

# 消费者组管理
kafka-consumer-groups.sh --list --bootstrap-server localhost:9092
kafka-consumer-groups.sh --describe --group mygroup --bootstrap-server localhost:9092
```

**实践任务：**
- [ ] 搭建 Kafka 集群（3节点）
- [ ] 实现 Producer 和 Consumer
- [ ] 理解消息可靠性保证（ACK、副本）
- [ ] 实现消息 Exactly-Once 语义

### 3.3 其他消息队列

#### Pulsar（云原生消息队列）
```
Pulsar 架构
┌────────────────────────────────────────────────────────────┐
│                   Pulsar Proxy                             │
│              客户端连接入口                                 │
└────────────────────────────────────────────────────────────┘
                           │
           ┌───────────────┴───────────────┐
           ▼                               ▼
┌──────────────────────┐      ┌──────────────────────┐
│   BookKeeper         │      │   ZooKeeper          │
│   (消息存储)          │      │   (元数据/协调)       │
│   • Ledger           │      │   • 集群配置          │
│   • 持久化存储        │      │   • Topic 元数据      │
└──────────────────────┘      └──────────────────────┘
           ▲                               ▲
           │                               │
┌────────────────────────────────────────────────────────────┐
│                   Broker 集群                              │
│  • 消息路由                                                │
│  • 无状态设计                                              │
│  • 支持多租户                                              │
└────────────────────────────────────────────────────────────┘

特点：
├── 存储计算分离
├── 多租户支持
├── 持久化 + 内存存储
├── 支持事务
├── Geo 复制
└── 兼容 Kafka 协议
```

#### RocketMQ（阿里开源消息队列）
```
RocketMQ 架构
┌────────────────────────────────────────────────────────────┐
│                   NameServer                               │
│              轻量级注册中心                                 │
└────────────────────────────────────────────────────────────┘
                           │
           ┌───────────────┴───────────────┐
           ▼                               ▼
┌──────────────────────┐      ┌──────────────────────┐
│   Broker Master      │      │   Broker Slave       │
│   • 消息存储          │◄─────│   • 消息同步          │
│   • 主节点            │      │   • 从节点            │
└──────────────────────┘      └──────────────────────┘
           ▲                               ▲
           │                               │
┌────────────────────────────────────────────────────────────┐
│                   Producer                                │
│                   Consumer                                │
└────────────────────────────────────────────────────────────┘

特点：
├── 高吞吐量、低延迟
├── 支持事务消息
├── 支持延迟消息
├── 消息可靠性高
└── 支持亿级消息堆积
```

#### RabbitMQ（AMQP 协议实现）
```
RabbitMQ 架构
┌────────────────────────────────────────────────────────────┐
│                   Producer                                │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                    Exchange                               │
│  • Direct：直接交换器                                      │
│  • Fanout：扇形交换器                                      │
│  • Topic：主题交换器                                       │
│  • Headers：头部交换器                                     │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                     Queue                                 │
│  • 消息队列                                                │
│  • 持久化支持                                              │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                   Consumer                                │
└────────────────────────────────────────────────────────────┘

特点：
├── 支持多种消息协议
├── 消息确认机制完善
├── 管理界面友好
├── 支持集群和镜像队列
└── 适合传统企业应用
```

### 3.4 NoSQL 数据库

#### HBase（列式存储）
```
HBase 数据模型
┌────────────────────────────────────────────────────────────┐
│                      Row Key: user001                      │
├────────────────────────────────────────────────────────────┤
│  Column Family: info          │  Column Family: order     │
│  ┌─────────────────────────┐  │  ┌─────────────────────┐  │
│  │ name: 张三     (t1)     │  │  │ order_id: 001 (t1)  │  │
│  │ age: 28       (t1)     │  │  │ order_id: 002 (t2)  │  │
│  │ city: 北京    (t2)     │  │  │ order_id: 003 (t3)  │  │
│  └─────────────────────────┘  │  └─────────────────────┘  │
└────────────────────────────────────────────────────────────┘

架构：
┌────────────────────────────────────────────────────────────┐
│                    HMaster                                │
│  • 管理表结构                                              │
│  • Region 分配                                            │
│  • 负载均衡                                               │
└────────────────────────────────────────────────────────────┘
                           │
           ┌───────────────┼───────────────┐
           ▼               ▼               ▼
┌──────────────────┐ ┌──────────────────┐ ┌──────────────────┐
│  RegionServer 1  │ │  RegionServer 2  │ │  RegionServer 3  │
│  ┌────────────┐  │ │  ┌────────────┐  │ │  ┌────────────┐  │
│  │  Region 1  │  │ │  │  Region 2  │  │ │  │  Region 3  │  │
│  │  Region 4  │  │ │  │  Region 5  │  │ │  │  Region 6  │  │
│  └────────────┘  │ │  └────────────┘  │ │  └────────────┘  │
└──────────────────┘ └──────────────────┘ └──────────────────┘
```

```java
// HBase Shell 操作
create 'users', 'info', 'order'
put 'users', 'user001', 'info:name', '张三'
put 'users', 'user001', 'info:age', '28'
get 'users', 'user001'
scan 'users', {STARTROW => 'user001', STOPROW => 'user100'}
```

#### Redis（内存数据库）
```redis
# 数据类型
String: SET key value, GET key
Hash: HSET user:001 name 张三, HGET user:001 name
List: LPUSH list1 a, RPUSH list1 b, LRANGE list1 0 -1
Set: SADD set1 a b c, SMEMBERS set1
ZSet: ZADD zset1 1 a 2 b, ZRANGE zset1 0 -1 WITHSCORES

# 应用场景
├── 缓存：热点数据缓存
├── 计数器：点赞、浏览量
├── 分布式锁：SETNX
├── 消息队列：List 实现
└── 排行榜：ZSet 实现
```

#### MongoDB（文档数据库）
```
MongoDB 特性
├── 文档存储：JSON/BSON 格式
├── 灵活 Schema：无需预定义结构
├── 高性能：内存映射文件
├── 高可用：副本集
├── 水平扩展：分片集群
└── 丰富查询：支持聚合管道

数据模型：
{
  "_id": ObjectId("..."),
  "name": "张三",
  "age": 28,
  "address": {
    "city": "北京",
    "street": "朝阳路"
  },
  "tags": ["developer", "bigdata"]
}

应用场景：
├── 内容管理系统
├── 日志收集
├── 用户画像
├── 物联网数据
└── 移动应用后端
```

#### Elasticsearch（搜索引擎）
```
Elasticsearch 架构
┌────────────────────────────────────────────────────────────┐
│                    Cluster                                │
│  ┌────────────────────────────────────────────────────┐    │
│  │                    Node 1                          │    │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐        │    │
│  │  │ Shard 0  │  │ Shard 1  │  │ Shard 2  │        │    │
│  │  │ (Primary)│  │(Replica) │  │ (Primary)│        │    │
│  │  └──────────┘  └──────────┘  └──────────┘        │    │
│  └────────────────────────────────────────────────────┘    │
│  ┌────────────────────────────────────────────────────┐    │
│  │                    Node 2                          │    │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐        │    │
│  │  │(Replica) │  │ (Primary)│  │(Replica) │        │    │
│  │  └──────────┘  └──────────┘  └──────────┘        │    │
│  └────────────────────────────────────────────────────┘    │
└────────────────────────────────────────────────────────────┘

核心概念：
├── Index：索引，类似数据库
├── Type：类型（已废弃）
├── Document：文档，类似行
├── Field：字段，类似列
├── Shard：分片，水平分割
└── Replica：副本，数据冗余

应用场景：
├── 全文搜索
├── 日志分析（ELK）
├── 监控指标存储
├── 地理位置搜索
└── 推荐系统
```

```json
// Elasticsearch 查询示例
{
  "query": {
    "bool": {
      "must": [
        { "match": { "title": "大数据" } }
      ],
      "filter": [
        { "range": { "publish_date": { "gte": "2024-01-01" } } }
      ]
    }
  },
  "aggs": {
    "category_count": {
      "terms": { "field": "category.keyword" }
    }
  }
}
```

**实践任务：**
- [ ] 搭建 HBase 集群
- [ ] 使用 Java API 操作 HBase
- [ ] 搭建 Redis 集群（主从+哨兵）
- [ ] 实现缓存穿透/击穿/雪崩解决方案
- [ ] 搭建 MongoDB 副本集
- [ ] 搭建 Elasticsearch 集群

---

## Level 4: 高级阶段

> 目标：掌握实时计算、数据湖和数仓建模

### 4.1 Flink（流批一体计算引擎）

#### 核心架构
```
Flink 架构
┌────────────────────────────────────────────────────────────┐
│                    JobManager                              │
│  ┌────────────────────────────────────────────────────┐    │
│  │  • ResourceManager（资源管理）                       │    │
│  │  • Dispatcher（任务分发）                           │    │
│  │  • JobMaster（作业管理）                            │    │
│  └────────────────────────────────────────────────────┘    │
└────────────────────────────────────────────────────────────┘
                           │
           ┌───────────────┼───────────────┐
           ▼               ▼               ▼
┌──────────────────┐ ┌──────────────────┐ ┌──────────────────┐
│  TaskManager 1   │ │  TaskManager 2   │ │  TaskManager 3   │
│  ┌────────────┐  │ │  ┌────────────┐  │ │  ┌────────────┐  │
│  │   Slot 1   │  │ │  │   Slot 1   │  │ │  │   Slot 1   │  │
│  │   Slot 2   │  │ │  │   Slot 2   │  │ │  │   Slot 2   │  │
│  └────────────┘  │ │  └────────────┘  │ │  └────────────┘  │
└──────────────────┘ └──────────────────┘ └──────────────────┘

核心概念：
├── DataStream：数据流抽象
├── Transformation：转换操作
├── Operator：算子
├── State：状态管理
├── Checkpoint：状态快照
└── Watermark：水位线（事件时间处理）
```

#### Flink DataStream API
```java
// 流处理示例
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

// 设置事件时间语义
env.setStreamTimeCharacteristic(TimeCharacteristic.EventTime);

// 数据源
DataStream<String> source = env.addSource(new FlinkKafkaConsumer<>(
    "topic",
    new SimpleStringSchema(),
    properties
));

// 转换操作
DataStream<Event> events = source
    .map(this::parseEvent)
    .filter(e -> e != null)
    .assignTimestampsAndWatermarks(
        WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(5))
            .withTimestampAssigner((event, timestamp) -> event.getTimestamp())
    );

// 窗口聚合
DataStream<Result> result = events
    .keyBy(Event::getUserId)
    .window(TumblingEventTimeWindows.of(Time.minutes(5)))
    .aggregate(new CountAggregate());

// 数据汇
result.addSink(new FlinkKafkaProducer<>(
    "topic-output",
    new ResultSerializationSchema(),
    properties
));

env.execute("Real-time Analytics");
```

#### Flink SQL
```sql
-- 创建 Kafka 表
CREATE TABLE orders (
    order_id BIGINT,
    user_id BIGINT,
    amount DECIMAL(10, 2),
    order_time TIMESTAMP(3),
    WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders',
    'properties.bootstrap.servers' = 'localhost:9092',
    'format' = 'json'
);

-- 实时聚合查询
SELECT 
    user_id,
    TUMBLE_START(order_time, INTERVAL '1' HOUR) as window_start,
    COUNT(*) as order_count,
    SUM(amount) as total_amount
FROM orders
GROUP BY 
    user_id,
    TUMBLE(order_time, INTERVAL '1' HOUR);
```

**实践任务：**
- [ ] 搭建 Flink Standalone 集群
- [ ] 实现 DataStream 实时处理
- [ ] 实现 Flink SQL 实时分析
- [ ] 理解 Checkpoint 和 Savepoint
- [ ] 实现 Exactly-Once 语义

### 4.2 数据湖技术

#### Delta Lake
```
Delta Lake 特性
├── ACID 事务：支持原子性、一致性、隔离性、持久性
├── 时间旅行：查询历史版本数据
├── Schema 演进：支持表结构变更
├── Upsert/Delete：支持更新和删除操作
└── 数据版本管理：自动管理数据版本

-- Delta Lake SQL 示例
-- 创建表
CREATE TABLE events (
    event_id LONG,
    event_time TIMESTAMP,
    event_type STRING,
    user_id LONG
) USING DELTA
PARTITIONED BY (event_type);

-- Upsert 操作
MERGE INTO events t
USING new_events s
ON t.event_id = s.event_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- 时间旅行
SELECT * FROM events VERSION AS OF 1;
SELECT * FROM events TIMESTAMP AS OF '2024-01-01 00:00:00';
```

#### Apache Iceberg
```
Iceberg 特性
├── 多引擎支持：Spark, Flink, Trino, Hive
├── 隐藏分区：分区字段不依赖物理列
├── Schema 演进：支持列增删改
├── 分区演进：支持分区策略变更
└── 快照管理：数据版本控制

-- Iceberg 表操作
-- Spark SQL
CREATE TABLE local.db.events (
    event_id LONG,
    event_time TIMESTAMP,
    event_type STRING,
    user_id LONG
) USING iceberg
PARTITIONED BY (days(event_time), bucket(16, user_id));

-- 快照管理
CALL local.system.expire_snapshots('db.events', TIMESTAMP '2024-01-01 00:00:00');
```

#### Apache Hudi
```
Hudi 特性
├── Upsert 能力：支持插入更新
├── 增量查询：只查询变更数据
├── 时间旅行：查询历史快照
├── 小文件合并：自动优化存储
└── 表类型：
    ├── COW（Copy On Write）：写时复制
    └── MOR（Merge On Read）：读时合并

-- Hudi 表操作
CREATE TABLE hudi_table (
    id INT,
    name STRING,
    price DOUBLE,
    ts BIGINT
) USING hudi
OPTIONS (
    type = 'cow',
    primaryKey = 'id',
    preCombineField = 'ts'
)
PARTITIONED BY (partitionpath);

-- Upsert 操作
INSERT INTO hudi_table VALUES (1, 'product1', 100.0, 1234567890);
```

**数据湖对比：**
| 特性 | Delta Lake | Iceberg | Hudi |
|------|------------|---------|------|
| 开源厂商 | Databricks | Netflix | Uber |
| 引擎支持 | Spark优先 | 多引擎 | Spark/Flink |
| Schema演进 | 支持 | 支持 | 支持 |
| 时间旅行 | 支持 | 支持 | 支持 |
| Upsert | 支持 | 支持 | 支持（强项） |
| 增量查询 | 支持 | 支持 | 支持（强项） |

**实践任务：**
- [ ] 搭建 Delta Lake 环境
- [ ] 实现数据 Upsert 操作
- [ ] 实现数据时间旅行
- [ ] 对比 Delta Lake、Iceberg、Hudi

### 4.3 数据仓库建模

#### 数仓分层架构
```
数据仓库分层架构
┌────────────────────────────────────────────────────────────┐
│                        ADS（应用层）                        │
│  • 面向业务应用的指标数据                                    │
│  • 宽表、指标表                                             │
└────────────────────────────────────────────────────────────┘
                           ▲
┌────────────────────────────────────────────────────────────┐
│                        DWS（汇总层）                        │
│  • 按主题域汇总的轻度聚合数据                                │
│  • 用户主题、商品主题、订单主题                              │
└────────────────────────────────────────────────────────────┘
                           ▲
┌────────────────────────────────────────────────────────────┐
│                        DWD（明细层）                        │
│  • 清洗后的明细数据                                         │
│  • 统一维度建模                                             │
│  • 事实表、维度表                                           │
└────────────────────────────────────────────────────────────┘
                           ▲
┌────────────────────────────────────────────────────────────┐
│                        ODS（原始层）                        │
│  • 原始数据存储                                             │
│  • 保持数据原貌                                             │
│  • 分区存储                                                 │
└────────────────────────────────────────────────────────────┘
                           ▲
┌────────────────────────────────────────────────────────────┐
│                        数据源                               │
│  业务数据库 │ 日志文件 │ 第三方数据 │ 消息队列              │
└────────────────────────────────────────────────────────────┘
```

#### 维度建模
```
星型模型（Star Schema）
┌────────────────────────────────────────────────────────────┐
│                                                            │
│                    ┌─────────────┐                         │
│                    │  用户维度    │                         │
│                    │  dim_user   │                         │
│                    └──────┬──────┘                         │
│                           │                                │
│  ┌─────────────┐    ┌─────┴─────┐    ┌─────────────┐      │
│  │  时间维度    │────│  事实表    │────│  商品维度    │      │
│  │  dim_date   │    │fact_order │    │ dim_product │      │
│  └─────────────┘    └─────┬─────┘    └─────────────┘      │
│                           │                                │
│                    ┌──────┴──────┐                         │
│                    │  地区维度    │                         │
│                    │ dim_region  │                         │
│                    └─────────────┘                         │
│                                                            │
└────────────────────────────────────────────────────────────┘

事实表类型：
├── 事务事实表：记录业务事件（如下单、支付）
├── 周期快照事实表：定期记录状态（如日库存快照）
└── 累积快照事实表：记录业务全过程（如订单全流程）

维度表设计：
├── 缓慢变化维度（SCD）
│   ├── SCD Type 1：覆盖旧值
│   ├── SCD Type 2：新增记录
│   └── SCD Type 3：新增字段
├── 退化维度：事实表中的维度字段
└── 一致性维度：跨主题域共享的维度
```

**实践任务：**
- [ ] 设计电商数仓分层架构
- [ ] 实现维度建模（星型模型）
- [ ] 实现 ETL 数据处理流程
- [ ] 实现数据质量监控

### 4.4 查询引擎

#### Presto/Trino（分布式 SQL 查询引擎）
```
Trino 架构
┌────────────────────────────────────────────────────────────┐
│                    Coordinator                             │
│  • SQL 解析                                                │
│  • 查询优化                                                │
│  • 任务调度                                                │
│  • 结果聚合                                                │
└────────────────────────────────────────────────────────────┘
                           │
           ┌───────────────┼───────────────┐
           ▼               ▼               ▼
┌──────────────────┐ ┌──────────────────┐ ┌──────────────────┐
│   Worker 1       │ │   Worker 2       │ │   Worker 3       │
│  • 执行任务       │ │  • 执行任务       │ │  • 执行任务       │
│  • 数据处理      │ │  • 数据处理      │ │  • 数据处理      │
└──────────────────┘ └──────────────────┘ └──────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                      数据源                                │
│  Hive │ MySQL │ PostgreSQL │ Kafka │ Elasticsearch │ S3   │
└────────────────────────────────────────────────────────────┘

特点：
├── 多数据源联邦查询
├── MPP 架构，高性能
├── 标准 SQL 支持
├── 秒级到分钟级查询
└── 适合 OLAP 分析
```

```sql
-- Trino 跨数据源查询示例
-- 查询 Hive 数据
SELECT * FROM hive.default.orders WHERE dt = '2024-01-01';

-- 跨数据源 Join
SELECT 
    h.user_id,
    h.order_count,
    m.user_name
FROM hive.default.user_stats h
JOIN mysql.ecommerce.users m ON h.user_id = m.id;

-- 创建视图
CREATE VIEW hive.default.user_summary AS
SELECT 
    user_id,
    COUNT(*) as order_count,
    SUM(amount) as total_amount
FROM orders
GROUP BY user_id;
```

#### ClickHouse（列式 OLAP 数据库）
```
ClickHouse 特性
├── 列式存储：高效压缩和查询
├── 向量化执行：SIMD 指令优化
├── 高性能：亿级数据秒级响应
├── SQL 支持：标准 SQL 语法
├── 实时写入：支持流式写入
└── 集群扩展：支持分布式查询

表引擎：
├── MergeTree：核心引擎，支持索引
├── ReplacingMergeTree：去重
├── SummingMergeTree：预聚合
├── AggregatingMergeTree：聚合
├── CollapsingMergeTree：折叠
└── Distributed：分布式表

应用场景：
├── 实时数据分析
├── 用户行为分析
├── 日志分析
├── 监控指标存储
└── 实时报表
```

```sql
-- ClickHouse 建表示例
CREATE TABLE orders (
    order_id UInt64,
    user_id UInt64,
    product_id UInt64,
    amount Decimal(10, 2),
    order_time DateTime,
    dt Date
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(order_time)
ORDER BY (user_id, order_time)
SETTINGS index_granularity = 8192;

-- 物化视图（预聚合）
CREATE MATERIALIZED VIEW user_order_stats
ENGINE = SummingMergeTree()
ORDER BY (user_id, dt)
AS SELECT
    user_id,
    dt,
    count() as order_count,
    sum(amount) as total_amount
FROM orders
GROUP BY user_id, dt;
```

#### Doris（百度开源 OLAP 数据库）
```
Doris 特性
├── MPP 架构：高性能并行查询
├── 实时更新：支持 Delete/Update
├── 标准 SQL：兼容 MySQL 协议
├── 多表 Join：支持复杂查询
├── 向量化执行：SIMD 优化
└── 易于运维：无依赖部署

架构：
┌────────────────────────────────────────────────────────────┐
│                      FE（前端）                            │
│  • SQL 解析                                                │
│  • 查询规划                                                │
│  • 元数据管理                                              │
└────────────────────────────────────────────────────────────┘
                           │
           ┌───────────────┼───────────────┐
           ▼               ▼               ▼
┌──────────────────┐ ┌──────────────────┐ ┌──────────────────┐
│   BE（后端）1    │ │   BE（后端）2    │ │   BE（后端）3    │
│  • 数据存储      │ │  • 数据存储      │ │  • 数据存储      │
│  • 查询执行      │ │  • 查询执行      │ │  • 查询执行      │
└──────────────────┘ └──────────────────┘ └──────────────────┘
```

### 4.5 调度系统

#### Apache Airflow（工作流调度平台）
```
Airflow 架构
┌────────────────────────────────────────────────────────────┐
│                    Web Server                             │
│  • DAG 管理                                                │
│  • 任务监控                                                │
│  • 日志查看                                                │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                    Scheduler                              │
│  • 任务调度                                                │
│  • 依赖解析                                                │
│  • 执行计划                                                │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                    Executor                               │
│  • SequentialExecutor：单进程                              │
│  • LocalExecutor：多进程                                   │
│  • CeleryExecutor：分布式                                  │
│  • KubernetesExecutor：K8s                                 │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                    Metadata DB                            │
│              （PostgreSQL / MySQL）                        │
└────────────────────────────────────────────────────────────┘
```

```python
# Airflow DAG 示例
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'etl_pipeline',
    default_args=default_args,
    schedule_interval='0 2 * * *',
    catchup=False
) as dag:
    
    extract = BashOperator(
        task_id='extract_data',
        bash_command='python /scripts/extract.py'
    )
    
    transform = SparkSubmitOperator(
        task_id='transform_data',
        application='/scripts/transform.py',
        conn_id='spark_default'
    )
    
    load = PythonOperator(
        task_id='load_data',
        python_callable=load_to_dwh
    )
    
    extract >> transform >> load
```

#### DolphinScheduler（分布式调度系统）
```
DolphinScheduler 架构
┌────────────────────────────────────────────────────────────┐
│                    Master Server                          │
│  • 流程调度                                                │
│  • 任务分发                                                │
│  • 容错处理                                                │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                   Worker Server                           │
│  • 任务执行                                                │
│  • 资源管理                                                │
│  • 日志收集                                                │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                      数据库                                │
│              （PostgreSQL / MySQL）                        │
└────────────────────────────────────────────────────────────┘

特点：
├── 可视化 DAG 配置
├── 支持多种任务类型
├── 高可用设计
├── 多租户支持
└── 中文社区活跃
```

### 4.6 数据治理

```
数据治理体系
┌────────────────────────────────────────────────────────────┐
│                      数据治理框架                           │
├────────────────────────────────────────────────────────────┤
│                                                            │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │  元数据管理   │  │  数据质量    │  │  数据安全    │     │
│  │  • 技术元数据 │  │  • 完整性    │  │  • 权限控制  │     │
│  │  • 业务元数据 │  │  • 准确性    │  │  • 数据脱敏  │     │
│  │  • 血缘分析  │  │  • 一致性    │  │  • 审计日志  │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
│                                                            │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │  数据标准    │  │  数据生命周期 │  │  数据资产    │     │
│  │  • 命名规范  │  │  • 创建      │  │  • 资产目录  │     │
│  │  • 数据字典  │  │  • 存储      │  │  • 价值评估  │     │
│  │  • 编码标准  │  │  • 使用      │  │  • 资产服务  │     │
│  │  • 质量标准  │  │  • 归档      │  └──────────────┘     │
│  └──────────────┘  │  • 销毁      │                        │
│                    └──────────────┘                        │
└────────────────────────────────────────────────────────────┘
```

#### 元数据管理平台

| 平台 | 特点 | 适用场景 |
|------|------|----------|
| **Apache Atlas** | Hadoop生态原生、血缘分析强 | 大数据平台元数据管理 |
| **DataHub** | LinkedIn开源、现代化架构 | 企业级数据治理 |
| **Amundsen** | Lyft开源、数据发现平台 | 数据目录与发现 |
| **OpenMetadata** | 统一元数据平台 | 全栈元数据管理 |

```
Apache Atlas 架构
┌────────────────────────────────────────────────────────────┐
│                      Atlas Server                         │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │  元数据存储   │  │  血缘分析    │  │  分类管理    │     │
│  │  (JanusGraph)│  │  (Lineage)   │  │  (Classification)│  │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
└────────────────────────────────────────────────────────────┘
                           │
           ┌───────────────┼───────────────┐
           ▼               ▼               ▼
    ┌──────────────┐ ┌──────────────┐ ┌──────────────┐
    │   Hive       │ │   HBase      │ │   Kafka      │
    │   Hook       │ │   Hook       │ │   Hook       │
    └──────────────┘ └──────────────┘ └──────────────┘
```

#### 数据质量管理

| 工具 | 特点 | 适用场景 |
|------|------|----------|
| **Great Expectations** | Python生态、测试驱动 | 数据质量测试 |
| **Deequ** | Spark原生、规则引擎 | 大规模数据质量 |
| **DataMan** | 字节开源、数据质量平台 | 企业级数据质量 |
| **Qualitis** | 微众银行开源 | 数据质量管理 |

```python
# Great Expectations 示例
import great_expectations as gx

# 创建数据上下文
context = gx.get_context()

# 定义期望
expectation_suite = context.add_expectation_suite("user_data_quality")

# 添加数据质量规则
validator = context.get_validator(
    batch_request=batch_request,
    expectation_suite_name="user_data_quality"
)

validator.expect_column_to_exist("user_id")
validator.expect_column_values_to_not_be_null("user_id")
validator.expect_column_values_to_be_unique("user_id")
validator.expect_column_values_to_be_between("age", min_value=0, max_value=120)
validator.expect_column_values_to_match_regex("email", r"^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+$")

validator.save_expectation_suite()
```

#### 数据安全与权限管理

| 技术/平台 | 功能 | 特点 |
|-----------|------|------|
| **Apache Ranger** | 细粒度权限控制 | Hadoop生态安全框架 |
| **Apache Sentry** | 角色权限管理 | Hive/Impala权限 |
| **Kerberos** | 身份认证 | 分布式认证协议 |
| **Apache Knox** | 网关安全 | 边界安全代理 |

```
Apache Ranger 权限模型
┌────────────────────────────────────────────────────────────┐
│                    Ranger Admin                           │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │  策略管理    │  │  用户/组管理  │  │  审计日志    │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
└────────────────────────────────────────────────────────────┘
                           │
        ┌──────────────────┼──────────────────┐
        ▼                  ▼                  ▼
 ┌──────────────┐   ┌──────────────┐   ┌──────────────┐
 │ HDFS Plugin  │   │ Hive Plugin  │   │ Kafka Plugin │
 └──────────────┘   └──────────────┘   └──────────────┘

权限类型：
├── 数据库权限: CREATE, DROP, ALTER, SELECT, UPDATE
├── 表权限: SELECT, INSERT, UPDATE, DELETE
├── 列权限: SELECT, UPDATE (支持行级过滤、列脱敏)
└── 行级权限: 支持行过滤策略
```

#### 数据脱敏技术

```python
# 常见脱敏策略
脱敏类型:
├── 掩码脱敏
│   ├── 手机号: 138****1234
│   ├── 身份证: 110***********1234
│   └── 银行卡: 6222****1234
├── 替换脱敏
│   ├── 随机替换
│   └── 固定值替换
├── 加密脱敏
│   ├── 对称加密 (AES)
│   └── 非对称加密 (RSA)
└── 哈希脱敏
    ├── MD5
    └── SHA-256

# Spark SQL 脱敏示例
from pyspark.sql.functions import regexp_replace, concat, lit, substring

df.withColumn(
    "phone_masked",
    concat(lit("***"), substring("phone", -4, 4))
).withColumn(
    "email_masked",
    regexp_replace("email", r"(?<=.{2}).(?=@)", "*")
)
```

---

## Level 5: 专家阶段

> 目标：架构设计能力、性能调优、云原生技术、机器学习平台

### 5.1 架构设计与演进

#### 大数据平台架构演进

```
架构演进路线
┌─────────────────────────────────────────────────────────────────────────────┐
│                                                                             │
│  第一代: Hadoop生态          第二代: Lambda架构         第三代: Kappa架构   │
│  ┌──────────────┐           ┌──────────────┐           ┌──────────────┐   │
│  │  批处理为主   │           │  批流分离    │           │  流批一体    │   │
│  │  • MapReduce │           │  • 批处理层  │           │  • Flink     │   │
│  │  • Hive      │           │  • 加速层    │           │  • Kafka     │   │
│  │  • HDFS      │           │  • 服务层    │           │  • 数据湖    │   │
│  └──────────────┘           └──────────────┘           └──────────────┘   │
│                                                                             │
│  第四代: 湖仓一体            第五代: 云原生架构                              │
│  ┌──────────────┐           ┌──────────────┐                               │
│  │  Lakehouse   │           │  云原生服务   │                               │
│  │  • 数据湖    │           │  • 存算分离   │                               │
│  │  • 数据仓库  │           │  • Serverless │                               │
│  │  • ACID事务  │           │  • 弹性扩展   │                               │
│  └──────────────┘           └──────────────┘                               │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

#### Lambda vs Kappa 架构对比

| 特性 | Lambda架构 | Kappa架构 |
|------|-----------|-----------|
| **核心理念** | 批流分离，最终合并 | 流批一体，统一处理 |
| **数据通路** | 批处理层 + 速度层 | 单一流处理层 |
| **复杂度** | 高（维护两套代码） | 低（一套代码） |
| **延迟** | 批处理延迟高 | 实时性好 |
| **历史数据** | 批处理层重算 | 从Kafka重放 |
| **适用场景** | 复杂批处理、历史分析 | 实时分析、流处理 |
| **技术栈** | Hadoop + Spark Streaming + HBase | Flink + Kafka + 数据湖 |

```
Lambda 架构
┌────────────────────────────────────────────────────────────┐
│                      数据源                                │
└────────────────────────────────────────────────────────────┘
              │                           │
              ▼                           ▼
┌──────────────────────────┐   ┌──────────────────────────┐
│       批处理层           │   │       速度层             │
│  ┌──────────────────┐   │   │  ┌──────────────────┐   │
│  │  Master Dataset  │   │   │  │  Stream Processing│   │
│  │  (HDFS/S3)       │   │   │  │  (Spark Streaming)│   │
│  └──────────────────┘   │   │  └──────────────────┘   │
│  ┌──────────────────┐   │   │  ┌──────────────────┐   │
│  │  Batch Views     │   │   │  │  Real-time Views │   │
│  │  (Hive/Spark)    │   │   │  │  (Redis/HBase)   │   │
│  └──────────────────┘   │   │  └──────────────────┘   │
└──────────────────────────┘   └──────────────────────────┘
              │                           │
              └───────────┬───────────────┘
                          ▼
┌────────────────────────────────────────────────────────────┐
│                      服务层                                │
│  ┌──────────────────────────────────────────────────────┐ │
│  │              合并查询 (Batch + Real-time)             │ │
│  └──────────────────────────────────────────────────────┘ │
└────────────────────────────────────────────────────────────┘
```

```
Kappa 架构
┌────────────────────────────────────────────────────────────┐
│                      数据源                                │
└────────────────────────────────────────────────────────────┘
                          │
                          ▼
┌────────────────────────────────────────────────────────────┐
│                   消息队列 (Kafka)                         │
│  ┌──────────────────────────────────────────────────────┐ │
│  │         保留全量数据 (多天/多周)                       │ │
│  └──────────────────────────────────────────────────────┘ │
└────────────────────────────────────────────────────────────┘
                          │
                          ▼
┌────────────────────────────────────────────────────────────┐
│                 流处理引擎 (Flink)                         │
│  ┌──────────────────────────────────────────────────────┐ │
│  │  • 实时处理                                           │ │
│  │  • 历史重放 (从Kafka offset 0开始)                    │ │
│  │  • 状态管理                                           │ │
│  └──────────────────────────────────────────────────────┘ │
└────────────────────────────────────────────────────────────┘
                          │
                          ▼
┌────────────────────────────────────────────────────────────┐
│                   服务层 (OLAP)                            │
│  ┌──────────────────────────────────────────────────────┐ │
│  │         ClickHouse / Doris / StarRocks               │ │
│  └──────────────────────────────────────────────────────┘ │
└────────────────────────────────────────────────────────────┘
```

### 5.2 性能调优

#### Spark 性能调优

```scala
// Spark 调优参数
// 1. 内存调优
spark.executor.memory         // Executor内存
spark.executor.memoryOverhead // 堆外内存
spark.driver.memory           // Driver内存
spark.memory.fraction         // 执行内存占比
spark.memory.storageFraction  // 存储内存占比

// 2. 并行度调优
spark.default.parallelism     // 默认并行度
spark.sql.shuffle.partitions  // Shuffle分区数

// 3. 序列化调优
spark.serializer              // 序列化器 (Kryo)
spark.kryo.classesToRegister  // 注册类

// 4. Shuffle调优
spark.shuffle.compress        // Shuffle压缩
spark.shuffle.file.buffer     // Shuffle缓冲区
spark.reducer.maxSizeInFlight // Reduce拉取大小
```

```
Spark 内存模型
┌────────────────────────────────────────────────────────────┐
│                    Executor JVM Heap                       │
├────────────────────────────┬───────────────────────────────┤
│    Storage Memory          │       Execution Memory        │
│  (缓存RDD、广播变量)        │   (Shuffle、Join、排序)        │
│                            │                               │
│  spark.memory.storageFraction = 0.5                       │
├────────────────────────────┴───────────────────────────────┤
│                    User Memory                             │
│              (用户数据结构、自定义对象)                      │
├────────────────────────────────────────────────────────────┤
│                    Reserved Memory                         │
│                   (Spark内部对象)                           │
└────────────────────────────────────────────────────────────┘
```

```scala
// Spark SQL 性能优化技巧

// 1. 广播Join (小表广播)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10485760) // 10MB

// 2. 分区裁剪
df.filter($"partition_column" === "value")

// 3. 谓词下推
df.filter($"col" > 100).select("col1", "col2")

// 4. 列裁剪
df.select("col1", "col2", "col3")

// 5. 合并小文件
spark.conf.set("spark.sql.shuffle.partitions", 200)
df.repartition(200).write.parquet("output")

// 6. 缓存热数据
df.persist(StorageLevel.MEMORY_AND_DISK)
```

#### Flink 性能调优

```yaml
# Flink 配置调优

# 1. 内存配置
jobmanager.memory.process.size: 1600m
taskmanager.memory.process.size: 4096m
taskmanager.memory.task.heap.size: 2048m
taskmanager.memory.managed.fraction: 0.4

# 2. 并行度
parallelism.default: 4
taskmanager.numberOfTaskSlots: 4

# 3. Checkpoint调优
execution.checkpointing.interval: 60000
execution.checkpointing.timeout: 600000
execution.checkpointing.min-pause: 500
state.backend: rocksdb
state.checkpoints.dir: hdfs:///flink/checkpoints

# 4. 网络调优
taskmanager.network.memory.fraction: 0.1
taskmanager.network.memory.min: 64mb
taskmanager.network.memory.max: 1gb
```

```
Flink 内存模型
┌────────────────────────────────────────────────────────────┐
│              Total Process Memory                          │
├────────────────────────────────────────────────────────────┤
│  ┌──────────────────────────────────────────────────────┐ │
│  │              Total Flink Memory                      │ │
│  │  ┌────────────────────────────────────────────────┐ │ │
│  │  │          Framework Heap Memory                 │ │ │
│  │  └────────────────────────────────────────────────┘ │ │
│  │  ┌────────────────────────────────────────────────┐ │ │
│  │  │          Task Heap Memory                      │ │ │
│  │  └────────────────────────────────────────────────┘ │ │
│  │  ┌────────────────────────────────────────────────┐ │ │
│  │  │          Managed Memory (RocksDB/Sort)         │ │ │
│  │  └────────────────────────────────────────────────┘ │ │
│  │  ┌────────────────────────────────────────────────┐ │ │
│  │  │          Network Memory                        │ │ │
│  │  └────────────────────────────────────────────────┘ │ │
│  └──────────────────────────────────────────────────────┘ │
│  ┌──────────────────────────────────────────────────────┐ │
│  │          JVM Metaspace                              │ │
│  └──────────────────────────────────────────────────────┘ │
│  ┌──────────────────────────────────────────────────────┐ │
│  │          JVM Overhead                               │ │
│  └──────────────────────────────────────────────────────┘ │
└────────────────────────────────────────────────────────────┘
```

#### Kafka 性能调优

```properties
# Kafka Broker 调优

# 1. 网络和IO线程
num.network.threads=3
num.io.threads=8
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400

# 2. 日志配置
log.flush.interval.messages=10000
log.flush.interval.ms=1000
log.retention.hours=168
log.segment.bytes=1073741824

# 3. 副本配置
num.replica.fetchers=4
replica.fetch.max.bytes=1048576
replica.fetch.wait.max.ms=500

# 4. 内存配置
# JVM堆内存建议: 6-8GB
# -Xms6g -Xmx6g
```

```properties
# Kafka Producer 调优

# 1. 批量发送
batch.size=16384
linger.ms=5

# 2. 缓冲区
buffer.memory=33554432

# 3. 压缩
compression.type=lz4

# 4. 可靠性
acks=all
retries=3
max.in.flight.requests.per.connection=5
enable.idempotence=true
```

```properties
# Kafka Consumer 调优

# 1. 拉取配置
fetch.min.bytes=1
fetch.max.wait.ms=500
max.poll.records=500

# 2. 并行消费
# 增加分区数和消费者数

# 3. 心跳配置
session.timeout.ms=10000
heartbeat.interval.ms=3000
max.poll.interval.ms=300000
```

### 5.3 云原生大数据

#### 云原生技术栈

| 技术领域 | 开源工具 | 云服务 |
|----------|----------|--------|
| **容器编排** | Kubernetes | EKS, AKS, GKE, ACK |
| **数据湖** | Delta Lake, Iceberg, Hudi | S3, OSS, ADLS |
| **计算引擎** | Spark on K8s, Flink on K8s | EMR, Dataproc, HDInsight |
| **消息队列** | Kafka, Pulsar | MSK, Event Hubs |
| **数据库** | PostgreSQL, MySQL | RDS, Aurora, PolarDB |
| **OLAP** | ClickHouse, Doris | Redshift, BigQuery |
| **实时计算** | Flink, Spark Streaming | Kinesis, Dataflow |

#### Kubernetes 部署大数据组件

```yaml
# Spark on Kubernetes 示例
apiVersion: "sparkoperator.k8s.io/v1beta2"
kind: SparkApplication
metadata:
  name: spark-pi
  namespace: default
spec:
  type: Scala
  mode: cluster
  image: "spark:3.4.0"
  imagePullPolicy: Always
  mainClass: org.apache.spark.examples.SparkPi
  mainApplicationFile: "local:///opt/spark/examples/jars/spark-examples_2.12-3.4.0.jar"
  sparkVersion: "3.4.0"
  restartPolicy:
    type: OnFailure
    onFailureRetries: 3
  driver:
    cores: 1
    coreLimit: "1200m"
    memory: "512m"
    labels:
      version: 3.4.0
    serviceAccount: spark
  executor:
    cores: 2
    instances: 3
    memory: "2048m"
    labels:
      version: 3.4.0
```

```
云原生大数据架构
┌────────────────────────────────────────────────────────────┐
│                    Kubernetes 集群                         │
├────────────────────────────────────────────────────────────┤
│                                                            │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │ Spark Driver │  │ Flink JM     │  │ Airflow      │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
│                                                            │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │ Spark Exec   │  │ Flink TM     │  │ Kafka        │     │
│  │ (Pod 1..N)   │  │ (Pod 1..N)   │  │ (Broker 1..N)│     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
│                                                            │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │ Hive Metastore│ │ Trino        │  │ ClickHouse   │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
│                                                            │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                 对象存储 (S3/OSS/ADLS)                      │
│  ┌──────────────────────────────────────────────────────┐ │
│  │              数据湖 (Delta Lake / Iceberg)            │ │
│  └──────────────────────────────────────────────────────┘ │
└────────────────────────────────────────────────────────────┘
```

#### 存算分离架构

```
存算分离架构
┌────────────────────────────────────────────────────────────┐
│                     计算层 (弹性)                          │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │ Spark集群    │  │ Flink集群    │  │ Trino集群    │     │
│  │ (按需扩缩)   │  │ (按需扩缩)   │  │ (按需扩缩)   │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                     元数据层                               │
│  ┌──────────────────────────────────────────────────────┐ │
│  │              Hive Metastore / Glue Catalog            │ │
│  └──────────────────────────────────────────────────────┘ │
└────────────────────────────────────────────────────────────┘
                           │
                           ▼
┌────────────────────────────────────────────────────────────┐
│                     存储层 (低成本)                        │
│  ┌──────────────────────────────────────────────────────┐ │
│  │              对象存储 (S3/OSS/ADLS)                   │ │
│  │  ┌────────────────────────────────────────────────┐ │ │
│  │  │  数据湖格式 (Parquet + Delta Lake / Iceberg)   │ │ │
│  │  └────────────────────────────────────────────────┘ │ │
│  └──────────────────────────────────────────────────────┘ │
└────────────────────────────────────────────────────────────┘

优势：
├── 计算资源按需弹性扩展
├── 存储成本大幅降低
├── 多计算引擎共享同一数据
└── 运维复杂度降低
```

### 5.4 机器学习平台 (MLOps)

#### MLOps 技术栈

| 领域 | 工具/平台 | 功能 |
|------|-----------|------|
| **特征工程** | Feast, Feature Store | 特征存储与管理 |
| **实验跟踪** | MLflow, Weights & Biases | 实验记录与对比 |
| **模型训练** | Ray, Kubeflow | 分布式训练 |
| **模型服务** | TensorFlow Serving, Triton | 模型部署 |
| **模型监控** | Evidently, WhyLabs | 模型性能监控 |
| **流水线** | Kubeflow Pipelines, Airflow | ML工作流编排 |

```
MLOps 平台架构
┌────────────────────────────────────────────────────────────┐
│                    ML 平台层                               │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │ 实验管理     │  │ 模型注册     │  │ 模型服务     │     │
│  │ (MLflow)     │  │ (Registry)   │  │ (Serving)    │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
└────────────────────────────────────────────────────────────┘
                           │
┌────────────────────────────────────────────────────────────┐
│                    特征层                                  │
│  ┌──────────────────────────────────────────────────────┐ │
│  │              Feature Store (Feast)                    │ │
│  │  ┌──────────────────┐  ┌──────────────────┐          │ │
│  │  │  离线特征存储     │  │  在线特征存储     │          │ │
│  │  │  (HDFS/S3)       │  │  (Redis)          │          │ │
│  │  └──────────────────┘  └──────────────────┘          │ │
│  └──────────────────────────────────────────────────────┘ │
└────────────────────────────────────────────────────────────┘
                           │
┌────────────────────────────────────────────────────────────┐
│                    数据层                                  │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │ 数据湖       │  │ 数据仓库     │  │ 流数据       │     │
│  │ (Delta Lake) │  │ (Hive/Doris) │  │ (Kafka)      │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
└────────────────────────────────────────────────────────────┘
```

#### MLflow 示例

```python
import mlflow
import mlflow.sklearn
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score

# 设置实验
mlflow.set_experiment("customer_churn_prediction")

with mlflow.start_run():
    # 记录参数
    n_estimators = 100
    max_depth = 10
    mlflow.log_param("n_estimators", n_estimators)
    mlflow.log_param("max_depth", max_depth)
    
    # 训练模型
    model = RandomForestClassifier(
        n_estimators=n_estimators,
        max_depth=max_depth
    )
    model.fit(X_train, y_train)
    
    # 预测和评估
    predictions = model.predict(X_test)
    accuracy = accuracy_score(y_test, predictions)
    
    # 记录指标
    mlflow.log_metric("accuracy", accuracy)
    
    # 注册模型
    mlflow.sklearn.log_model(
        model, 
        "model",
        registered_model_name="churn_model_v1"
    )
```

#### 特征工程平台

```python
# Feast 特征定义
from feast import Entity, Feature, FeatureView, FileSource, ValueType

# 定义实体
customer = Entity(
    name="customer_id",
    value_type=ValueType.INT64,
    description="Customer ID"
)

# 定义数据源
customer_stats_source = FileSource(
    path="s3://features/customer_stats.parquet",
    event_timestamp_column="event_timestamp"
)

# 定义特征视图
customer_stats_fv = FeatureView(
    name="customer_stats",
    entities=["customer_id"],
    ttl=timedelta(days=7),
    features=[
        Feature(name="total_orders", dtype=ValueType.INT64),
        Feature(name="total_amount", dtype=ValueType.DOUBLE),
        Feature(name="avg_order_value", dtype=ValueType.DOUBLE),
        Feature(name="days_since_last_order", dtype=ValueType.INT64),
    ],
    online=True,
    batch_source=customer_stats_source,
)
```

### 5.5 运维监控

#### 监控体系

| 监控类型 | 工具 | 功能 |
|----------|------|------|
| **指标监控** | Prometheus + Grafana | 系统和应用指标 |
| **日志收集** | ELK Stack (Elasticsearch, Logstash, Kibana) | 日志聚合与分析 |
| **链路追踪** | Jaeger, Zipkin | 分布式追踪 |
| **告警管理** | AlertManager, PagerDuty | 告警通知与升级 |

```
监控架构
┌────────────────────────────────────────────────────────────┐
│                      应用层                                │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │ Spark/Flink  │  │ Kafka        │  │ Hive/Trino   │     │
│  │ Metrics      │  │ Metrics      │  │ Metrics      │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
└────────────────────────────────────────────────────────────┘
           │                    │                    │
           ▼                    ▼                    ▼
┌────────────────────────────────────────────────────────────┐
│                    数据采集层                              │
│  ┌──────────────────────────────────────────────────────┐ │
│  │              Prometheus (Pull模式)                    │ │
│  │  • 服务发现                                           │ │
│  │  • 指标抓取                                           │ │
│  │  • 数据存储                                           │ │
│  └──────────────────────────────────────────────────────┘ │
│  ┌──────────────────────────────────────────────────────┐ │
│  │              Filebeat/Fluentd (日志)                  │ │
│  └──────────────────────────────────────────────────────┘ │
└────────────────────────────────────────────────────────────┘
           │                    │
           ▼                    ▼
┌──────────────────────────┐   ┌──────────────────────────┐
│      Grafana             │   │      Elasticsearch       │
│  • 可视化面板            │   │  • 日志存储              │
│  • 告警规则              │   │  • 全文检索              │
└──────────────────────────┘   └──────────────────────────┘
           │                              │
           ▼                              ▼
┌──────────────────────────┐   ┌──────────────────────────┐
│     AlertManager         │   │        Kibana            │
│  • 告警路由              │   │  • 日志可视化            │
│  • 通知发送              │   │  • 日志分析              │
└──────────────────────────┘   └──────────────────────────┘
```

#### 关键监控指标

```
Spark 监控指标
├── 资源指标
│   ├── executor.CPU时间
│   ├── executor.内存使用
│   ├── executor.磁盘IO
│   └── executor.网络IO
├── 任务指标
│   ├── job.提交数
│   ├── job.完成数
│   ├── stage.失败数
│   └── task.重试数
└── Shuffle指标
    ├── shuffle.read.bytes
    ├── shuffle.write.bytes
    └── shuffle.spill.memory

Kafka 监控指标
├── Broker指标
│   ├── MessagesInPerSec
│   ├── BytesInPerSec
│   ├── BytesOutPerSec
│   └── UnderReplicatedPartitions
├── Producer指标
│   ├── record-send-rate
│   ├── record-error-rate
│   └── request-latency-avg
└── Consumer指标
    ├── records-consumed-rate
    ├── records-lag-max
    └── commit-rate

Flink 监控指标
├── Job指标
│   ├── numBytesIn
│   ├── numBytesOut
│   ├── numRecordsIn
│   └── numRecordsOut
├── Checkpoint指标
│   ├── checkpointDuration
│   ├── checkpointSize
│   └── lastCheckpointExternalPath
└── 背压指标
    └── backPressuredTimeMsPerSecond
```

#### Grafana 面板示例

```yaml
# Grafana Dashboard 配置示例
apiVersion: 1
providers:
  - name: 'Big Data Dashboards'
    orgId: 1
    folder: 'BigData'
    type: file
    options:
      path: /var/lib/grafana/dashboards

# 常用面板
dashboards:
  - name: Spark Overview
    panels:
      - title: "Active Executors"
        type: gauge
        targets:
          - expr: spark_executor_count{status="active"}
      - title: "Memory Usage"
        type: graph
        targets:
          - expr: spark_executor_memory_used_bytes
      - title: "Job Duration"
        type: heatmap
        targets:
          - expr: spark_job_duration_seconds_bucket

  - name: Kafka Cluster
    panels:
      - title: "Messages In/Out"
        type: graph
        targets:
          - expr: rate(kafka_server_brokertopicmetrics_messagesinpersec[5m])
      - title: "Consumer Lag"
        type: stat
        targets:
          - expr: kafka_consumer_group_lag
```

### 5.6 数据安全与合规

#### 安全架构

```
大数据安全架构
┌────────────────────────────────────────────────────────────┐
│                      安全层                                │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │ 身份认证     │  │ 访问控制     │  │ 数据加密     │     │
│  │ (Kerberos)   │  │ (Ranger)     │  │ (TLS/加密)   │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
└────────────────────────────────────────────────────────────┘
                           │
┌────────────────────────────────────────────────────────────┐
│                      审计层                                │
│  ┌──────────────────────────────────────────────────────┐ │
│  │              审计日志 (Audit Log)                     │ │
│  │  • 访问记录                                           │ │
│  │  • 操作记录                                           │ │
│  │  • 变更记录                                           │ │
│  └──────────────────────────────────────────────────────┘ │
└────────────────────────────────────────────────────────────┘
                           │
┌────────────────────────────────────────────────────────────┐
│                      合规层                                │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │ 数据分类     │  │ 保留策略     │  │ 合规报告     │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
└────────────────────────────────────────────────────────────┘
```

#### 合规要求

| 合规标准 | 适用场景 | 关键要求 |
|----------|----------|----------|
| **GDPR** | 欧盟用户数据 | 数据主体权利、数据可携性 |
| **CCPA** | 加州用户数据 | 消费者隐私权、数据删除 |
| **等保2.0** | 中国信息系统 | 安全等级保护、安全审计 |
| **SOX** | 上市公司财务数据 | 数据完整性、审计追踪 |
| **HIPAA** | 医疗健康数据 | 数据保护、访问控制 |

---

## 学习资源

### 官方文档
- [Apache Hadoop](https://hadoop.apache.org/docs/)
- [Apache Spark](https://spark.apache.org/docs/latest/)
- [Apache Flink](https://flink.apache.org/docs/stable/)
- [Apache Kafka](https://kafka.apache.org/documentation/)
- [Delta Lake](https://docs.delta.io/)

### 推荐书籍
- 《大数据之路：阿里巴巴大数据实践》
- 《Spark 快速大数据分析》
- 《Flink 基础教程》
- 《数据密集型应用系统设计》
- 《Hadoop 权威指南》

### 在线课程
- Coursera: Big Data Specialization
- edX: Data Engineering Courses
- 极客时间: 大数据相关课程

### 社区资源
- Apache 邮件列表
- Stack Overflow
- GitHub 开源项目
- 技术博客与公众号

---

## 实践项目

### 入门项目
1. **日志分析系统**: 使用 Python 分析 Nginx 日志
2. **数据采集管道**: Flume + Kafka + HDFS
3. **Hive 数仓搭建**: 设计 ODS/DWD/DWS 分层

### 进阶项目
1. **实时大屏**: Kafka + Flink + Redis + WebSocket
2. **用户画像系统**: Spark + HBase + Elasticsearch
3. **推荐系统特征工程**: Spark + Feature Store

### 高级项目
1. **数据湖平台**: Delta Lake + Spark + Trino
2. **实时数仓**: Flink CDC + Doris/StarRocks
3. **MLOps 平台**: MLflow + Kubeflow + Kubernetes

---

> 持续更新中... 欢迎贡献内容！