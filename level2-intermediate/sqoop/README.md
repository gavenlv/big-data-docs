# Sqoop 数据迁移 - 从零基础到专家

## 目录

- [第一章：Sqoop 概述](#第一章sqoop-概述)
- [第二章：Sqoop 安装与配置](#第二章sqoop-安装与配置)
- [第三章：数据导入（Import）](#第三章数据导入import)
- [第四章：数据导出（Export）](#第四章数据导出export)
- [第五章：Job 管理](#第五章job-管理)
- [第六章：高级特性](#第六章高级特性)
- [第七章：与其他组件集成](#第七章与其他组件集成)
- [第八章：最佳实践](#第八章最佳实践)

---

## 第一章：Sqoop 概述

### 1.1 什么是 Sqoop？

Apache Sqoop 是一个用于在 Hadoop 和关系型数据库之间传输数据的工具。它可以将数据从关系型数据库（如 MySQL、Oracle）导入到 Hadoop（HDFS、Hive、HBase），也可以将数据从 Hadoop 导出到关系型数据库。

```
Sqoop 定位
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                    Sqoop 核心能力                      │    │
│  ├─────────────────────────────────────────────────────┤    │
│  │                                                     │    │
│  │  ┌──────────┐              ┌──────────┐          │    │
│  │  │  RDBMS   │  ◄─────────► │  Hadoop  │          │    │
│  │  │          │              │          │          │    │
│  │  │ MySQL    │              │  HDFS    │          │    │
│  │  │ Oracle   │              │  Hive    │          │    │
│  │  │ PostgreSQL│             │  HBase   │          │    │
│  │  └──────────┘              └──────────┘          │    │
│  │                                                     │    │
│  │  特点：高效 | 可靠 | 易用 | 可扩展                 │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.2 Sqoop 架构

```
Sqoop 架构图
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                  Sqoop Client                         │    │
│  │  • 命令行接口                                         │    │
│  │  • 解析命令参数                                       │    │
│  │  • 生成 MapReduce 任务                               │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                   │
│                         ▼                                   │
│  ┌─────────────────────────────────────────────────────┐    │
│  │              MapReduce Job                          │    │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐        │    │
│  │  │  Map 1   │  │  Map 2   │  │  Map N   │        │    │
│  │  │          │  │          │  │          │        │    │
│  │  │ 并行读取 │  │ 并行读取 │  │ 并行读取 │        │    │
│  │  │ 数据库   │  │ 数据库   │  │ 数据库   │        │    │
│  │  └──────────┘  └──────────┘  └──────────┘        │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                   │
│            ┌────────────┼────────────┐                      │
│            ▼            ▼            ▼                       │
│  ┌──────────┐    ┌──────────┐    ┌──────────┐            │
│  │  MySQL   │    │  Oracle  │    │  HDFS    │            │
│  │  PostgreSQL│   │  SQL Server│   │  Hive    │            │
│  └──────────┘    └──────────┘    └──────────┘            │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.3 Sqoop 核心特性

```
Sqoop 核心特性
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 并行处理                                                │
│     - 使用 MapReduce 并行导入/导出                         │
│     - 自动分区，提高传输效率                               │
│                                                             │
│  2. 自动类型转换                                            │
│     - SQL 类型与 Java/Hive 类型自动映射                    │
│     - 支持自定义类型映射                                   │
│                                                             │
│  3. 增量导入                                                │
│     - 支持基于时间戳的增量导入                             │
│     - 支持基于自增 ID 的增量导入                           │
│                                                             │
│  4. 与 Hive/HBase 集成                                      │
│     - 直接导入到 Hive 表                                   │
│     - 直接导入到 HBase                                     │
│                                                             │
│  5. 压缩支持                                                │
│     - 支持多种压缩格式                                     │
│     - 减少存储空间和网络传输                               │
│                                                             │
│  6. 作业管理                                                │
│     - 支持保存和复用导入/导出作业                          │
│     - 支持定时执行                                         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第二章：Sqoop 安装与配置

### 2.1 安装 Sqoop

```bash
# 1. 下载 Sqoop
wget https://downloads.apache.org/sqoop/1.4.7/sqoop-1.4.7.bin__hadoop-2.6.0.tar.gz
tar -xzf sqoop-1.4.7.bin__hadoop-2.6.0.tar.gz -C /usr/local/
ln -s /usr/local/sqoop-1.4.7.bin__hadoop-2.6.0 /usr/local/sqoop

# 2. 配置环境变量
cat >> ~/.bashrc << 'EOF'
export SQOOP_HOME=/usr/local/sqoop
export PATH=$PATH:$SQOOP_HOME/bin
EOF
source ~/.bashrc

# 3. 验证安装
sqoop version

# 4. 下载数据库驱动
# MySQL
wget https://dev.mysql.com/get/Downloads/Connector-J/mysql-connector-java-8.0.33.tar.gz
tar -xzf mysql-connector-java-8.0.33.tar.gz
cp mysql-connector-java-8.0.33/mysql-connector-java-8.0.33.jar $SQOOP_HOME/lib/

# PostgreSQL
wget https://jdbc.postgresql.org/download/postgresql-42.6.0.jar
cp postgresql-42.6.0.jar $SQOOP_HOME/lib/

# Oracle（需手动下载）
cp ojdbc8.jar $SQOOP_HOME/lib/
```

### 2.2 配置 Sqoop

```bash
# 配置 sqoop-env.sh
cat > $SQOOP_HOME/conf/sqoop-env.sh << 'EOF'
# Hadoop 配置
export HADOOP_COMMON_HOME=/usr/local/hadoop
export HADOOP_MAPRED_HOME=/usr/local/hadoop

# Hive 配置（可选）
export HIVE_HOME=/usr/local/hive

# HBase 配置（可选）
export HBASE_HOME=/usr/local/hbase
EOF

# 配置日志
mkdir -p /var/log/sqoop
```

---

## 第三章：数据导入（Import）

### 3.1 基础导入

```bash
# 基础导入命令
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table users \
  --target-dir /user/sqoop/users \
  --m 4

# 参数说明
--connect: JDBC 连接字符串
--username: 数据库用户名
--password: 数据库密码
--table: 要导入的表名
--target-dir: HDFS 目标目录
--m: Map 任务数（并行度）
```

### 3.2 导入到 HDFS

```bash
# 指定分隔符
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table orders \
  --target-dir /user/sqoop/orders \
  --fields-terminated-by '\t' \
  --lines-terminated-by '\n' \
  --m 4

# 指定文件格式
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table products \
  --target-dir /user/sqoop/products \
  --as-parquetfile \
  --m 4

# 支持格式：--as-textfile（默认）、--as-parquetfile、--as-avrodatafile、--as-sequencefile
```

### 3.3 导入到 Hive

```bash
# 直接导入到 Hive 表
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table users \
  --hive-import \
  --hive-database ecommerce \
  --hive-table users \
  --hive-overwrite \
  --m 4

# 创建 Hive 分区表
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --query "SELECT * FROM orders WHERE order_date = '2024-01-01' AND \$CONDITIONS" \
  --hive-import \
  --hive-database ecommerce \
  --hive-table orders_partitioned \
  --hive-partition-key dt \
  --hive-partition-value '2024-01-01' \
  --target-dir /user/sqoop/orders_temp \
  --m 4
```

### 3.4 导入到 HBase

```bash
# 导入到 HBase
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table users \
  --hbase-table users \
  --column-family info \
  --hbase-row-key user_id \
  --m 4

# 指定 HBase 列映射
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table products \
  --hbase-table products \
  --column-family cf1 \
  --hbase-create-table \
  --m 4
```

### 3.5 增量导入

```bash
# 基于自增 ID 的增量导入
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table orders \
  --target-dir /user/sqoop/orders \
  --incremental append \
  --check-column order_id \
  --last-value 10000 \
  --m 4

# 基于时间戳的增量导入
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table orders \
  --target-dir /user/sqoop/orders \
  --incremental lastmodified \
  --check-column update_time \
  --last-value "2024-01-01 00:00:00" \
  --append \
  --m 4
```

### 3.6 使用 SQL 查询导入

```bash
# 使用自定义 SQL 查询
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --query "SELECT u.user_id, u.username, o.order_id, o.amount 
           FROM users u 
           JOIN orders o ON u.user_id = o.user_id 
           WHERE \$CONDITIONS" \
  --target-dir /user/sqoop/user_orders \
  --split-by u.user_id \
  --m 4

# 注意：
# 1. SQL 查询必须包含 $CONDITIONS 占位符
# 2. 使用 --split-by 指定分区字段
# 3. 如果只有一个 Map 任务，可以省略 $CONDITIONS
```

---

## 第四章：数据导出（Export）

### 4.1 基础导出

```bash
# 从 HDFS 导出到 MySQL
sqoop export \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table users_export \
  --export-dir /user/sqoop/users \
  --m 4

# 参数说明
--export-dir: HDFS 源目录
--table: 目标数据库表名
```

### 4.2 导出配置

```bash
# 指定分隔符
sqoop export \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table orders_export \
  --export-dir /user/sqoop/orders \
  --input-fields-terminated-by '\t' \
  --input-lines-terminated-by '\n' \
  --m 4

# 更新模式导出
sqoop export \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table users_export \
  --export-dir /user/sqoop/users_update \
  --update-key user_id \
  --update-mode allowinsert \
  --m 4

# 更新模式：
# updateonly - 只更新已有记录
# allowinsert - 更新或插入新记录
```

### 4.3 批量导出

```bash
# 使用批量插入提高性能
sqoop export \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table products_export \
  --export-dir /user/sqoop/products \
  --batch \
  --m 4

# 指定批处理大小
sqoop export \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table orders_export \
  --export-dir /user/sqoop/orders \
  --batch \
  --batch-size 1000 \
  --m 4
```

---

## 第五章：Job 管理

### 5.1 创建 Job

```bash
# 创建导入 Job
sqoop job --create import_users \
  -- import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table users \
  --target-dir /user/sqoop/users \
  --incremental append \
  --check-column user_id \
  --last-value 0 \
  --m 4

# 创建导出 Job
sqoop job --create export_orders \
  -- export \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table orders_export \
  --export-dir /user/sqoop/orders \
  --m 4
```

### 5.2 管理 Job

```bash
# 列出所有 Job
sqoop job --list

# 查看 Job 详情
sqoop job --show import_users

# 执行 Job
sqoop job --exec import_users

# 删除 Job
sqoop job --delete import_users

# 执行 Job（使用保存的密码）
sqoop job --exec import_users -- --password-file hdfs://user/sqoop/password.txt
```

### 5.3 密码安全

```bash
# 使用密码文件
# 1. 创建密码文件
echo -n "password" > password.txt
hdfs dfs -put password.txt /user/sqoop/
hdfs dfs -chmod 400 /user/sqoop/password.txt

# 2. 使用密码文件
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password-file hdfs://user/sqoop/password.txt \
  --table users \
  --target-dir /user/sqoop/users \
  --m 4
```

---

## 第六章：高级特性

### 6.1 压缩

```bash
# 导入时启用压缩
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table large_table \
  --target-dir /user/sqoop/large_table \
  --compress \
  --compression-codec org.apache.hadoop.io.compress.SnappyCodec \
  --m 4

# 常用压缩格式
# org.apache.hadoop.io.compress.GzipCodec
# org.apache.hadoop.io.compress.SnappyCodec
# org.apache.hadoop.io.compress.Lz4Codec
```

### 6.2 类型映射

```bash
# 自定义类型映射
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table users \
  --target-dir /user/sqoop/users \
  --map-column-java id=Long,created_at=String \
  --m 4

# Hive 类型映射
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table users \
  --hive-import \
  --map-column-hive id=BIGINT,created_at=TIMESTAMP \
  --m 4
```

### 6.3 空值处理

```bash
# 指定空值字符串
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table users \
  --target-dir /user/sqoop/users \
  --null-string '\\N' \
  --null-non-string '\\N' \
  --m 4

# 导出时处理空值
sqoop export \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table users_export \
  --export-dir /user/sqoop/users \
  --input-null-string '\\N' \
  --input-null-non-string '\\N' \
  --m 4
```

### 6.4 边界查询

```bash
# 自定义边界查询
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table orders \
  --target-dir /user/sqoop/orders \
  --boundary-query "SELECT MIN(order_id), MAX(order_id) FROM orders WHERE order_date > '2024-01-01'" \
  --m 4
```

---

## 第七章：与其他组件集成

### 7.1 与 Hive 集成

```bash
# 导入并创建 Hive 表
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table users \
  --hive-import \
  --hive-table users \
  --hive-overwrite \
  --hive-drop-import-delims \
  --hive-delims-replacement ' ' \
  --m 4

# 导入到 Hive 分区表
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --query "SELECT * FROM orders WHERE dt = '2024-01-01' AND \$CONDITIONS" \
  --hive-import \
  --hive-table orders_partitioned \
  --hive-partition-key dt \
  --hive-partition-value '2024-01-01' \
  --target-dir /tmp/orders_20240101 \
  --m 4
```

### 7.2 与 HBase 集成

```bash
# 导入到 HBase
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table users \
  --hbase-table users \
  --column-family info \
  --hbase-row-key user_id \
  --hbase-create-table \
  --m 4

# 指定列映射
sqoop import \
  --connect jdbc:mysql://localhost:3306/mydb \
  --username root \
  --password password \
  --table products \
  --hbase-table products \
  --column-family cf1 \
  --hbase-row-key product_id \
  --hbase-bulkload \
  --m 4
```

### 7.3 与 Oozie 集成

```xml
<!-- workflow.xml -->
<workflow-app xmlns="uri:oozie:workflow:0.5" name="sqoop-workflow">
    <start to="sqoop-import"/>
    
    <action name="sqoop-import">
        <sqoop xmlns="uri:oozie:sqoop-action:0.4">
            <job-tracker>${jobTracker}</job-tracker>
            <name-node>${nameNode}</name-node>
            <command>import --connect jdbc:mysql://localhost:3306/mydb --username root --password password --table users --target-dir /user/sqoop/users --m 4</command>
        </sqoop>
        <ok to="end"/>
        <error to="fail"/>
    </action>
    
    <kill name="fail">
        <message>Sqoop action failed</message>
    </kill>
    
    <end name="end"/>
</workflow-app>
```

---

## 第八章：最佳实践

### 8.1 性能优化

```bash
# 1. 增加并行度
sqoop import ... --m 10

# 2. 使用批量模式
sqoop export ... --batch --batch-size 1000

# 3. 启用压缩
sqoop import ... --compress --compression-codec org.apache.hadoop.io.compress.SnappyCodec

# 4. 合理选择 split-by 字段
sqoop import ... --split-by id

# 5. 使用 direct 模式（MySQL 专用）
sqoop import ... --direct

# 6. 调整 fetch size
sqoop import ... --fetch-size 10000
```

### 8.2 常见问题

```bash
# 1. 连接超时
# 增加连接超时时间
sqoop import ... --connection-param-file connection.properties

# connection.properties
connectTimeout=60000
socketTimeout=60000

# 2. 内存不足
# 增加 Map 任务内存
export HADOOP_CLIENT_OPTS="-Xmx2048m"

# 3. 数据倾斜
# 使用 --split-by 均匀分布的字段
sqoop import ... --split-by uniform_id

# 4. 特殊字符处理
sqoop import ... --hive-drop-import-delims --hive-delims-replacement ' '
```

### 8.3 Sqoop 2

```
Sqoop 1 vs Sqoop 2
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  Sqoop 1                                                    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 命令行工具                                         │    │
│  │  • 直接使用 MapReduce                                │    │
│  │  • 成熟稳定                                          │    │
│  │  • 社区支持好                                        │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Sqoop 2                                                    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • Client-Server 架构                                │    │
│  │  • REST API                                          │    │
│  │  • 安全性更好                                        │    │
│  │  • 开发维护较少                                      │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  建议：生产环境使用 Sqoop 1                                 │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 8.4 Sqoop 学习路径

```
Sqoop 学习路径
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  初级 (1周)                                                  │
│  ├── Sqoop 基础概念                                         │
│  ├── 安装与配置                                             │
│  ├── 基础导入导出                                           │
│  └── 常用命令                                               │
│                                                             │
│  中级 (1-2周)                                                │
│  ├── 增量导入                                               │
│  ├── Hive/HBase 集成                                        │
│  ├── SQL 查询导入                                           │
│  └── Job 管理                                               │
│                                                             │
│  高级 (2-3周)                                                │
│  ├── 性能优化                                               │
│  ├── 高级特性                                               │
│  ├── 与其他组件集成                                         │
│  └── 生产环境实践                                           │
│                                                             │
│  专家 (持续学习)                                             │
│  ├── 源码分析                                               │
│  ├── 大规模数据迁移                                         │
│  ├── 企业级架构设计                                         │
│  └── Sqoop 替代方案（DataX、SeaTunnel）                     │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
