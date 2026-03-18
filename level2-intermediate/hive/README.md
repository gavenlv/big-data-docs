# Hive 数据仓库 - 从零基础到专家

## 目录

- [第一章：Hive 概述](#第一章hive-概述)
- [第二章：Hive 安装与配置](#第二章hive-安装与配置)
- [第三章：Hive 数据类型与表](#第三章hive-数据类型与表)
- [第四章：HiveQL 查询语言](#第四章hiveql-查询语言)
- [第五章：Hive 存储格式与压缩](#第五章hive-存储格式与压缩)
- [第六章：Hive 高级特性](#第六章hive-高级特性)
- [第七章：Hive 性能优化](#第七章hive-性能优化)
- [第八章：Hive 调优与问题排查](#第八章hive-调优与问题排查)
- [第九章：Hive 与其他组件集成](#第九章hive-与其他组件集成)
- [第十章：Hive 最佳实践](#第十章hive-最佳实践)

---

## 第一章：Hive 概述

### 1.1 什么是 Hive？

Hive 是 Apache 基金会下的一个数据仓库基础设施，提供 SQL 查询能力，能够对存储在 HDFS 或 HBase 中的大规模数据进行查询和分析。

```
Hive 定位
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                    Hive 数据仓库                      │    │
│  ├─────────────────────────────────────────────────────┤    │
│  │                                                     │    │
│  │  ┌─────────┐  ┌─────────┐  ┌─────────┐          │    │
│  │  │  SQL    │  │   ETL   │  │ 数据分析 │          │    │
│  │  │ 查询接口 │  │ 工具    │  │         │          │    │
│  │  └─────────┘  └─────────┘  └─────────┘          │    │
│  │                                                     │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                    │
│                         ▼                                    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │              底层存储                                │    │
│  │         HDFS / HBase / 对象存储                     │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.2 Hive 架构

```
Hive 架构图
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│                      用户接口层                              │
│  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐      │
│  │  CLI   │  │  Web UI │  │  JDBC   │  │  Thrift │      │
│  │ 命令行  │  │  Web界面 │  │ JDBC驱动 │  │ 服务接口│      │
│  └─────────┘  └─────────┘  └─────────┘  └─────────┘      │
│                                                             │
│                         │                                    │
│                         ▼                                    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │              服务层 (Services)                        │    │
│  │  ┌─────────────────────────────────────────────┐   │    │
│  │  │  • Driver (驱动程序)                          │   │    │
│  │  │  • Query Compiler (查询编译器)               │   │    │
│  │  │  • Query Optimizer (查询优化器)              │   │    │
│  │  │  • Execution Engine (执行引擎)               │   │    │
│  │  └─────────────────────────────────────────────┘   │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                    │
│                         ▼                                    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │              核心库 (Core Libraries)                  │    │
│  │  ┌────────────┐  ┌────────────┐  ┌────────────┐   │    │
│  │  │  MetaStore │  │   UDF/UDTF │  │  SerDe     │   │    │
│  │  │ (元数据)   │  │ (函数库)   │  │ (序列化)   │   │    │
│  │  └────────────┘  └────────────┘  └────────────┘   │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                    │
│                         ▼                                    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │              存储与计算层                            │    │
│  │         HDFS / MapReduce / Tez / Spark              │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.3 Hive 工作流程

```
Hive 查询流程
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. SQL 提交                                               │
│     ┌──────────┐                                           │
│     │  用户提交 │ ──── SELECT * FROM table                 │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  2. 解析与验证                                              │
│     ┌──────────┐                                           │
│     │  Driver  │ ──── 解析 SQL，生成 AST                   │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  3. 查询计划生成                                           │
│     ┌──────────┐                                           │
│     │Compiler │ ──── 生成逻辑计划                         │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  4. 查询优化                                               │
│     ┌──────────┐                                           │
│     │ Optimizer│ ──── 优化执行计划                        │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  5. 执行计划                                                │
│     ┌──────────┐                                           │
│     │ Execution│ ──── 转换为 MapReduce/Tez/Spark 任务    │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  6. 任务执行                                                │
│     ┌──────────────────────────────────────────┐           │
│     │  MapReduce / Tez / Spark                  │           │
│     │  ┌─────┐  ┌─────┐  ┌─────┐  ┌─────┐      │           │
│     │  │Map1 │  │Map2 │  │Reduce│  │Reduce│     │           │
│     │  └─────┘  └─────┘  └─────┘  └─────┘      │           │
│     └──────────────────────────────────────────┘           │
│            │                                                │
│            ▼                                                │
│  7. 结果返回                                                │
│     ┌──────────┐                                           │
│     │ 返回结果 │                                           │
│     └──────────┘                                           │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.4 Hive 版本与特性

| 版本 | 发布年份 | 新特性 |
|------|----------|--------|
| Hive 1.x | 2015-2016 | 谓词下推、Cost-Based Optimizer |
| Hive 2.x | 2016-2017 | LLAP 内存缓存、ACID 支持 |
| Hive 3.x | 2018+ | 物化视图、ACID 2.0、Tez 优化 |
| Hive 4.x | 2023+ | 现代化查询引擎、云原生支持 |

---

## 第二章：Hive 安装与配置

### 2.1 环境要求

```
硬件与软件要求
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  软件要求                                                   │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • Java 8 或更高版本                                │    │
│  │  • Hadoop 2.x 或更高版本                           │    │
│  │  • Hive 2.x 或 3.x                                 │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  硬件建议                                                   │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • Master: 8核 CPU, 16GB 内存                      │    │
│  │  • Worker: 8核 CPU, 16GB 内存                      │    │
│  │  • 磁盘空间根据数据量决定                           │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.2 Hive 安装

```bash
# 1. 下载 Hive
wget https://downloads.apache.org/hive/hive-3.1.3/apache-hive-3.1.3-bin.tar.gz
tar -xzf apache-hive-3.1.3-bin.tar.gz -C /usr/local/
ln -s /usr/local/apache-hive-3.1.3-bin /usr/local/hive

# 2. 配置环境变量
export HIVE_HOME=/usr/local/hive
export PATH=$HIVE_HOME/bin:$PATH

# 3. 配置 Hadoop 路径
export HADOOP_HOME=/usr/local/hadoop

# 4. 创建 HDFS 目录
hdfs dfs -mkdir -p /user/hive/warehouse
hdfs dfs -mkdir -p /tmp/hive

# 5. 设置权限
hdfs dfs -chmod -R 777 /user/hive/warehouse
hdfs dfs -chmod -R 777 /tmp/hive
```

### 2.3 Hive 配置

```xml
<!-- hive-site.xml -->
<configuration>
    <!-- Metastore 配置 -->
    <property>
        <name>javax.jdo.option.ConnectionURL</name>
        <value>jdbc:mysql://localhost:3306/hive_metastore?createDatabaseIfNotExist=true</value>
    </property>
    <property>
        <name>javax.jdo.option.ConnectionDriverName</name>
        <value>com.mysql.cj.jdbc.Driver</value>
    </property>
    <property>
        <name>javax.jdo.option.ConnectionUserName</name>
        <value>hive</value>
    </property>
    <property>
        <name>javax.jdo.option.ConnectionPassword</name>
        <value>hive_password</value>
    </property>
    
    <!-- HDFS 存储路径 -->
    <property>
        <name>hive.metastore.warehouse.dir</name>
        <value>/user/hive/warehouse</value>
    </property>
    
    <!-- 临时目录 -->
    <property>
        <name>hive.exec.scratchdir</name>
        <value>/tmp/hive</value>
    </property>
    
    <!-- 执行引擎 -->
    <property>
        <name>hive.execution.engine</name>
        <value>tez</value>
    </property>
    
    <!-- 本地模式 -->
    <property>
        <name>hive.exec.mode.local.auto</name>
        <value>true</value>
    </property>
    
    <!-- 并发控制 -->
    <property>
        <name>hive.lock.manager</name>
        <value>org.apache.hadoop.hive.ql.lockmgr.zookeeper.ZooKeeperLockManager</value>
    </property>
</configuration>
```

### 2.4 Hive 服务启动

```bash
# 1. 初始化 Metastore 数据库
schematool -dbType mysql -initSchema

# 2. 启动 Metastore 服务
hive --service metastore

# 3. 启动 HiveServer2（支持 JDBC/ODBC）
hive --service hiveserver2

# 4. 使用 CLI
hive

# 5. 使用 Beeline（推荐）
beeline -u jdbc:hive2://localhost:10000
```

---

## 第三章：Hive 数据类型与表

### 3.1 数据类型

```sql
-- 数值类型
TINYINT      -- 1字节整数 (-128 ~ 127)
SMALLINT     -- 2字节整数 (-32768 ~ 32767)
INT          -- 4字节整数
BIGINT       -- 8字节整数
FLOAT        -- 4字节浮点
DOUBLE       -- 8字节浮点
DECIMAL(10,2) -- 精确数值

-- 字符串类型
STRING       -- 字符串
VARCHAR(255) -- 可变长度字符串
CHAR(10)     -- 固定长度字符串

-- 日期时间类型
TIMESTAMP    -- 时间戳
DATE         -- 日期
STRING       -- 字符串格式日期 '2024-01-01'

-- 复杂类型
ARRAY<type>          -- 数组类型
MAP<key_type,value_type>  -- 映射类型
STRUCT<name1:type1,name2:type2>  -- 结构体类型

-- 示例
CREATE TABLE complex_types (
    id INT,
    name STRING,
    scores ARRAY<INT>,
    info MAP<STRING, STRING>,
    person STRUCT<name:STRING, age:INT>
);

-- 插入数据
INSERT INTO complex_types VALUES
(1, '张三', ARRAY[80, 90, 85], MAP('gender','male','city','Beijing'),
 STRUCT('ZhangSan', 25));
```

### 3.2 创建表

```sql
-- 创建内部表（管理表）
CREATE TABLE employees (
    id INT,
    name STRING,
    salary DECIMAL(10,2),
    department STRING,
    hire_date DATE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/hive/warehouse/employees';

-- 创建外部表
CREATE EXTERNAL TABLE external_employees (
    id INT,
    name STRING,
    salary DECIMAL(10,2),
    department STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
LOCATION '/data/external/employees';

-- 创建分区表
CREATE TABLE employees_partitioned (
    id INT,
    name STRING,
    salary DECIMAL(10,2)
)
PARTITIONED BY (year STRING, month STRING)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ',';

-- 动态分区
INSERT INTO TABLE employees_partitioned
PARTITION (year, month)
SELECT id, name, salary, year, month
FROM source_table;

-- 创建分桶表
CREATE TABLE employees_bucketed (
    id INT,
    name STRING,
    salary DECIMAL(10,2),
    department STRING
)
CLUSTERED BY (department) INTO 4 BUCKETS
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ',';

-- 创建视图
CREATE VIEW department_stats AS
SELECT department, COUNT(*) as count, AVG(salary) as avg_salary
FROM employees
GROUP BY department;

-- 创建物化视图
CREATE MATERIALIZED VIEW monthly_sales AS
SELECT department, MONTH(hire_date) as month, COUNT(*) as count
FROM employees
GROUP BY department, MONTH(hire_date);
```

### 3.3 表操作

```sql
-- 查看表结构
DESCRIBE employees;
DESC EXTENDED employees;
DESCRIBE FORMATTED employees;

-- 查看所有表
SHOW TABLES;
SHOW TABLES 'emp*';

-- 分区操作
SHOW PARTITIONS employees_partitioned;
ALTER TABLE employees_partitioned ADD PARTITION (year='2024', month='01');
ALTER TABLE employees_partitioned DROP PARTITION (year='2024');

-- 修改表
ALTER TABLE employees RENAME TO staff;
ALTER TABLE employees ADD COLUMNS (bonus DECIMAL(10,2));
ALTER TABLE employees CHANGE name employee_name STRING;
ALTER TABLE employees REPLACE COLUMNS (id INT, name STRING);

-- 表属性
ALTER TABLE employees SET TBLPROPERTIES ('comment'='员工信息表');
ALTER TABLE employees SET SERDEPROPERTIES ('field.delim'=',');

-- 表存储属性
ALTER TABLE employees SET FILEFORMAT ORC;
ALTER TABLE employees SET LOCATION '/new/path';

-- 删除表
DROP TABLE employees;
DROP TABLE IF EXISTS employees;

-- 清空表
TRUNCATE TABLE employees;
```

---

## 第四章：HiveQL 查询语言

### 4.1 基础查询

```sql
-- 基础 SELECT
SELECT * FROM employees;
SELECT id, name, salary FROM employees;
SELECT id AS employee_id, name AS employee_name FROM employees;

-- 条件查询
SELECT * FROM employees WHERE salary > 5000;
SELECT * FROM employees WHERE department = 'IT' AND salary > 8000;
SELECT * FROM employees WHERE name LIKE '张%';
SELECT * FROM employees WHERE department IN ('IT', 'HR');

-- 去重
SELECT DISTINCT department FROM employees;

-- 排序
SELECT * FROM employees ORDER BY salary DESC;
SELECT * FROM employees ORDER BY department ASC, salary DESC;

-- 限制
SELECT * FROM employees LIMIT 10;
SELECT * FROM employees LIMIT 5, 10;

-- 别名
SELECT 
    id AS employee_id,
    name AS employee_name,
    salary * 12 AS annual_salary
FROM employees;
```

### 4.2 聚合查询

```sql
-- 聚合函数
SELECT COUNT(*) FROM employees;
SELECT COUNT(DISTINCT department) FROM employees;
SELECT SUM(salary) FROM employees;
SELECT AVG(salary) FROM employees;
SELECT MAX(salary), MIN(salary) FROM employees;

-- GROUP BY
SELECT department, COUNT(*) as count, AVG(salary) as avg_salary
FROM employees
GROUP BY department;

-- HAVING
SELECT department, AVG(salary) as avg_salary
FROM employees
GROUP BY department
HAVING AVG(salary) > 6000;

-- GROUP BY + HAVING + ORDER BY
SELECT department, COUNT(*) as count, AVG(salary) as avg_salary
FROM employees
WHERE hire_date >= '2023-01-01'
GROUP BY department
HAVING COUNT(*) > 5
ORDER BY avg_salary DESC;

-- 多列分组
SELECT department, YEAR(hire_date) as year, COUNT(*) as count
FROM employees
GROUP BY department, YEAR(hire_date);
```

### 4.3 JOIN 查询

```sql
-- 内连接
SELECT e.id, e.name, d.department_name
FROM employees e
INNER JOIN departments d ON e.department = d.department_id;

-- 左外连接
SELECT e.id, e.name, d.department_name
FROM employees e
LEFT JOIN departments d ON e.department = d.department_id;

-- 右外连接
SELECT e.id, e.name, d.department_name
FROM employees e
RIGHT JOIN departments d ON e.department = d.department_id;

-- 全外连接
SELECT e.id, e.name, d.department_name
FROM employees e
FULL OUTER JOIN departments d ON e.department = d.department_id;

-- 多表连接
SELECT e.name, d.department_name, p.project_name
FROM employees e
JOIN departments d ON e.department = d.department_id
JOIN project_assignments pa ON e.id = pa.employee_id
JOIN projects p ON pa.project_id = p.project_id;

-- 子查询
SELECT * FROM employees
WHERE department IN (
    SELECT department_id FROM departments WHERE location = 'Beijing'
);

-- EXISTS
SELECT * FROM employees e
WHERE EXISTS (
    SELECT 1 FROM departments d WHERE d.department_id = e.department
);
```

### 4.4 高级查询

```sql
-- CASE WHEN
SELECT 
    name,
    salary,
    CASE 
        WHEN salary > 10000 THEN '高收入'
        WHEN salary > 5000 THEN '中等收入'
        ELSE '低收入'
    END AS income_level
FROM employees;

-- 多条件 CASE
SELECT 
    name,
    department,
    CASE department
        WHEN 'IT' THEN '技术部'
        WHEN 'HR' THEN '人力资源'
        WHEN 'Sales' THEN '销售部'
        ELSE '其他部门'
    END AS dept_name
FROM employees;

-- 窗口函数
SELECT 
    name,
    department,
    salary,
    AVG(salary) OVER (PARTITION BY department) as dept_avg_salary,
    RANK() OVER (PARTITION BY department ORDER BY salary DESC) as dept_rank,
    DENSE_RANK() OVER (ORDER BY salary DESC) as salary_rank,
    ROW_NUMBER() OVER (ORDER BY salary DESC) as row_num
FROM employees;

-- 累计统计
SELECT 
    name,
    salary,
    SUM(salary) OVER (ORDER BY id) as cumulative_salary,
    SUM(salary) OVER () as total_salary,
    salary / SUM(salary) OVER () * 100 as salary_pct
FROM employees;

-- LAG/LEAD
SELECT 
    name,
    salary,
    LAG(salary, 1) OVER (ORDER BY id) as prev_salary,
    LEAD(salary, 1) OVER (ORDER BY id) as next_salary
FROM employees;

-- FIRST_VALUE/LAST_VALUE
SELECT 
    name,
    department,
    salary,
    FIRST_VALUE(salary) OVER (PARTITION BY department ORDER BY salary DESC) as highest_in_dept,
    LAST_VALUE(salary) OVER (PARTITION BY department ORDER BY salary) as lowest_in_dept
FROM employees;
```

---

## 第五章：Hive 存储格式与压缩

### 5.1 存储格式

```
Hive 存储格式对比
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  TEXTFILE (文本格式)                                        │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 默认格式                                          │    │
│  │  • 存储空间大                                        │    │
│  │  • 加载速度快                                        │    │
│  │  • 支持压缩                                          │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  SEQUENCEFILE (序列文件)                                   │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 二进制键值对                                      │    │
│  │  • 可分割                                           │    │
│  │  • 支持压缩                                          │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  RCFILE (列式存储)                                         │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 按列存储                                          │    │
│  │  • 适合只查询部分列                                  │    │
│  │  • 压缩率高                                         │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  ORC (优化列式存储)                                        │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 更高压缩比                                        │    │
│  │  • 内置索引                                          │    │
│  │  • 支持 ACID                                         │    │
│  │  • 性能最优（推荐）                                 │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  PARQUET (列式存储)                                        │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 跨平台兼容性好                                    │    │
│  │  • 支持嵌套数据结构                                  │    │
│  │  • 与 Spark 兼容性好                                 │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 5.2 存储格式示例

```sql
-- TEXTFILE（默认）
CREATE TABLE text_table (
    id INT,
    name STRING
)
STORED AS TEXTFILE;

-- SEQUENCEFILE
CREATE TABLE seq_table (
    id INT,
    name STRING
)
STORED AS SEQUENCEFILE;

-- RCFILE
CREATE TABLE rc_table (
    id INT,
    name STRING
)
STORED AS RCFILE;

-- ORC（推荐）
CREATE TABLE orc_table (
    id INT,
    name STRING,
    salary DECIMAL(10,2),
    hire_date DATE
)
STORED AS ORC
TBLPROPERTIES (
    'orc.compress'='ZLIB',
    'orc.stripe.size'='67108864',
    'orc.row.index.stride'='10000'
);

-- PARQUET
CREATE TABLE parquet_table (
    id INT,
    name STRING,
    salary DECIMAL(10,2)
)
STORED AS PARQUET
TBLPROPERTIES (
    'parquet.compression'='SNAPPY'
);

-- 转换表格式
INSERT OVERWRITE TABLE orc_table
SELECT * FROM text_table;
```

### 5.3 压缩格式

```sql
-- 查看压缩编码
SHOW COMPRESSION;

-- 设置压缩
SET hive.exec.compress.output=true;
SET mapreduce.output.fileoutputformat.compress=true;
SET mapreduce.output.fileoutputformat.compress.codec=org.apache.hadoop.io.compress.SnappyCodec;

-- 不同压缩格式
SET mapreduce.output.fileoutputformat.compress.codec=org.apache.hadoop.io.compress.GzipCodec;
SET mapreduce.output.fileoutputformat.compress.codec=org.apache.hadoop.io.compress.BZip2Codec;
SET mapreduce.output.fileoutputformat.compress.codec=org.apache.hadoop.io.compress.LZ4Codec;
SET mapreduce.output.fileoutputformat.compress.codec=org.apache.hadoop.io.compress.SnappyCodec;

-- ORC 内置压缩
CREATE TABLE orc_compressed (
    id INT,
    name STRING
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');
```

---

## 第六章：Hive 高级特性

### 6.1 分区与分桶

```sql
-- 静态分区
INSERT INTO TABLE employees_partitioned
PARTITION (year='2024', month='03')
SELECT id, name, salary FROM source_table;

-- 动态分区
SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;

INSERT INTO TABLE employees_partitioned
PARTITION (year, month)
SELECT id, name, salary, year, month FROM source_table;

-- 分桶
CREATE TABLE employees_bucketed (
    id INT,
    name STRING,
    salary DECIMAL(10,2),
    department STRING
)
CLUSTERED BY (department) INTO 8 BUCKETS
SORTED BY (salary) INTO 4 BUCKETS
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ',';

-- 分桶采样
SELECT * FROM employees_bucketed TABLESAMPLE(BUCKET 1 OUT OF 4 ON department);
SELECT * FROM employees_bucketed TABLESAMPLE(10 PERCENT);
SELECT * FROM employees_bucketed TABLESAMPLE(100 ROWS);
```

### 6.2 函数

```sql
-- 内置函数
SELECT length('Hello');
SELECT upper('hello');
SELECT lower('HELLO');
SELECT trim('  hello  ');
SELECT concat('Hello', ' ', 'World');
SELECT substr('HelloWorld', 1, 5);
SELECT split('Hello,World,Hi', ',');
SELECT year('2024-01-15');
SELECT month('2024-01-15');
SELECT day('2024-01-15');
SELECT datediff('2024-01-15', '2024-01-01');
SELECT date_add('2024-01-01', 30);
SELECT date_sub('2024-01-31', 10);

-- 条件函数
SELECT if(salary > 5000, '高', '低') FROM employees;
SELECT nvl(bonus, 0) FROM employees;
SELECT coalesce(bonus, commission, 0) FROM employees;

-- 数学函数
SELECT round(3.14159, 2);
SELECT floor(3.7);
SELECT ceil(3.2);
SELECT abs(-100);
SELECT rand();

-- 聚合函数
SELECT variance(salary) FROM employees;  -- 方差
SELECT stddev(salary) FROM employees;   -- 标准差
SELECT corr(salary, bonus) FROM employees;  -- 相关系数
```

### 6.3 UDF/UDTF 开发

```java
// 自定义 UDF
import org.apache.hadoop.hive.ql.exec.UDF;
import org.apache.hadoop.io.Text;

public class UpperCaseUDF extends UDF {
    public Text evaluate(Text input) {
        if (input == null) {
            return null;
        }
        return new Text(input.toString().toUpperCase());
    }
}

// 注册函数
CREATE TEMPORARY FUNCTION uppercase AS 'com.example.UpperCaseUDF';

-- 使用
SELECT uppercase(name) FROM employees;

// UDTF 示例
import org.apache.hadoop.hive.ql.exec.UDFArgumentException;
import org.apache.hadoop.hive.ql.metadata.HiveException;
import org.apache.hadoop.hive.ql.udf.generic.GenericUDTF;
import org.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.PrimitiveObjectInspector;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspectorFactory;
import org.apache.hadoop.hive.serde2.objectinspector.primitive.PrimitiveObjectInspector;
import org.apache.hadoop.io.Text;

public class SplitUDTF extends GenericUDTF {
    private PrimitiveObjectInspector inputOI;
    
    @Override
    public StructObjectInspector initialize(ObjectInspector[] args) 
            throws UDFArgumentException {
        inputOI = (PrimitiveObjectInspector) args[0];
        
        // 定义输出列
        return PrimitiveObjectInspectorFactory.getStructObjectInspector(
            java.util.Arrays.asList("word"),
            java.util.Arrays.asList(PrimitiveObjectInspectorFactory.writableStringObjectInspector)
        );
    }
    
    @Override
    public void process(Object[] args) throws HiveException {
        String input = inputOI.getPrimitiveJavaObject(args[0]).toString();
        String[] words = input.split(",");
        
        for (String word : words) {
            Text[] output = new Text[1];
            output[0] = new Text(word);
            forward(output);
        }
    }
    
    @Override
    public void close() throws HiveException {
    }
}
```

### 6.4 ACID 事务

```sql
-- 开启 ACID 支持
SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.dbr.DBTransactionManager;
SET hive.compactor.initiator.on=true;
SET hive.compactor.worker.threads=2;

-- 创建事务表
CREATE TABLE transactions (
    id INT,
    amount DECIMAL(10,2),
    status STRING
)
STORED AS ORC
TBLPROPERTIES ('transactional'='true');

-- 事务操作
BEGIN;
INSERT INTO transactions VALUES (1, 100.00, 'completed');
INSERT INTO transactions VALUES (2, 200.00, 'pending');
COMMIT;

BEGIN;
UPDATE transactions SET amount = 150.00 WHERE id = 1;
DELETE FROM transactions WHERE id = 2;
COMMIT;
```

---

## 第七章：Hive 性能优化

### 7.1 执行计划分析

```sql
-- 查看执行计划
EXPLAIN SELECT * FROM employees WHERE department = 'IT';
EXPLAIN EXTENDED SELECT * FROM employees WHERE department = 'IT';

-- 查看更详细的执行计划
EXPLAIN ANALYZE SELECT department, AVG(salary) FROM employees GROUP BY department;
```

### 7.2 SQL 优化

```sql
-- 1. 谓词下推
-- 将 WHERE 条件下推到 Map 端
SELECT e.name, d.department_name
FROM employees e
JOIN departments d ON e.department = d.department_id
WHERE e.salary > 5000;

-- 2. 避免 SELECT *
SELECT id, name FROM employees;  -- 只查询需要的列

-- 3. 分区裁剪
SELECT * FROM employees_partitioned WHERE year = '2024';

-- 4. 避免小文件
-- 合并小文件
INSERT OVERWRITE TABLE big_table
SELECT * FROM small_files_table;

-- 5. 合理使用 JOIN
-- 大表放在左边
INSERT OVERWRITE TABLE result
SELECT /*+ MAPJOIN(small_table) */ e.name, s.size
FROM employees e
JOIN (SELECT department, COUNT(*) as size FROM employees GROUP BY department) s
ON e.department = s.department;
```

### 7.3 配置优化

```xml
<!-- hive-site.xml 优化配置 -->

<!-- 并行执行 -->
<property>
    <name>hive.exec.parallel</name>
    <value>true</value>
</property>
<property>
    <name>hive.exec.parallel.thread.number</name>
    <value>8</value>
</property>

<!-- 向量化执行 -->
<property>
    <name>hive.vectorized.execution.enabled</name>
    <value>true</value>
</property>
<property>
    <name>hive.vectorized.execution.reduce.enabled</name>
    <value>true</value>
</property>

<!-- CBO 优化 -->
<property>
    <name>hive.cbo.enable</name>
    <value>true</value>
</property>
<property>
    <name>hive.compute.query.using.stats</name>
    <value>true</value>
</property>

<!-- 倾斜键优化 -->
<property>
    <name>hive.optimize.skewjoin</name>
    <value>true</value>
</property>
<property>
    <name>hive.skewjoin.key</name>
    <value>100000</value>
</property>

<!-- JOIN 优化 -->
<property>
    <name>hive.auto.convert.join</name>
    <value>true</value>
</property>
<property>
    <name>hive.mapjoin.smalltable.filesize</name>
    <value>600000000</value>
</property>
```

### 7.4 Tez/Spark 优化

```sql
-- 使用 Tez 引擎
SET hive.execution.engine=tez;

-- Tez 优化
SET hive.tez.auto.reducer.parallelism=true;
SET hive.tez.min.partition.factor=0.25;
SET hive.tez.max.partition.factor=2.0;

-- 使用 Spark 引擎
SET hive.execution.engine=spark;

-- Spark 优化
SET spark.executor.memory=4g;
SET spark.executor.cores=2;
SET spark.executor.instances=10;
```

---

## 第八章：Hive 调优与问题排查

### 8.1 常见问题

```sql
-- 1. 内存溢出
-- 调整 Map/Reduce 内存
SET mapreduce.map.memory.mb=4096;
SET mapreduce.reduce.memory.mb=8192;

-- 2. 倾斜问题
-- 查看倾斜键
SELECT key, COUNT(*) as cnt 
FROM large_table 
GROUP BY key 
ORDER BY cnt DESC 
LIMIT 10;

-- 3. 小文件问题
-- 合并小文件
SET hive.merge.mapfiles=true;
SET hive.merge.mapredfiles=true;
SET hive.merge.size.per.task=256000000;
SET hive.merge.smallfiles.avgsize=128000000;

-- 4. 数据倾斜优化
SET hive.optimize.skewjoin=true;
SET hive.skewjoin.key=100000;
INSERT OVERWRITE TABLE result
SELECT /*+ SKEWJOIN(key) */ ...
```

### 8.2 性能调优命令

```sql
-- 强制重新生成统计信息
ANALYZE TABLE employees COMPUTE STATISTICS;
ANALYZE TABLE employees COMPUTE STATISTICS FOR COLUMNS;

-- 清空缓存
RESET;

-- 查看配置
SET hive.execution.engine;
SET hive.mapred.reduce.tasks;

-- 查看表统计信息
DESCRIBE FORMATTED employees;
```

### 8.3 监控与日志

```bash
# 查看 Application Master 日志
yarn logs -applicationId application_xxx

# 查看 Hive 日志
tail -f /var/log/hive/hiveserver2.log

# 查看 Tez 任务
# 访问 Tez UI: http://resourcemanager:8088/tez
```

---

## 第九章：Hive 与其他组件集成

### 9.1 Hive 与 Spark

```sql
-- 使用 Spark 作为执行引擎
SET hive.execution.engine=spark;

-- Spark 配置
SET spark.master=yarn;
SET spark.executor.memory=4g;
SET spark.driver.memory=2g;

-- 从 Spark 访问 Hive
-- Spark DataFrame 读取 Hive 表
spark.read.table("employees").show()

-- 写入 Hive 表
df.write.saveAsTable("employees_new")

-- 使用 HiveContext
val hiveContext = new HiveContext(sc)
val result = hiveContext.sql("SELECT * FROM employees")
```

### 9.2 Hive 与 HBase

```sql
-- 创建 HBase 关联表
CREATE TABLE hbase_employees (
    id STRING,
    info STRUCT<name:STRING, salary:DOUBLE>
)
STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
WITH SERDEPROPERTIES (
    "hbase.columns.mapping" = ":key,info:name,info:salary"
)
TBLPROPERTIES (
    "hbase.table.name" = "employees"
);

-- 读写 HBase
INSERT OVERWRITE TABLE hbase_employees
SELECT id, named_struct('name', name, 'salary', salary)
FROM employees;

SELECT * FROM hbase_employees WHERE id = '1001';
```

### 9.3 Hive 与 Kafka

```sql
-- Kafka 连接器配置
-- 使用 Kafka Connect 或 Flume 采集数据到 Hive

-- 创建 Kafka 源表（Kafka 0.10+）
CREATE TABLE kafka_source (
    id STRING,
    name STRING,
    timestamp STRING
)
STORED BY 'org.apache.hadoop.hive.kafka.KafkaStorageHandler'
TBLPROPERTIES (
    "kafka.topic" = "employees",
    "kafka.bootstrap.servers" = "localhost:9092",
    "kafka.earliest" = "true"
);
```

---

## 第十章：Hive 最佳实践

### 10.1 表设计最佳实践

```sql
-- 1. 使用 ORC 格式
CREATE TABLE optimized_table (
    id INT,
    name STRING
)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');

-- 2. 合理分区
-- 按时间分区
CREATE TABLE logs (
    id BIGINT,
    message STRING
)
PARTITIONED BY (year INT, month INT, day INT);

-- 3. 使用分桶
CREATE TABLE bucketed_users (
    id INT,
    name STRING
)
CLUSTERED BY (id) INTO 32 BUCKETS;

-- 4. 避免小表
-- 及时合并小文件
ALTER TABLE small_table CONCATENATE;
```

### 10.2 SQL 开发最佳实践

```sql
-- 1. 使用合适的文件格式
-- 小表用 ORC，大表用分区 + ORC

-- 2. 避免小文件
-- 使用 DISTRIBUTE BY / CLUSTER BY 减少小文件

INSERT OVERWRITE TABLE large_table
SELECT * FROM source_table
DISTRIBUTE BY key;

-- 3. 复用中间结果
-- 使用 CTE (Common Table Expression)
WITH dept_stats AS (
    SELECT department, AVG(salary) as avg_salary
    FROM employees
    GROUP BY department
)
SELECT e.name, e.salary, d.avg_salary
FROM employees e
JOIN dept_stats d ON e.department = d.department;

-- 4. 避免子查询嵌套
-- 使用 WITH 替代子查询

-- 5. 合理使用临时表
CREATE TEMPORARY TABLE temp_result AS
SELECT * FROM employees WHERE salary > 5000;
```

### 10.3 运维最佳实践

```sql
-- 1. 定期收集统计信息
ANALYZE TABLE employees COMPUTE STATISTICS;
ANALYZE TABLE employees COMPUTE STATISTICS FOR COLUMNS;

-- 2. 定期清理临时数据
SET hive.exec.scratchdir=/tmp/hive-${user.name};
dfs -rmr /tmp/hive/${user.name};

-- 3. 监控表大小
SELECT 
    table_name,
    num_rows,
    total_size,
    last_analyzed
FROM information_schema.tables
WHERE table_schema = 'default';

-- 4. 数据生命周期管理
-- 添加分区过期策略
ALTER TABLE logs DROP PARTITION (year<2022);
```

### 10.4 Hive 学习路径

```
Hive 学习路径
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  初级 (1-2个月)                                              │
│  ├── Hive 基础概念                                          │
│  ├── Hive 安装与配置                                        │
│  ├── 数据类型与表创建                                        │
│  ├── 基础 HiveQL 查询                                       │
│  └── 聚合查询与 JOIN                                        │
│                                                             │
│  中级 (2-3个月)                                              │
│  ├── 存储格式与压缩                                          │
│  ├── 分区与分桶                                             │
│  ├── 函数与 UDF                                             │
│  ├── 性能优化基础                                           │
│  └── 常见问题排查                                           │
│                                                             │
│  高级 (3-6个月)                                              │
│  ├── 高级优化技巧                                           │
│  ├── Tez/Spark 引擎                                         │
│  ├── ACID 事务                                              │
│  ├── 安全与权限                                             │
│  └── 与其他组件集成                                         │
│                                                             │
│  专家 (持续学习)                                             │
│  ├── 内核源码分析                                           │
│  ├── 查询优化器                                             │
│  ├── 云原生 Hive                                            │
│  └── 数据湖技术                                             │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
