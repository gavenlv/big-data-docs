# 数据仓库建模 - 从零基础到专家

## 目录

- [第一章：数据仓库概述](#第一章数据仓库概述)
- [第二章：数据仓库架构](#第二章数据仓库架构)
- [第三章：维度建模](#第三章维度建模)
- [第四章：数据分层](#第四章数据分层)
- [第五章：ETL 设计](#第五章etl-设计)
- [第六章：缓慢变化维](#第六章缓慢变化维)
- [第七章：最佳实践](#第七章最佳实践)

---

## 第一章：数据仓库概述

### 1.1 什么是数据仓库？

数据仓库（Data Warehouse）是一个面向主题的、集成的、相对稳定的、反映历史变化的数据集合，用于支持管理决策。

```
数据仓库特点
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 面向主题（Subject-Oriented）                            │
│     - 按主题组织数据（如客户、产品、销售）                 │
│     - 而非按应用组织                                       │
│                                                             │
│  2. 集成（Integrated）                                      │
│     - 整合多个数据源                                       │
│     - 统一数据格式和编码                                   │
│                                                             │
│  3. 相对稳定（Non-Volatile）                                │
│     - 数据一旦进入，很少修改                               │
│     - 主要是查询操作                                       │
│                                                             │
│  4. 反映历史变化（Time-Variant）                            │
│     - 包含历史数据                                         │
│     - 支持趋势分析                                         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.2 数据仓库 vs 数据库

| 特性 | 数据库（OLTP） | 数据仓库（OLAP） |
|------|---------------|-----------------|
| 用途 | 事务处理 | 分析查询 |
| 数据量 | GB 级 | TB/PB 级 |
| 响应时间 | 毫秒级 | 秒级/分钟级 |
| 数据更新 | 频繁增删改 | 批量加载 |
| 数据模型 | 规范化（3NF） | 维度模型 |
| 查询类型 | 简单、点查 | 复杂、聚合 |
| 用户 | 业务人员 | 分析师/决策者 |

---

## 第二章：数据仓库架构

### 2.1 数据仓库架构模式

```
数据仓库架构演进
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 独立数据集市（Independent Data Marts）                  │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐                │
│  │  财务    │  │  销售    │  │  库存    │                │
│  │  DataMart│  │  DataMart│  │  DataMart│                │
│  └──────────┘  └──────────┘  └──────────┘                │
│       │             │             │                        │
│       └─────────────┴─────────────┘                        │
│                   数据源                                    │
│  问题：数据孤岛、不一致                                     │
│                                                             │
│  2. 企业数据仓库（Enterprise Data Warehouse）               │
│  ┌─────────────────────────────────────────────────────┐    │
│  │              企业级数据仓库（EDW）                    │    │
│  │  ┌──────────┬──────────┬──────────┐              │    │
│  │  │  财务    │  销售    │  库存    │              │    │
│  │  │  主题    │  主题    │  主题    │              │    │
│  │  └──────────┴──────────┴──────────┘              │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                   │
│                      数据源                                 │
│  优点：数据一致性、统一管理                                 │
│                                                             │
│  3. 数据仓库总线（Data Warehouse Bus）                      │
│  ┌─────────────────────────────────────────────────────┐    │
│  │              数据仓库总线架构                         │    │
│  │  ┌─────────────────────────────────────────────┐   │    │
│  │  │          共享维度（Conformed Dimensions）     │   │    │
│  │  │  时间、客户、产品、地区...                     │   │    │
│  │  └─────────────────────────────────────────────┘   │    │
│  │  ┌──────────┬──────────┬──────────┐              │    │
│  │  │  财务    │  销售    │  库存    │              │    │
│  │  │  DataMart│  DataMart│  DataMart│              │    │
│  │  └──────────┴──────────┴──────────┘              │    │
│  └─────────────────────────────────────────────────────┘    │
│  优点：灵活性、一致性、可扩展                               │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.2 现代数据仓库架构

```
现代数据仓库架构
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  数据应用层                                                 │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐     │
│  │  BI 报表 │ │  即席查询 │ │  数据科学 │ │  AI/ML   │     │
│  │          │ │          │ │          │ │          │     │
│  │ Tableau  │ │  Superset│ │  Jupyter │ │  SageMaker│     │
│  │ Power BI │ │  Metabase│ │  Notebook│ │  MLflow  │     │
│  └──────────┘ └──────────┘ └──────────┘ └──────────┘     │
│                                                             │
│  数据服务层                                                 │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐                  │
│  │ 数据 API │ │  指标平台 │ │  特征平台 │                  │
│  │          │ │          │ │          │                  │
│  │ GraphQL  │ │  Headless│ │  Tecton  │                  │
│  │ REST     │ │  BI      │ │  Feast   │                  │
│  └──────────┘ └──────────┘ └──────────┘                  │
│                                                             │
│  数据计算层                                                 │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐                  │
│  │ 批处理   │ │ 流处理   │ │ 交互查询 │                  │
│  │          │ │          │ │          │                  │
│  │ Spark    │ │  Flink   │ │  Presto  │                  │
│  │ Hive     │ │  Kafka   │ │  Trino   │                  │
│  └──────────┘ └──────────┘ └──────────┘                  │
│                                                             │
│  数据存储层                                                 │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐                  │
│  │ 数据湖   │ │ 数据仓库 │ │ 数据集市 │                  │
│  │          │ │          │ │          │                  │
│  │ Hudi     │ │  Hive    │ │  ClickHouse│                 │
│  │ Iceberg  │ │  Snowflake│ │  Doris   │                  │
│  │ Delta    │ │  BigQuery │ │  StarRocks│                  │
│  └──────────┘ └──────────┘ └──────────┘                  │
│                                                             │
│  数据摄入层                                                 │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐                  │
│  │ 批量摄入 │ │ 实时摄入 │ │ CDC 同步 │                  │
│  │          │ │          │ │          │                  │
│  │ Airbyte  │ │  Kafka   │ │  Debezium│                  │
│  │ Fivetran │ │  Pulsar  │ │  Canal   │                  │
│  └──────────┘ └──────────┘ └──────────┘                  │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第三章：维度建模

### 3.1 维度建模基础

```
维度建模核心概念
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  事实表（Fact Table）                                       │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 存储业务过程的度量数据                              │    │
│  │  • 包含外键（关联维度表）                              │    │
│  │  • 包含度量值（可累加、半累加、不可累加）             │    │
│  │  • 通常数据量大                                        │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  维度表（Dimension Table）                                  │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 存储业务实体的描述信息                              │    │
│  │  • 包含自然键和代理键                                  │    │
│  │  • 包含层次结构（用于上卷/下钻）                       │    │
│  │  • 通常数据量小                                        │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  度量（Measure）                                            │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 可加性：销售额、数量                                │    │
│  │  • 半可加性：余额、库存                                │    │
│  │  • 不可加性：单价、比率                                │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 3.2 星型模型

```
星型模型（Star Schema）
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│                    ┌──────────────┐                         │
│                    │   时间维度    │                         │
│                    │  Dim_Date    │                         │
│                    └──────┬───────┘                         │
│                           │                                 │
│    ┌──────────────┐       │       ┌──────────────┐         │
│    │   客户维度    │       │       │   产品维度    │         │
│    │ Dim_Customer │       │       │ Dim_Product  │         │
│    └──────┬───────┘       │       └──────┬───────┘         │
│           │               │               │                 │
│           │       ┌───────┴───────┐       │                 │
│           └──────►│               │◄──────┘                 │
│                   │   销售事实表   │                         │
│           ┌──────►│  Fact_Sales  │◄──────┐                 │
│           │       │               │       │                 │
│           │       └───────┬───────┘       │                 │
│           │               │               │                 │
│    ┌──────┴───────┐       │       ┌──────┴───────┐         │
│    │   地区维度    │       │       │   促销维度    │         │
│    │  Dim_Region  │       │       │ Dim_Promotion│         │
│    └──────────────┘       │       └──────────────┘         │
│                           │                                 │
│                    ┌──────┴───────┐                         │
│                    │   渠道维度    │                         │
│                    │ Dim_Channel  │                         │
│                    └──────────────┘                         │
│                                                             │
│  特点：                                                     │
│  • 结构简单，易于理解                                       │
│  • 查询性能好                                               │
│  • 存在一定数据冗余                                         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 3.3 雪花模型

```
雪花模型（Snowflake Schema）
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│                    ┌──────────────┐                         │
│                    │   日期维度    │                         │
│                    │  Dim_Date    │                         │
│                    └──────┬───────┘                         │
│                           │                                 │
│                    ┌──────┴───────┐                         │
│                    │   月份维度    │                         │
│                    │ Dim_Month    │                         │
│                    └──────┬───────┘                         │
│                           │                                 │
│                    ┌──────┴───────┐                         │
│                    │   年份维度    │                         │
│                    │  Dim_Year    │                         │
│                    └──────────────┘                         │
│                                                             │
│  产品维度规范化                                              │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────┐  │
│  │  Dim_Product │───►│   Dim_Brand  │───►│  Dim_Category│  │
│  └──────┬───────┘    └──────────────┘    └──────────────┘  │
│         │                                                   │
│         └──────────────────────────────────────────────►    │
│                          ┌──────────────┐                   │
│                          │  Fact_Sales  │                   │
│                          └──────────────┘                   │
│                                                             │
│  特点：                                                     │
│  • 减少数据冗余                                             │
│  • 节省存储空间                                             │
│  • 查询需要更多 JOIN                                        │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 3.4 星座模型

```
星座模型（Galaxy Schema / Fact Constellation）
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌──────────────┐         ┌──────────────┐                 │
│  │  Dim_Customer│         │  Dim_Product │                 │
│  └──────┬───────┘         └──────┬───────┘                 │
│         │                         │                         │
│         │    ┌──────────────┐     │                         │
│         └───►│  Fact_Sales  │◄────┘                         │
│              └──────┬───────┘                               │
│                     │                                       │
│         ┌───────────┼───────────┐                           │
│         │           │           │                           │
│  ┌──────┴───────┐   │   ┌──────┴───────┐                   │
│  │   Dim_Date   │   │   │   Dim_Store  │                   │
│  └──────────────┘   │   └──────────────┘                   │
│                     │                                       │
│              ┌──────┴───────┐                               │
│              │ Fact_Inventory│                               │
│              └──────┬───────┘                               │
│                     │                                       │
│         ┌───────────┼───────────┐                           │
│         │           │           │                           │
│  ┌──────┴───────┐   │   ┌──────┴───────┐                   │
│  │  Dim_Product │   │   │   Dim_Date   │                   │
│  └──────────────┘   │   └──────────────┘                   │
│                     │                                       │
│              ┌──────┴───────┐                               │
│              │ Fact_Shipment │                               │
│              └──────────────┘                               │
│                                                             │
│  特点：                                                     │
│  • 多个事实表共享维度表                                     │
│  • 支持复杂业务场景                                         │
│  • 企业级数据仓库常用                                       │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 3.5 维度设计

```sql
-- 时间维度表
CREATE TABLE dim_date (
    date_key INT PRIMARY KEY COMMENT '日期代理键',
    full_date DATE COMMENT '完整日期',
    year INT COMMENT '年',
    quarter INT COMMENT '季度',
    month INT COMMENT '月',
    day INT COMMENT '日',
    week INT COMMENT '周',
    day_of_week INT COMMENT '星期几',
    is_weekend BOOLEAN COMMENT '是否周末',
    is_holiday BOOLEAN COMMENT '是否节假日',
    holiday_name STRING COMMENT '节假日名称',
    fiscal_year INT COMMENT '财年',
    fiscal_quarter INT COMMENT '财季'
) COMMENT '时间维度表';

-- 客户维度表
CREATE TABLE dim_customer (
    customer_key BIGINT PRIMARY KEY COMMENT '客户代理键',
    customer_id STRING COMMENT '客户自然键',
    customer_name STRING COMMENT '客户名称',
    customer_type STRING COMMENT '客户类型',
    gender STRING COMMENT '性别',
    age INT COMMENT '年龄',
    age_group STRING COMMENT '年龄段',
    city STRING COMMENT '城市',
    province STRING COMMENT '省份',
    country STRING COMMENT '国家',
    region STRING COMMENT '地区',
    register_date STRING COMMENT '注册日期',
    vip_level STRING COMMENT 'VIP等级',
    lifecycle_stage STRING COMMENT '生命周期阶段',
    effective_start_date STRING COMMENT '生效开始日期',
    effective_end_date STRING COMMENT '生效结束日期',
    is_current BOOLEAN COMMENT '是否当前记录'
) COMMENT '客户维度表';

-- 产品维度表
CREATE TABLE dim_product (
    product_key BIGINT PRIMARY KEY COMMENT '产品代理键',
    product_id STRING COMMENT '产品自然键',
    product_name STRING COMMENT '产品名称',
    product_code STRING COMMENT '产品编码',
    category_id STRING COMMENT '品类ID',
    category_name STRING COMMENT '品类名称',
    brand_id STRING COMMENT '品牌ID',
    brand_name STRING COMMENT '品牌名称',
    supplier_id STRING COMMENT '供应商ID',
    supplier_name STRING COMMENT '供应商名称',
    unit_price DECIMAL(10,2) COMMENT '单价',
    cost_price DECIMAL(10,2) COMMENT '成本价',
    product_status STRING COMMENT '产品状态',
    launch_date STRING COMMENT '上市日期'
) COMMENT '产品维度表';

-- 销售事实表
CREATE TABLE fact_sales (
    transaction_id STRING COMMENT '交易ID',
    date_key INT COMMENT '日期代理键',
    customer_key BIGINT COMMENT '客户代理键',
    product_key BIGINT COMMENT '产品代理键',
    store_key BIGINT COMMENT '门店代理键',
    promotion_key BIGINT COMMENT '促销代理键',
    quantity INT COMMENT '销售数量',
    unit_price DECIMAL(10,2) COMMENT '单价',
    sales_amount DECIMAL(10,2) COMMENT '销售金额',
    discount_amount DECIMAL(10,2) COMMENT '折扣金额',
    cost_amount DECIMAL(10,2) COMMENT '成本金额',
    profit_amount DECIMAL(10,2) COMMENT '利润金额'
) COMMENT '销售事实表'
PARTITIONED BY (dt STRING);
```

---

## 第四章：数据分层

### 4.1 数据分层架构

```
数据仓库分层
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  ADS（Application Data Store）                       │    │
│  │  应用数据层                                          │    │
│  │  • 面向具体应用场景                                  │    │
│  │  • 高度聚合的数据                                    │    │
│  │  • 直接支撑报表、API、大屏                           │    │
│  │  示例：日报表、月报表、用户画像标签                  │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                   │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  DWS（Data Warehouse Service）                       │    │
│  │  数据服务层                                          │    │
│  │  • 轻度汇总数据                                      │    │
│  │  • 按主题组织                                        │    │
│  │  • 支持多维分析                                      │    │
│  │  示例：日销售汇总、用户行为汇总                      │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                   │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  DWD（Data Warehouse Detail）                        │    │
│  │  数据明细层                                          │    │
│  │  • 清洗后的明细数据                                  │    │
│  │  • 数据粒度与 ODS 层一致                             │    │
│  │  • 维度退化、数据脱敏                                │    │
│  │  示例：清洗后的订单明细、用户行为明细                │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                   │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  ODS（Operational Data Store）                       │    │
│  │  操作数据层                                          │    │
│  │  • 原始数据，不做清洗                                │    │
│  │  • 与源系统数据结构一致                              │    │
│  │  • 保留历史数据                                      │    │
│  │  示例：原始订单数据、原始日志数据                    │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                   │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  DIM（Dimension）                                    │    │
│  │  维度层                                              │    │
│  │  • 维度表数据                                        │    │
│  │  • 统一维度管理                                      │    │
│  │  • 维度一致性                                        │    │
│  │  示例：时间维、客户维、产品维                        │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 4.2 分层设计原则

```
分层设计原则
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 数据流向                                                │
│     ODS → DWD → DWS → ADS                                  │
│     DIM 贯穿各层                                            │
│                                                             │
│  2. 数据粒度                                                │
│     ODS/DWD：明细粒度                                       │
│     DWS：轻度汇总                                           │
│     ADS：高度聚合                                           │
│                                                             │
│  3. 数据一致性                                              │
│     同一份数据只在一个地方加工                              │
│     避免重复计算                                            │
│     维度一致性                                              │
│                                                             │
│  4. 数据血缘                                                │
│     清晰的数据血缘关系                                      │
│     便于追踪和影响分析                                      │
│                                                             │
│  5. 数据质量                                                │
│     每层都有数据质量检查                                    │
│     及时发现数据问题                                        │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第五章：ETL 设计

### 5.1 ETL 流程

```
ETL 流程
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  Extract（抽取）                                            │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 全量抽取：首次加载、小表                          │    │
│  │  • 增量抽取：基于时间戳、自增ID、CDC                 │    │
│  │  • 实时抽取：Kafka、Binlog                           │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                   │
│                         ▼                                   │
│  Transform（转换）                                          │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 数据清洗：去重、空值处理、异常值处理              │    │
│  │  • 数据转换：类型转换、编码转换、单位转换            │    │
│  │  • 数据加工：计算字段、聚合、关联                    │    │
│  │  • 数据验证：规则校验、参照完整性                    │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                   │
│                         ▼                                   │
│  Load（加载）                                               │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 全量加载：Truncate + Insert                       │    │
│  │  • 增量加载：Insert、Merge、Upsert                   │    │
│  │  • 分区加载：按分区加载                              │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 5.2 ETL 设计模式

```sql
-- 1. 全量加载
-- 适用于：小表、维度表、每日全量业务表
TRUNCATE TABLE dwd_orders;
INSERT INTO dwd_orders
SELECT 
    o.order_id,
    o.order_date,
    o.customer_id,
    c.customer_name,
    o.product_id,
    p.product_name,
    o.quantity,
    o.amount,
    CURRENT_TIMESTAMP as etl_time
FROM ods_orders o
LEFT JOIN dim_customer c ON o.customer_id = c.customer_id
LEFT JOIN dim_product p ON o.product_id = p.product_id;

-- 2. 增量加载（基于时间戳）
-- 适用于：大表、有更新时间字段
INSERT INTO dwd_orders
SELECT 
    o.order_id,
    o.order_date,
    o.customer_id,
    c.customer_name,
    o.product_id,
    p.product_name,
    o.quantity,
    o.amount,
    CURRENT_TIMESTAMP as etl_time
FROM ods_orders o
LEFT JOIN dim_customer c ON o.customer_id = c.customer_id
LEFT JOIN dim_product p ON o.product_id = p.product_id
WHERE o.update_time >= '${biz_date} 00:00:00'
  AND o.update_time < '${biz_date} 23:59:59';

-- 3. 增量加载（Merge/Upsert）
-- 适用于：需要更新历史记录
MERGE INTO dwd_orders t
USING (
    SELECT * FROM ods_orders 
    WHERE dt = '${biz_date}'
) s
ON t.order_id = s.order_id
WHEN MATCHED THEN
    UPDATE SET 
        t.order_status = s.order_status,
        t.amount = s.amount,
        t.update_time = CURRENT_TIMESTAMP
WHEN NOT MATCHED THEN
    INSERT (order_id, order_date, customer_id, amount, create_time)
    VALUES (s.order_id, s.order_date, s.customer_id, s.amount, CURRENT_TIMESTAMP);

-- 4. 拉链表（Slowly Changing Dimension Type 2）
-- 适用于：需要保留历史状态的表
-- 关闭旧记录
UPDATE dim_customer
SET effective_end_date = '${biz_date}',
    is_current = FALSE
WHERE customer_id IN (
    SELECT customer_id FROM ods_customer WHERE dt = '${biz_date}'
)
AND is_current = TRUE;

-- 插入新记录
INSERT INTO dim_customer
SELECT 
    ROW_NUMBER() OVER () + (SELECT MAX(customer_key) FROM dim_customer),
    customer_id,
    customer_name,
    customer_type,
    '${biz_date}' as effective_start_date,
    '9999-12-31' as effective_end_date,
    TRUE as is_current
FROM ods_customer 
WHERE dt = '${biz_date}';
```

---

## 第六章：缓慢变化维

### 6.1 SCD 类型

```
缓慢变化维（Slowly Changing Dimension）
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  Type 0：固定维度                                           │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 维度属性永不改变                                  │    │
│  │  • 不保留历史                                        │    │
│  │  示例：出生日期、原始注册日期                        │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Type 1：覆盖                                               │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 直接覆盖旧值                                      │    │
│  │  • 不保留历史                                        │    │
│  │  示例：客户地址、联系方式                            │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Type 2：增加新行（最常用）                                 │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 增加新记录，保留旧记录                            │    │
│  │  • 使用生效日期标记                                  │    │
│  │  • 使用代理键                                        │    │
│  │  示例：客户等级、产品分类                            │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Type 3：增加新列                                           │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 增加字段保存旧值                                  │    │
│  │  • 只保留上一次历史                                  │    │
│  │  示例：当前部门、上一部门                            │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Type 4：微型维度                                           │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 将快速变化的属性分离到单独的维度                  │    │
│  │  • 减少主维度表大小                                  │    │
│  │  示例：客户行为维度                                  │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Type 6：混合类型                                           │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 结合 Type 1、2、3 的特点                          │    │
│  │  • 当前值 + 历史记录                                 │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 6.2 Type 2 SCD 实现

```sql
-- Type 2 SCD 表结构
CREATE TABLE dim_customer_scd2 (
    customer_key BIGINT PRIMARY KEY COMMENT '代理键',
    customer_id STRING COMMENT '自然键',
    customer_name STRING COMMENT '客户名称',
    customer_type STRING COMMENT '客户类型',
    vip_level STRING COMMENT 'VIP等级',
    effective_start_date STRING COMMENT '生效开始日期',
    effective_end_date STRING COMMENT '生效结束日期',
    is_current BOOLEAN COMMENT '是否当前记录'
) COMMENT '客户维度表（SCD Type 2）';

-- Type 2 SCD ETL 流程
-- Step 1: 创建临时表存储变更记录
CREATE TEMPORARY TABLE tmp_customer_changes AS
SELECT 
    s.customer_id,
    s.customer_name,
    s.customer_type,
    s.vip_level,
    CASE 
        WHEN t.customer_id IS NULL THEN 'NEW'
        WHEN t.vip_level != s.vip_level THEN 'CHANGED'
        ELSE 'NO_CHANGE'
    END as change_type
FROM ods_customer s
LEFT JOIN dim_customer_scd2 t 
    ON s.customer_id = t.customer_id 
    AND t.is_current = TRUE
WHERE s.dt = '${biz_date}';

-- Step 2: 关闭变更的旧记录
UPDATE dim_customer_scd2 t
SET effective_end_date = '${biz_date}',
    is_current = FALSE
WHERE EXISTS (
    SELECT 1 FROM tmp_customer_changes c
    WHERE c.customer_id = t.customer_id
    AND c.change_type = 'CHANGED'
    AND t.is_current = TRUE
);

-- Step 3: 插入新记录
INSERT INTO dim_customer_scd2
SELECT 
    ROW_NUMBER() OVER () + (SELECT COALESCE(MAX(customer_key), 0) FROM dim_customer_scd2),
    customer_id,
    customer_name,
    customer_type,
    vip_level,
    '${biz_date}' as effective_start_date,
    '9999-12-31' as effective_end_date,
    TRUE as is_current
FROM tmp_customer_changes
WHERE change_type IN ('NEW', 'CHANGED');
```

---

## 第七章：最佳实践

### 7.1 设计原则

```
数据仓库设计原则
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 一致性维度                                              │
│     - 跨事实表共享维度                                     │
│     - 确保数据一致性                                       │
│     - 支持跨主题分析                                       │
│                                                             │
│  2. 总线架构                                                │
│     - 基于业务过程构建                                     │
│     - 迭代开发                                             │
│     - 逐步扩展                                             │
│                                                             │
│  3. 退化维度                                                │
│     - 将维度属性放入事实表                                 │
│     - 减少维度表数量                                       │
│     - 适用于低基数维度                                     │
│                                                             │
│  4. 代理键                                                  │
│     - 使用代理键而非自然键                                 │
│     - 支持 SCD                                             │
│     - 提高性能                                             │
│                                                             │
│  5. 索引策略                                                │
│     - 为常用查询字段建立索引                               │
│     - 分区策略                                             │
│     - 避免过多索引                                         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 7.2 性能优化

```
性能优化建议
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 存储优化                                                │
│     - 使用列式存储（Parquet、ORC）                         │
│     - 合理设置文件大小                                     │
│     - 启用压缩                                             │
│                                                             │
│  2. 计算优化                                                │
│     - 分区裁剪                                             │
│     - 谓词下推                                             │
│     - 列裁剪                                               │
│     - 避免全表扫描                                         │
│                                                             │
│  3. 模型优化                                                │
│     - 适当的粒度                                           │
│     - 预聚合                                               │
│     - 物化视图                                             │
│                                                             │
│  4. ETL 优化                                                │
│     - 增量处理                                             │
│     - 并行处理                                             │
│     - 批量加载                                             │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 7.3 数据仓库学习路径

```
数据仓库学习路径
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  初级 (1-2个月)                                              │
│  ├── 数据仓库基础概念                                       │
│  ├── 维度建模基础                                           │
│  ├── 星型模型设计                                           │
│  ├── 数据分层设计                                           │
│  └── ETL 基础                                               │
│                                                             │
│  中级 (2-3个月)                                              │
│  ├── 雪花模型与星座模型                                     │
│  ├── 缓慢变化维（SCD）                                      │
│  ├── 事实表设计                                             │
│  ├── 复杂 ETL 设计                                          │
│  └── 数据质量管理                                           │
│                                                             │
│  高级 (3-4个月)                                              │
│  ├── 企业级数据仓库设计                                     │
│  ├── 数据治理                                               │
│  ├── 性能优化                                               │
│  ├── 实时数仓                                               │
│  └── 湖仓一体                                               │
│                                                             │
│  专家 (持续学习)                                             │
│  ├── 数据架构设计                                           │
│  ├── 云原生数仓                                             │
│  ├── Data Mesh                                              │
│  └── 行业解决方案                                           │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
