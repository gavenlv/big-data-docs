# 数据治理 - 从零基础到专家

## 目录

- [第一章：数据治理概述](#第一章数据治理概述)
- [第二章：数据质量管理](#第二章数据质量管理)
- [第三章：元数据管理](#第三章元数据管理)
- [第四章：数据血缘](#第四章数据血缘)
- [第五章：数据安全](#第五章数据安全)
- [第六章：数据标准与规范](#第六章数据标准与规范)
- [第七章：数据生命周期管理](#第七章数据生命周期管理)
- [第八章：数据治理工具](#第八章数据治理工具)
- [第九章：最佳实践](#第九章最佳实践)

---

## 第一章：数据治理概述

### 1.1 什么是数据治理

数据治理（Data Governance）是组织中涉及数据使用的一整套管理行为，包括组织、制度、流程、工具等，旨在确保数据的质量、安全、可用性和合规性。

### 1.2 数据治理解决的问题

1. **数据质量差**：数据不准确、不完整、不一致
2. **数据孤岛**：数据分散在各系统，难以整合
3. **数据安全**：敏感数据泄露风险
4. **合规要求**：满足GDPR、等保等法规要求
5. **数据价值**：无法充分发挥数据价值

### 1.3 数据治理的核心领域

```
┌─────────────────────────────────────────────────────────────┐
│                    数据治理核心领域                          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│                    ┌─────────────┐                         │
│                    │  数据战略   │                         │
│                    └──────┬──────┘                         │
│                           │                                 │
│        ┌──────────────────┼──────────────────┐             │
│        │                  │                  │             │
│        ▼                  ▼                  ▼             │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐      │
│  │ 数据质量    │   │ 元数据管理  │   │ 数据安全    │      │
│  │ 管理        │   │             │   │ 管理        │      │
│  └──────┬──────┘   └──────┬──────┘   └──────┬──────┘      │
│         │                  │                  │             │
│         └──────────────────┼──────────────────┘             │
│                            │                                │
│        ┌───────────────────┼───────────────────┐           │
│        │                   │                   │           │
│        ▼                   ▼                   ▼           │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐      │
│  │ 数据标准    │   │ 数据血缘    │   │ 数据生命    │      │
│  │ 与规范      │   │ 追踪        │   │ 周期管理    │      │
│  └─────────────┘   └─────────────┘   └─────────────┘      │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              组织架构与制度保障                      │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.4 数据治理组织架构

```
┌─────────────────────────────────────────────────────────────┐
│                    数据治理组织架构                          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              数据治理委员会                          │   │
│  │         (决策层：制定战略、审批预算)                 │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│        ┌──────────────────┼──────────────────┐             │
│        │                  │                  │             │
│        ▼                  ▼                  ▼             │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐      │
│  │ 数据治理    │   │ 数据管理    │   │ 数据安全    │      │
│  │ 办公室      │   │ 部门        │   │ 部门        │      │
│  │ (管理层)    │   │ (执行层)    │   │ (执行层)    │      │
│  └──────┬──────┘   └──────┬──────┘   └──────┬──────┘      │
│         │                  │                  │             │
│         └──────────────────┼──────────────────┘             │
│                            │                                │
│  ┌─────────────────────────┼─────────────────────────┐     │
│  │                         ▼                         │     │
│  │  ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐ │     │
│  │  │数据架构师│ │数据分析师│ │数据工程师│ │数据质量专员│ │     │
│  │  └─────────┘ └─────────┘ └─────────┘ └─────────┘ │     │
│  └───────────────────────────────────────────────────┘     │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              数据Owner（业务部门）                   │   │
│  │         (对业务数据质量负责)                         │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第二章：数据质量管理

### 2.1 数据质量维度

```
┌─────────────────────────────────────────────────────────────┐
│                    数据质量维度                              │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐         │
│  │   准确性    │  │   完整性    │  │   一致性    │         │
│  │             │  │             │  │             │         │
│  │ • 数据正确  │  │ • 非空检查  │  │ • 跨系统一致│         │
│  │ • 格式合规  │  │ • 记录完整  │  │ • 逻辑一致  │         │
│  │ • 范围合理  │  │ • 字段完整  │  │ • 时间一致  │         │
│  └─────────────┘  └─────────────┘  └─────────────┘         │
│                                                             │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐         │
│  │   及时性    │  │   唯一性    │  │   有效性    │         │
│  │             │  │             │  │             │         │
│  │ • 更新及时  │  │ • 主键唯一  │  │ • 编码有效  │         │
│  │ • 延迟可控  │  │ • 业务唯一  │  │ • 引用有效  │         │
│  │ • 实时性    │  │ • 无重复    │  │ • 格式有效  │         │
│  └─────────────┘  └─────────────┘  └─────────────┘         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.2 数据质量规则

```sql
-- 1. 完整性检查
-- 检查必填字段
SELECT 
    COUNT(*) as total_records,
    COUNT(user_id) as non_null_user_id,
    COUNT(*) - COUNT(user_id) as missing_user_id,
    (COUNT(*) - COUNT(user_id)) * 100.0 / COUNT(*) as missing_rate
FROM users;

-- 2. 唯一性检查
-- 检查主键重复
SELECT user_id, COUNT(*) as cnt
FROM users
GROUP BY user_id
HAVING COUNT(*) > 1;

-- 3. 有效性检查
-- 检查枚举值
SELECT 
    status,
    COUNT(*) as cnt
FROM orders
WHERE status NOT IN ('pending', 'paid', 'shipped', 'completed', 'cancelled')
GROUP BY status;

-- 检查日期范围
SELECT COUNT(*) as invalid_dates
FROM orders
WHERE order_date > CURRENT_DATE 
   OR order_date < '2020-01-01';

-- 4. 一致性检查
-- 跨表一致性
SELECT 
    o.order_id,
    o.user_id,
    o.amount,
    p.payment_amount
FROM orders o
LEFT JOIN payments p ON o.order_id = p.order_id
WHERE ABS(o.amount - p.payment_amount) > 0.01;

-- 5. 准确性检查
-- 数值范围检查
SELECT 
    COUNT(*) as invalid_amount
FROM orders
WHERE amount < 0 OR amount > 1000000;

-- 格式检查（正则表达式）
SELECT 
    COUNT(*) as invalid_email
FROM users
WHERE email NOT REGEXP '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$';
```

### 2.3 数据质量监控

```python
# data_quality_monitor.py
from dataclasses import dataclass
from typing import List, Dict, Any
import pandas as pd
from datetime import datetime

@dataclass
class QualityRule:
    """数据质量规则"""
    rule_name: str
    rule_type: str  # completeness, uniqueness, validity, consistency, accuracy
    table_name: str
    column_name: str
    condition: str
    threshold: float  # 阈值，如 0.95 表示95%通过率

@dataclass
class QualityResult:
    """质量检查结果"""
    rule_name: str
    table_name: str
    check_time: datetime
    total_records: int
    failed_records: int
    pass_rate: float
    status: str  # PASS, FAIL, WARNING
    details: List[Dict]

class DataQualityMonitor:
    """数据质量监控器"""
    
    def __init__(self, spark_session):
        self.spark = spark_session
        self.rules = []
        self.results = []
    
    def add_rule(self, rule: QualityRule):
        """添加质量规则"""
        self.rules.append(rule)
    
    def check_completeness(self, rule: QualityRule) -> QualityResult:
        """完整性检查"""
        df = self.spark.table(rule.table_name)
        total = df.count()
        non_null = df.filter(f"{rule.column_name} IS NOT NULL").count()
        failed = total - non_null
        pass_rate = non_null / total if total > 0 else 0
        
        # 获取失败样本
        failed_samples = df.filter(f"{rule.column_name} IS NULL").limit(10).collect()
        
        return QualityResult(
            rule_name=rule.rule_name,
            table_name=rule.table_name,
            check_time=datetime.now(),
            total_records=total,
            failed_records=failed,
            pass_rate=pass_rate,
            status='PASS' if pass_rate >= rule.threshold else 'FAIL',
            details=[{"sample": row.asDict()} for row in failed_samples]
        )
    
    def check_uniqueness(self, rule: QualityRule) -> QualityResult:
        """唯一性检查"""
        df = self.spark.table(rule.table_name)
        total = df.count()
        
        # 检查重复
        duplicates = df.groupBy(rule.column_name).count().filter("count > 1")
        failed = duplicates.agg({"count": "sum"}).collect()[0][0] or 0
        pass_rate = (total - failed) / total if total > 0 else 0
        
        # 获取重复样本
        duplicate_samples = duplicates.limit(10).collect()
        
        return QualityResult(
            rule_name=rule.rule_name,
            table_name=rule.table_name,
            check_time=datetime.now(),
            total_records=total,
            failed_records=failed,
            pass_rate=pass_rate,
            status='PASS' if pass_rate >= rule.threshold else 'FAIL',
            details=[{"duplicate_value": row[rule.column_name], "count": row["count"]} 
                    for row in duplicate_samples]
        )
    
    def check_validity(self, rule: QualityRule) -> QualityResult:
        """有效性检查"""
        df = self.spark.table(rule.table_name)
        total = df.count()
        
        # 应用条件检查
        valid_df = df.filter(rule.condition)
        valid_count = valid_df.count()
        failed = total - valid_count
        pass_rate = valid_count / total if total > 0 else 0
        
        # 获取无效样本
        invalid_samples = df.filter(f"NOT ({rule.condition})").limit(10).collect()
        
        return QualityResult(
            rule_name=rule.rule_name,
            table_name=rule.table_name,
            check_time=datetime.now(),
            total_records=total,
            failed_records=failed,
            pass_rate=pass_rate,
            status='PASS' if pass_rate >= rule.threshold else 'FAIL',
            details=[{"invalid_record": row.asDict()} for row in invalid_samples]
        )
    
    def run_all_checks(self) -> List[QualityResult]:
        """运行所有检查"""
        for rule in self.rules:
            if rule.rule_type == 'completeness':
                result = self.check_completeness(rule)
            elif rule.rule_type == 'uniqueness':
                result = self.check_uniqueness(rule)
            elif rule.rule_type == 'validity':
                result = self.check_validity(rule)
            else:
                continue
            
            self.results.append(result)
            
            # 输出结果
            print(f"Rule: {result.rule_name}")
            print(f"Status: {result.status}")
            print(f"Pass Rate: {result.pass_rate:.2%}")
            print(f"Failed Records: {result.failed_records}/{result.total_records}")
            print("-" * 50)
        
        return self.results
    
    def generate_report(self) -> pd.DataFrame:
        """生成质量报告"""
        data = []
        for result in self.results:
            data.append({
                'rule_name': result.rule_name,
                'table_name': result.table_name,
                'check_time': result.check_time,
                'total_records': result.total_records,
                'failed_records': result.failed_records,
                'pass_rate': result.pass_rate,
                'status': result.status
            })
        
        return pd.DataFrame(data)

# 使用示例
if __name__ == "__main__":
    from pyspark.sql import SparkSession
    
    spark = SparkSession.builder \
        .appName("DataQualityMonitor") \
        .getOrCreate()
    
    monitor = DataQualityMonitor(spark)
    
    # 添加质量规则
    monitor.add_rule(QualityRule(
        rule_name="user_id_completeness",
        rule_type="completeness",
        table_name="users",
        column_name="user_id",
        condition="",
        threshold=1.0
    ))
    
    monitor.add_rule(QualityRule(
        rule_name="user_id_uniqueness",
        rule_type="uniqueness",
        table_name="users",
        column_name="user_id",
        condition="",
        threshold=1.0
    ))
    
    monitor.add_rule(QualityRule(
        rule_name="email_validity",
        rule_type="validity",
        table_name="users",
        column_name="email",
        condition="email REGEXP '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$'",
        threshold=0.95
    ))
    
    # 运行检查
    results = monitor.run_all_checks()
    
    # 生成报告
    report = monitor.generate_report()
    print("\nQuality Report:")
    print(report)
```

---

## 第三章：元数据管理

### 3.1 元数据类型

```
┌─────────────────────────────────────────────────────────────┐
│                    元数据分类                                │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  1. 业务元数据                                              │
│     • 业务定义和描述                                        │
│     • 业务规则和计算逻辑                                    │
│     • 数据Owner和负责人                                     │
│     • 业务分类和标签                                        │
│                                                             │
│  2. 技术元数据                                              │
│     • 数据结构和Schema                                      │
│     • 存储位置和格式                                        │
│     • 数据量和增长趋势                                      │
│     • 访问权限和安全级别                                    │
│                                                             │
│  3. 操作元数据                                              │
│     • 数据血缘和依赖                                        │
│     • ETL作业信息                                           │
│     • 数据质量报告                                          │
│     • 访问日志和统计                                        │
│                                                             │
│  4. 管理元数据                                              │
│     • 数据安全和隐私                                        │
│     • 合规要求和政策                                        │
│     • 数据生命周期                                          │
│     • 成本信息                                              │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 3.2 元数据管理系统

```python
# metadata_manager.py
from dataclasses import dataclass, field
from typing import List, Optional, Dict
from datetime import datetime
from enum import Enum

class DataType(Enum):
    STRING = "string"
    INTEGER = "integer"
    BIGINT = "bigint"
    DECIMAL = "decimal"
    DATE = "date"
    TIMESTAMP = "timestamp"
    BOOLEAN = "boolean"
    ARRAY = "array"
    MAP = "map"
    STRUCT = "struct"

class SecurityLevel(Enum):
    PUBLIC = "public"
    INTERNAL = "internal"
    CONFIDENTIAL = "confidential"
    SECRET = "secret"

@dataclass
class ColumnMetadata:
    """字段元数据"""
    name: str
    data_type: DataType
    description: str
    is_nullable: bool = True
    default_value: Optional[str] = None
    is_primary_key: bool = False
    is_partition_key: bool = False
    sensitivity: SecurityLevel = SecurityLevel.INTERNAL
    tags: List[str] = field(default_factory=list)
    
@dataclass
class TableMetadata:
    """表元数据"""
    database: str
    name: str
    description: str
    table_type: str  # TABLE, VIEW, EXTERNAL
    columns: List[ColumnMetadata]
    owner: str
    create_time: datetime
    update_time: datetime
    location: Optional[str] = None
    format: Optional[str] = None  # parquet, orc, csv, etc.
    partition_columns: List[str] = field(default_factory=list)
    tags: List[str] = field(default_factory=list)
    properties: Dict[str, str] = field(default_factory=dict)
    
@dataclass
class DatabaseMetadata:
    """数据库元数据"""
    name: str
    description: str
    owner: str
    location: str
    tables: List[TableMetadata] = field(default_factory=list)
    tags: List[str] = field(default_factory=list)

class MetadataManager:
    """元数据管理器"""
    
    def __init__(self):
        self.databases: Dict[str, DatabaseMetadata] = {}
        self.table_index: Dict[str, TableMetadata] = {}
    
    def register_database(self, db: DatabaseMetadata):
        """注册数据库"""
        self.databases[db.name] = db
        for table in db.tables:
            self.table_index[f"{db.name}.{table.name}"] = table
    
    def get_table_metadata(self, database: str, table: str) -> Optional[TableMetadata]:
        """获取表元数据"""
        return self.table_index.get(f"{database}.{table}")
    
    def search_tables(self, keyword: str, tags: List[str] = None) -> List[TableMetadata]:
        """搜索表"""
        results = []
        for table in self.table_index.values():
            # 关键词匹配
            if keyword.lower() in table.name.lower() or \
               keyword.lower() in table.description.lower():
                # 标签过滤
                if tags:
                    if any(tag in table.tags for tag in tags):
                        results.append(table)
                else:
                    results.append(table)
        return results
    
    def get_data_dictionary(self, database: str, table: str) -> str:
        """生成数据字典"""
        table_meta = self.get_table_metadata(database, table)
        if not table_meta:
            return "Table not found"
        
        doc = f"""
# {database}.{table}

## 基本信息
- **表名**: {table_meta.name}
- **数据库**: {table_meta.database}
- **描述**: {table_meta.description}
- **类型**: {table_meta.table_type}
- **Owner**: {table_meta.owner}
- **创建时间**: {table_meta.create_time}
- **更新时间**: {table_meta.update_time}
- **存储格式**: {table_meta.format}
- **存储位置**: {table_meta.location}

## 字段信息

| 字段名 | 类型 | 是否可空 | 默认值 | 描述 | 敏感度 |
|--------|------|----------|--------|------|--------|
"""
        for col in table_meta.columns:
            nullable = "是" if col.is_nullable else "否"
            default = col.default_value if col.default_value else "-"
            doc += f"| {col.name} | {col.data_type.value} | {nullable} | {default} | {col.description} | {col.sensitivity.value} |\n"
        
        if table_meta.partition_columns:
            doc += f"\n## 分区字段\n"
            doc += ", ".join(table_meta.partition_columns)
        
        if table_meta.tags:
            doc += f"\n## 标签\n"
            doc += ", ".join(table_meta.tags)
        
        return doc
    
    def export_to_hive_metastore(self, database: str, table: str):
        """导出元数据到Hive Metastore"""
        table_meta = self.get_table_metadata(database, table)
        if not table_meta:
            return
        
        # 生成Hive DDL
        ddl = f"CREATE TABLE IF NOT EXISTS {database}.{table} (\n"
        columns = []
        for col in table_meta.columns:
            col_def = f"  {col.name} {col.data_type.value}"
            if col.description:
                col_def += f" COMMENT '{col.description}'"
            columns.append(col_def)
        ddl += ",\n".join(columns)
        ddl += "\n)"
        
        if table_meta.partition_columns:
            ddl += "\nPARTITIONED BY ("
            parts = []
            for part_col in table_meta.partition_columns:
                col_meta = next((c for c in table_meta.columns if c.name == part_col), None)
                if col_meta:
                    parts.append(f"{part_col} {col_meta.data_type.value}")
            ddl += ", ".join(parts)
            ddl += ")"
        
        if table_meta.format:
            ddl += f"\nSTORED AS {table_meta.format.upper()}"
        
        if table_meta.properties:
            ddl += "\nTBLPROPERTIES ("
            props = [f"'{k}'='{v}'" for k, v in table_meta.properties.items()]
            ddl += ", ".join(props)
            ddl += ")"
        
        ddl += ";"
        
        return ddl

# 使用示例
if __name__ == "__main__":
    manager = MetadataManager()
    
    # 创建表元数据
    users_table = TableMetadata(
        database="ods",
        name="users",
        description="用户基础信息表",
        table_type="EXTERNAL",
        columns=[
            ColumnMetadata(
                name="user_id",
                data_type=DataType.BIGINT,
                description="用户唯一标识",
                is_nullable=False,
                is_primary_key=True,
                sensitivity=SecurityLevel.CONFIDENTIAL
            ),
            ColumnMetadata(
                name="username",
                data_type=DataType.STRING,
                description="用户名",
                is_nullable=False,
                sensitivity=SecurityLevel.INTERNAL
            ),
            ColumnMetadata(
                name="email",
                data_type=DataType.STRING,
                description="邮箱地址",
                sensitivity=SecurityLevel.CONFIDENTIAL
            ),
            ColumnMetadata(
                name="phone",
                data_type=DataType.STRING,
                description="手机号",
                sensitivity=SecurityLevel.SECRET
            ),
            ColumnMetadata(
                name="created_at",
                data_type=DataType.TIMESTAMP,
                description="创建时间",
                is_partition_key=True
            ),
        ],
        owner="data_team",
        create_time=datetime.now(),
        update_time=datetime.now(),
        location="hdfs://namenode:9000/data/ods/users",
        format="parquet",
        partition_columns=["created_at"],
        tags=["用户", "核心表", "P0"]
    )
    
    # 注册数据库
    ods_db = DatabaseMetadata(
        name="ods",
        description="操作数据存储层",
        owner="data_platform",
        location="hdfs://namenode:9000/data/ods",
        tables=[users_table],
        tags=["ODS", "原始数据"]
    )
    
    manager.register_database(ods_db)
    
    # 生成数据字典
    print(manager.get_data_dictionary("ods", "users"))
    
    # 生成Hive DDL
    print("\n" + "="*50)
    print(manager.export_to_hive_metastore("ods", "users"))
```

---

## 第四章：数据血缘

### 4.1 数据血缘概念

数据血缘（Data Lineage）描述了数据从产生、流转、加工到最终使用的全生命周期路径，包括数据的来源、转换过程和去向。

```
┌─────────────────────────────────────────────────────────────┐
│                    数据血缘层级                              │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  1. 表级血缘（Table Level）                                 │
│     • 表与表之间的依赖关系                                  │
│     • 上游表 → 下游表                                       │
│                                                             │
│  2. 字段级血缘（Column Level）                              │
│     • 字段与字段之间的映射关系                              │
│     • 上游字段 → 下游字段                                   │
│                                                             │
│  3. 作业级血缘（Job Level）                                 │
│     • ETL作业之间的依赖关系                                 │
│     • 作业输入 → 作业输出                                   │
│                                                             │
│  4. 应用级血缘（Application Level）                         │
│     • 数据与业务应用的关联                                  │
│     • 报表、API、模型等                                     │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 4.2 血缘解析实现

```python
# lineage_parser.py
import re
from typing import List, Set, Dict, Optional
from dataclasses import dataclass, field
from enum import Enum

class LineageType(Enum):
    TABLE = "table"
    COLUMN = "column"
    JOB = "job"

@dataclass
class LineageNode:
    """血缘节点"""
    name: str
    node_type: str  # table, column, job
    database: Optional[str] = None
    schema: Optional[str] = None
    
    def __hash__(self):
        return hash(f"{self.database}.{self.schema}.{self.name}")
    
    def __eq__(self, other):
        return self.name == other.name and self.database == other.database

@dataclass
class LineageEdge:
    """血缘边"""
    source: LineageNode
    target: LineageNode
    transformation: str = ""  # 转换逻辑描述
    confidence: float = 1.0   # 置信度

@dataclass
class LineageGraph:
    """血缘图"""
    nodes: Set[LineageNode] = field(default_factory=set)
    edges: List[LineageEdge] = field(default_factory=list)
    
    def add_edge(self, source: LineageNode, target: LineageNode, transformation: str = ""):
        self.nodes.add(source)
        self.nodes.add(target)
        self.edges.append(LineageEdge(source, target, transformation))
    
    def get_upstream(self, node: LineageNode, depth: int = -1) -> List[LineageNode]:
        """获取上游节点"""
        upstream = []
        visited = set()
        
        def dfs(current: LineageNode, current_depth: int):
            if current_depth == 0 or current in visited:
                return
            visited.add(current)
            
            for edge in self.edges:
                if edge.target == current:
                    upstream.append(edge.source)
                    dfs(edge.source, current_depth - 1 if current_depth > 0 else -1)
        
        dfs(node, depth)
        return upstream
    
    def get_downstream(self, node: LineageNode, depth: int = -1) -> List[LineageNode]:
        """获取下游节点"""
        downstream = []
        visited = set()
        
        def dfs(current: LineageNode, current_depth: int):
            if current_depth == 0 or current in visited:
                return
            visited.add(current)
            
            for edge in self.edges:
                if edge.source == current:
                    downstream.append(edge.target)
                    dfs(edge.target, current_depth - 1 if current_depth > 0 else -1)
        
        dfs(node, depth)
        return downstream

class SQLLineageParser:
    """SQL血缘解析器"""
    
    def __init__(self):
        self.graph = LineageGraph()
    
    def parse_insert_sql(self, sql: str) -> LineageGraph:
        """解析INSERT SQL语句"""
        # 简化版解析，实际应使用SQL解析库如sqlparse
        
        # 提取目标表
        insert_match = re.search(r'INSERT\s+(?:INTO\s+)?([^\s(]+)', sql, re.IGNORECASE)
        if not insert_match:
            return self.graph
        
        target_table = self._parse_table_name(insert_match.group(1))
        
        # 提取源表（从SELECT语句）
        from_match = re.findall(r'FROM\s+([^\s,]+)', sql, re.IGNORECASE)
        join_match = re.findall(r'JOIN\s+([^\s]+)', sql, re.IGNORECASE)
        
        source_tables = []
        for table_str in from_match + join_match:
            source_tables.append(self._parse_table_name(table_str))
        
        # 构建血缘关系
        for source in source_tables:
            self.graph.add_edge(
                source=source,
                target=target_table,
                transformation="INSERT SELECT"
            )
        
        return self.graph
    
    def parse_create_view_sql(self, sql: str) -> LineageGraph:
        """解析CREATE VIEW语句"""
        view_match = re.search(r'CREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+([^\s(]+)', sql, re.IGNORECASE)
        if not view_match:
            return self.graph
        
        view_table = self._parse_table_name(view_match.group(1))
        
        # 提取源表
        from_match = re.findall(r'FROM\s+([^\s,]+)', sql, re.IGNORECASE)
        
        for table_str in from_match:
            source = self._parse_table_name(table_str)
            self.graph.add_edge(
                source=source,
                target=view_table,
                transformation="VIEW"
            )
        
        return self.graph
    
    def _parse_table_name(self, table_str: str) -> LineageNode:
        """解析表名"""
        parts = table_str.strip().replace('`', '').split('.')
        if len(parts) == 3:
            return LineageNode(name=parts[2], database=parts[0], schema=parts[1], node_type="table")
        elif len(parts) == 2:
            return LineageNode(name=parts[1], database=parts[0], node_type="table")
        else:
            return LineageNode(name=parts[0], node_type="table")

class SparkLineageExtractor:
    """Spark血缘提取器"""
    
    def __init__(self, spark_session):
        self.spark = spark_session
        self.graph = LineageGraph()
    
    def extract_from_dataframe(self, df, target_table: str):
        """从DataFrame提取血缘"""
        # 获取逻辑计划
        logical_plan = df._jdf.queryExecution().logical()
        
        # 递归解析计划树
        self._parse_plan_node(logical_plan, target_table)
        
        return self.graph
    
    def _parse_plan_node(self, node, target_table: str):
        """递归解析计划节点"""
        node_class = node.getClass().getSimpleName()
        
        if "Relation" in node_class:
            # 数据源节点
            source_table = self._extract_table_name(node)
            if source_table:
                self.graph.add_edge(
                    source=LineageNode(name=source_table, node_type="table"),
                    target=LineageNode(name=target_table, node_type="table"),
                    transformation=node_class
                )
        
        # 递归处理子节点
        if hasattr(node, 'children'):
            for child in node.children():
                self._parse_plan_node(child, target_table)
    
    def _extract_table_name(self, node) -> Optional[str]:
        """提取表名"""
        try:
            # 根据不同类型的Relation提取表名
            if hasattr(node, 'tableName'):
                return node.tableName()
            elif hasattr(node, 'options'):
                options = node.options()
                if 'path' in options:
                    return options['path']
            return None
        except:
            return None

# 使用示例
if __name__ == "__main__":
    # SQL血缘解析
    parser = SQLLineageParser()
    
    sql = """
    INSERT INTO dwd.fact_orders
    SELECT 
        o.order_id,
        o.user_id,
        u.username,
        o.amount,
        o.order_date
    FROM ods.orders o
    JOIN ods.users u ON o.user_id = u.user_id
    WHERE o.status = 'completed'
    """
    
    graph = parser.parse_insert_sql(sql)
    
    print("血缘关系:")
    for edge in graph.edges:
        print(f"{edge.source.database}.{edge.source.name} -> {edge.target.database}.{edge.target.name}")
    
    # 查询下游
    target = LineageNode(name="fact_orders", database="dwd", node_type="table")
    upstream = graph.get_upstream(target)
    print(f"\n上游表: {[f'{n.database}.{n.name}' for n in upstream]}")
```

---

## 第五章：数据安全

### 5.1 数据安全框架

```
┌─────────────────────────────────────────────────────────────┐
│                    数据安全框架                              │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  1. 身份认证（Authentication）                              │
│     • 用户名密码认证                                        │
│     • Kerberos认证                                          │
│     • LDAP/AD集成                                           │
│     • 双因素认证                                            │
│                                                             │
│  2. 访问控制（Authorization）                               │
│     • RBAC（基于角色的访问控制）                            │
│     • ABAC（基于属性的访问控制）                            │
│     • 行级/列级权限                                         │
│     • 数据脱敏                                              │
│                                                             │
│  3. 数据加密（Encryption）                                  │
│     • 传输加密（TLS/SSL）                                   │
│     • 存储加密（TDE）                                       │
│     • 列级加密                                              │
│     • 密钥管理                                              │
│                                                             │
│  4. 审计监控（Audit）                                       │
│     • 访问日志                                              │
│     • 操作审计                                              │
│     • 异常检测                                              │
│     • 合规报告                                              │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 5.2 数据脱敏

```python
# data_masking.py
import re
import hashlib
from typing import Optional
from enum import Enum

class MaskingType(Enum):
    FULL = "full"           # 完全脱敏
    PARTIAL = "partial"     # 部分脱敏
    HASH = "hash"           # 哈希脱敏
    SHUFFLE = "shuffle"     # 打乱脱敏
    FAKE = "fake"           # 伪造数据

class DataMasker:
    """数据脱敏器"""
    
    @staticmethod
    def mask_phone(phone: str, masking_type: MaskingType = MaskingType.PARTIAL) -> str:
        """手机号脱敏"""
        if not phone:
            return phone
        
        if masking_type == MaskingType.FULL:
            return "***********"
        elif masking_type == MaskingType.PARTIAL:
            # 保留前3位和后4位
            return phone[:3] + "****" + phone[-4:]
        elif masking_type == MaskingType.HASH:
            return hashlib.sha256(phone.encode()).hexdigest()[:16]
        return phone
    
    @staticmethod
    def mask_email(email: str, masking_type: MaskingType = MaskingType.PARTIAL) -> str:
        """邮箱脱敏"""
        if not email or "@" not in email:
            return email
        
        local, domain = email.split("@")
        
        if masking_type == MaskingType.FULL:
            return "****@" + domain
        elif masking_type == MaskingType.PARTIAL:
            # 保留首字母和域名
            if len(local) <= 2:
                return "*@" + domain
            return local[0] + "***" + local[-1] + "@" + domain
        elif masking_type == MaskingType.HASH:
            return hashlib.sha256(email.encode()).hexdigest()[:16]
        return email
    
    @staticmethod
    def mask_id_card(id_card: str, masking_type: MaskingType = MaskingType.PARTIAL) -> str:
        """身份证号脱敏"""
        if not id_card:
            return id_card
        
        if masking_type == MaskingType.FULL:
            return "******************"
        elif masking_type == MaskingType.PARTIAL:
            # 保留前6位和后4位
            return id_card[:6] + "********" + id_card[-4:]
        elif masking_type == MaskingType.HASH:
            return hashlib.sha256(id_card.encode()).hexdigest()[:16]
        return id_card
    
    @staticmethod
    def mask_name(name: str, masking_type: MaskingType = MaskingType.PARTIAL) -> str:
        """姓名脱敏"""
        if not name:
            return name
        
        if masking_type == MaskingType.FULL:
            return "**"
        elif masking_type == MaskingType.PARTIAL:
            if len(name) <= 1:
                return name
            elif len(name) == 2:
                return name[0] + "*"
            else:
                return name[0] + "*" * (len(name) - 2) + name[-1]
        return name
    
    @staticmethod
    def mask_bank_card(card: str, masking_type: MaskingType = MaskingType.PARTIAL) -> str:
        """银行卡号脱敏"""
        if not card:
            return card
        
        if masking_type == MaskingType.FULL:
            return "****************"
        elif masking_type == MaskingType.PARTIAL:
            # 保留前6位和后4位
            return card[:6] + "******" + card[-4:]
        return card
    
    @staticmethod
    def mask_address(address: str, masking_type: MaskingType = MaskingType.PARTIAL) -> str:
        """地址脱敏"""
        if not address:
            return address
        
        if masking_type == MaskingType.FULL:
            return "********"
        elif masking_type == MaskingType.PARTIAL:
            # 保留省市区，脱敏详细地址
            parts = address.split("省", 1)
            if len(parts) == 2:
                return parts[0] + "省********"
            parts = address.split("市", 1)
            if len(parts) == 2:
                return parts[0] + "市********"
            # 默认脱敏后半部分
            mid = len(address) // 2
            return address[:mid] + "****"
        return address

# Spark DataFrame脱敏
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

def create_masking_udf(masker_func, masking_type=MaskingType.PARTIAL):
    """创建脱敏UDF"""
    def mask_wrapper(value):
        if value is None:
            return None
        return masker_func(str(value), masking_type)
    return udf(mask_wrapper, StringType())

def apply_masking_rules(df, masking_rules: dict):
    """
    应用脱敏规则
    
    Args:
        df: Spark DataFrame
        masking_rules: 脱敏规则配置，如 {
            "phone": ("phone", MaskingType.PARTIAL),
            "email": ("email", MaskingType.PARTIAL),
            "id_card": ("id_card", MaskingType.FULL)
        }
    """
    result_df = df
    
    for column, (rule_type, masking_type) in masking_rules.items():
        if column not in df.columns:
            continue
        
        if rule_type == "phone":
            mask_udf = create_masking_udf(DataMasker.mask_phone, masking_type)
        elif rule_type == "email":
            mask_udf = create_masking_udf(DataMasker.mask_email, masking_type)
        elif rule_type == "id_card":
            mask_udf = create_masking_udf(DataMasker.mask_id_card, masking_type)
        elif rule_type == "name":
            mask_udf = create_masking_udf(DataMasker.mask_name, masking_type)
        elif rule_type == "bank_card":
            mask_udf = create_masking_udf(DataMasker.mask_bank_card, masking_type)
        elif rule_type == "address":
            mask_udf = create_masking_udf(DataMasker.mask_address, masking_type)
        else:
            continue
        
        result_df = result_df.withColumn(column, mask_udf(df[column]))
    
    return result_df

# 使用示例
if __name__ == "__main__":
    spark = SparkSession.builder.appName("DataMasking").getOrCreate()
    
    # 测试数据
    data = [
        ("张三", "13800138000", "zhangsan@example.com", "110101199001011234"),
        ("李四", "13900139000", "lisi@test.com", "310101199002021234"),
    ]
    df = spark.createDataFrame(data, ["name", "phone", "email", "id_card"])
    
    print("原始数据:")
    df.show(truncate=False)
    
    # 应用脱敏规则
    masking_rules = {
        "name": ("name", MaskingType.PARTIAL),
        "phone": ("phone", MaskingType.PARTIAL),
        "email": ("email", MaskingType.PARTIAL),
        "id_card": ("id_card", MaskingType.PARTIAL)
    }
    
    masked_df = apply_masking_rules(df, masking_rules)
    
    print("脱敏后数据:")
    masked_df.show(truncate=False)
```

---

## 第六章：数据标准与规范

### 6.1 数据标准体系

```
┌─────────────────────────────────────────────────────────────┐
│                    数据标准体系                              │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  1. 命名规范                                                │
│     • 数据库命名：ods/dwd/dws/ads                           │
│     • 表命名：{层级}_{主题}_{业务}_{周期}                    │
│     • 字段命名：小写下划线，业务含义清晰                     │
│                                                             │
│  2. 数据类型标准                                            │
│     • 数值型：TINYINT/SMALLINT/INT/BIGINT/DECIMAL           │
│     • 字符串：VARCHAR(长度)，避免CHAR                       │
│     • 时间型：DATE/TIMESTAMP，统一时区                      │
│                                                             │
│  3. 编码标准                                                │
│     • 字符集：UTF-8                                         │
│     • 日期格式：YYYY-MM-DD                                  │
│     • 时间格式：YYYY-MM-DD HH:MM:SS                         │
│                                                             │
│  4. 度量标准                                                │
│     • 金额：DECIMAL(18,2)                                   │
│     • 数量：BIGINT                                          │
│     • 比率：DECIMAL(5,4)                                    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 6.2 数据分层规范

```sql
-- ODS层（操作数据存储）
-- 特点：原始数据，与业务系统一致
CREATE TABLE ods.orders_di (
    order_id STRING COMMENT '订单ID',
    user_id STRING COMMENT '用户ID',
    amount DECIMAL(18,2) COMMENT '订单金额',
    status STRING COMMENT '订单状态',
    create_time TIMESTAMP COMMENT '创建时间',
    update_time TIMESTAMP COMMENT '更新时间',
    dt STRING COMMENT '数据日期'
)
COMMENT '订单表-增量'
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

-- DWD层（明细数据层）
-- 特点：清洗后的明细数据，轻度汇总
CREATE TABLE dwd.fact_orders_di (
    order_id STRING COMMENT '订单ID',
    user_id BIGINT COMMENT '用户ID',
    user_key BIGINT COMMENT '用户代理键',
    product_key BIGINT COMMENT '产品代理键',
    amount DECIMAL(18,2) COMMENT '订单金额',
    discount_amount DECIMAL(18,2) COMMENT '优惠金额',
    pay_amount DECIMAL(18,2) COMMENT '实付金额',
    status TINYINT COMMENT '订单状态：1-待支付 2-已支付 3-已发货 4-已完成 5-已取消',
    create_time TIMESTAMP COMMENT '创建时间',
    dt STRING COMMENT '数据日期'
)
COMMENT '订单事实表-增量'
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

-- DWS层（汇总数据层）
-- 特点：按维度轻度汇总
CREATE TABLE dws.user_order_stats_1d (
    user_key BIGINT COMMENT '用户代理键',
    order_count BIGINT COMMENT '订单数',
    order_amount DECIMAL(18,2) COMMENT '订单金额',
    pay_amount DECIMAL(18,2) COMMENT '实付金额',
    dt STRING COMMENT '统计日期'
)
COMMENT '用户订单日统计'
PARTITIONED BY (dt STRING)
STORED AS PARQUET;

-- ADS层（应用数据层）
-- 特点：面向应用场景的高度汇总数据
CREATE TABLE ads.user_rfm_model (
    user_key BIGINT COMMENT '用户代理键',
    recency INT COMMENT '最近购买天数',
    frequency INT COMMENT '购买频次',
    monetary DECIMAL(18,2) COMMENT '购买金额',
    r_score TINYINT COMMENT 'R评分',
    f_score TINYINT COMMENT 'F评分',
    m_score TINYINT COMMENT 'M评分',
    rfm_segment STRING COMMENT 'RFM分层',
    update_time TIMESTAMP COMMENT '更新时间'
)
COMMENT '用户RFM模型'
STORED AS PARQUET;
```

---

## 第七章：数据生命周期管理

### 7.1 生命周期策略

```
┌─────────────────────────────────────────────────────────────┐
│                    数据生命周期管理                          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  产生 ──→ 存储 ──→ 使用 ──→ 归档 ──→ 销毁                   │
│   │        │        │        │        │                     │
│   ▼        ▼        ▼        ▼        ▼                     │
│ ┌────┐  ┌────┐  ┌────┐  ┌────┐  ┌────┐                    │
│ │采集│  │分级│  │权限│  │压缩│  │脱敏│                    │
│ │验证│  │备份│  │监控│  │迁移│  │删除│                    │
│ └────┘  │加密│  │审计│  │冷存│  │证明│                    │
│         └────┘  └────┘  └────┘  └────┘                    │
│                                                             │
│  策略：                                                    │
│  • 热数据：SSD存储，快速访问                                │
│  • 温数据：HDD存储，定期访问                                │
│  • 冷数据：对象存储，低频访问                               │
│  • 冰数据：磁带/归档，合规保留                              │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 7.2 数据归档实现

```python
# data_lifecycle_manager.py
from datetime import datetime, timedelta
from typing import List, Dict
from dataclasses import dataclass
from enum import Enum

class DataTier(Enum):
    HOT = "hot"       # 热数据，最近7天
    WARM = "warm"     # 温数据，7-30天
    COLD = "cold"     # 冷数据，30-90天
    FROZEN = "frozen" # 冰数据，90天以上

@dataclass
class LifecyclePolicy:
    """生命周期策略"""
    table_name: str
    partition_column: str
    hot_days: int = 7
    warm_days: int = 30
    cold_days: int = 90
    archive_days: int = 365
    
    def get_tier(self, partition_date: datetime) -> DataTier:
        """获取数据分层"""
        days_old = (datetime.now() - partition_date).days
        
        if days_old <= self.hot_days:
            return DataTier.HOT
        elif days_old <= self.warm_days:
            return DataTier.WARM
        elif days_old <= self.cold_days:
            return DataTier.COLD
        else:
            return DataTier.FROZEN

class DataLifecycleManager:
    """数据生命周期管理器"""
    
    def __init__(self, spark_session):
        self.spark = spark_session
        self.policies: Dict[str, LifecyclePolicy] = {}
    
    def register_policy(self, policy: LifecyclePolicy):
        """注册生命周期策略"""
        self.policies[policy.table_name] = policy
    
    def analyze_partitions(self, table_name: str) -> List[Dict]:
        """分析表分区情况"""
        if table_name not in self.policies:
            raise ValueError(f"No lifecycle policy for table: {table_name}")
        
        policy = self.policies[table_name]
        
        # 获取分区信息
        partitions = self.spark.sql(f"""
            SHOW PARTITIONS {table_name}
        """).collect()
        
        partition_stats = []
        for part in partitions:
            partition_value = part[0]
            # 解析分区值
            date_str = partition_value.replace(f"{policy.partition_column}=", "")
            partition_date = datetime.strptime(date_str, "%Y-%m-%d")
            
            # 获取分区大小
            size_df = self.spark.sql(f"""
                SELECT 
                    COUNT(*) as row_count,
                    SUM(1) as file_count
                FROM {table_name}
                WHERE {policy.partition_column} = '{date_str}'
            """)
            stats = size_df.collect()[0]
            
            tier = policy.get_tier(partition_date)
            
            partition_stats.append({
                "partition": partition_value,
                "date": date_str,
                "tier": tier.value,
                "row_count": stats["row_count"],
                "days_old": (datetime.now() - partition_date).days
            })
        
        return partition_stats
    
    def archive_partition(self, table_name: str, partition_value: str, 
                         target_path: str, compression: str = "zstd"):
        """归档分区"""
        policy = self.policies[table_name]
        date_str = partition_value.replace(f"{policy.partition_column}=", "")
        
        # 读取分区数据
        df = self.spark.sql(f"""
            SELECT * FROM {table_name}
            WHERE {policy.partition_column} = '{date_str}'
        """)
        
        # 写入归档路径，使用高压缩比
        archive_file = f"{target_path}/{table_name}/{partition_value}.parquet.{compression}"
        
        df.write \
            .option("compression", compression) \
            .parquet(archive_file)
        
        # 删除原分区
        self.spark.sql(f"""
            ALTER TABLE {table_name} DROP IF EXISTS PARTITION ({partition_value})
        """)
        
        return archive_file
    
    def compact_small_files(self, table_name: str, partition_value: str = None,
                           target_file_size: str = "128MB"):
        """合并小文件"""
        if partition_value:
            df = self.spark.sql(f"""
                SELECT * FROM {table_name}
                WHERE {partition_value}
            """)
            
            # 重新写入，合并小文件
            df.coalesce(10).write \
                .option("maxRecordsPerFile", 1000000) \
                .insertInto(table_name, overwrite=True)
        else:
            # 全表合并
            df = self.spark.table(table_name)
            df.write \
                .option("maxRecordsPerFile", 1000000) \
                .insertInto(table_name, overwrite=True)
    
    def generate_lifecycle_report(self) -> Dict:
        """生成生命周期报告"""
        report = {
            "generated_at": datetime.now().isoformat(),
            "tables": []
        }
        
        for table_name, policy in self.policies.items():
            try:
                partitions = self.analyze_partitions(table_name)
                
                tier_distribution = {}
                total_rows = 0
                for part in partitions:
                    tier = part["tier"]
                    tier_distribution[tier] = tier_distribution.get(tier, 0) + part["row_count"]
                    total_rows += part["row_count"]
                
                report["tables"].append({
                    "table_name": table_name,
                    "total_partitions": len(partitions),
                    "total_rows": total_rows,
                    "tier_distribution": tier_distribution,
                    "recommendations": self._generate_recommendations(partitions, policy)
                })
            except Exception as e:
                report["tables"].append({
                    "table_name": table_name,
                    "error": str(e)
                })
        
        return report
    
    def _generate_recommendations(self, partitions: List[Dict], 
                                  policy: LifecyclePolicy) -> List[str]:
        """生成优化建议"""
        recommendations = []
        
        frozen_count = sum(1 for p in partitions if p["tier"] == "frozen")
        if frozen_count > 10:
            recommendations.append(
                f"有{frozen_count}个冻结分区，建议归档到冷存储"
            )
        
        small_partitions = [p for p in partitions if p["row_count"] < 10000]
        if len(small_partitions) > 5:
            recommendations.append(
                f"有{len(small_partitions)}个小分区，建议合并"
            )
        
        return recommendations

# 使用示例
if __name__ == "__main__":
    from pyspark.sql import SparkSession
    
    spark = SparkSession.builder \
        .appName("DataLifecycleManager") \
        .getOrCreate()
    
    manager = DataLifecycleManager(spark)
    
    # 注册生命周期策略
    manager.register_policy(LifecyclePolicy(
        table_name="ods.orders",
        partition_column="dt",
        hot_days=7,
        warm_days=30,
        cold_days=90,
        archive_days=365
    ))
    
    # 生成报告
    report = manager.generate_lifecycle_report()
    print(report)
```

---

## 第八章：数据治理工具

### 8.1 开源工具对比

| 工具 | 类型 | 特点 | 适用场景 |
|------|------|------|----------|
| **Apache Atlas** | 元数据/血缘 | 与Hadoop生态深度集成 | 大数据平台 |
| **DataHub** | 元数据/血缘 | 现代架构，扩展性强 | 云原生环境 |
| **Amundsen** | 数据发现 | Lyft开源，搜索体验好 | 数据发现 |
| **OpenMetadata** | 全功能 | 一站式数据治理 | 中小企业 |
| **Great Expectations** | 数据质量 | 灵活的质量检查 | 数据质量 |

### 8.2 Apache Atlas 示例

```bash
# Atlas 安装
wget https://dlcdn.apache.org/atlas/2.3.0/apache-atlas-2.3.0-sources.tar.gz
tar -xzf apache-atlas-2.3.0-sources.tar.gz
cd apache-atlas-2.3.0

# 编译
export MAVEN_OPTS="-Xms2g -Xmx2g"
mvn clean -DskipTests package -Pdist,embedded-hbase-solr

# 启动
cd distro/target/apache-atlas-2.3.0-server/apache-atlas-2.3.0
bin/atlas_start.py

# 访问
http://localhost:21000
# 默认用户名: admin 密码: admin
```

```python
# Atlas API 使用示例
from atlasclient.client import Atlas

# 连接Atlas
client = Atlas('http://localhost:21000', username='admin', password='admin')

# 创建实体
table_entity = {
    "typeName": "hive_table",
    "attributes": {
        "name": "users",
        "qualifiedName": "default.users@cluster",
        "owner": "hive",
        "description": "用户表",
        "createTime": 1640000000000,
        "lastAccessTime": 1640000000000,
        "retention": 0,
        "tableType": "MANAGED_TABLE",
        "temporary": False
    }
}

# 注册实体
client.entity_post.create(data={"entities": [table_entity]})

# 搜索实体
search_results = client.search_basic(
    query="users",
    typeName="hive_table"
)

# 创建血缘关系
lineage = {
    "typeName": "Process",
    "attributes": {
        "name": "ETL Job",
        "qualifiedName": "etl_job_001@cluster",
        "inputs": [{"guid": "input_table_guid"}],
        "outputs": [{"guid": "output_table_guid"}],
        "operationType": "ETL",
        "description": "数据ETL处理"
    }
}
```

---

## 第九章：最佳实践

### 9.1 数据治理实施路线图

```
┌─────────────────────────────────────────────────────────────┐
│                    数据治理实施路线图                        │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  第一阶段：基础建设（1-3个月）                              │
│  ├── 成立数据治理委员会                                     │
│  ├── 制定数据治理制度和规范                                 │
│  ├── 梳理数据资产清单                                       │
│  └── 部署基础治理工具                                       │
│                                                             │
│  第二阶段：核心建设（3-6个月）                              │
│  ├── 建立数据质量标准                                       │
│  ├── 实施元数据管理                                         │
│  ├── 建设数据血缘                                           │
│  └── 开展数据安全治理                                       │
│                                                             │
│  第三阶段：深化应用（6-12个月）                             │
│  ├── 数据质量监控体系                                       │
│  ├── 自动化数据治理                                         │
│  ├── 数据价值评估                                           │
│  └── 持续优化改进                                           │
│                                                             │
│  第四阶段：持续运营（长期）                                 │
│  ├── 数据文化推广                                           │
│  ├── 治理效果评估                                           │
│  ├── 新技术应用                                             │
│  └── 体系持续完善                                           │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 9.2 关键成功因素

```
┌─────────────────────────────────────────────────────────────┐
│                    数据治理成功因素                          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  1. 高层支持                                                │
│     • 数据治理需要自上而下的推动                            │
│     • 获得足够的资源和预算                                  │
│     • 纳入组织绩效考核                                      │
│                                                             │
│  2. 业务驱动                                                │
│     • 从业务痛点出发                                        │
│     • 体现数据治理的业务价值                                │
│     • 业务部门的积极参与                                    │
│                                                             │
│  3. 技术支撑                                                │
│     • 选择合适的工具平台                                    │
│     • 与现有架构集成                                        │
│     • 自动化和智能化                                        │
│                                                             │
│  4. 持续运营                                                │
│     • 建立长效机制                                          │
│     • 定期评估和改进                                        │
│     • 培养数据文化                                          │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 9.3 学习路径

```
┌─────────────────────────────────────────────────────────────┐
│                    数据治理学习路径                          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  初级                                                        │
│  ├── 理解数据治理基本概念和价值                             │
│  ├── 了解数据质量维度                                       │
│  ├── 掌握元数据管理基础                                     │
│  └── 熟悉数据安全基本原则                                   │
│                                                             │
│  中级                                                        │
│  ├── 深入掌握数据质量管理方法                               │
│  ├── 能够设计和实施元数据管理                               │
│  ├── 理解数据血缘追踪技术                                   │
│  ├── 掌握数据脱敏和加密技术                                 │
│  └── 熟悉主流数据治理工具                                   │
│                                                             │
│  高级                                                        │
│  ├── 能够设计数据治理体系                                   │
│  ├── 掌握数据标准制定方法                                   │
│  ├── 能够进行数据治理规划                                   │
│  ├── 理解数据生命周期管理                                   │
│  └── 具备数据治理工具开发能力                               │
│                                                             │
│  专家                                                        │
│  ├── 企业级数据治理架构设计                                 │
│  ├── 数据治理体系建设                                       │
│  ├── 数据治理与业务融合                                     │
│  ├── 数据价值评估与运营                                     │
│  └── 行业数据治理最佳实践                                   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
