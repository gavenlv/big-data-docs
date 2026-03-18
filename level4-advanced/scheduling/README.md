# 大数据调度系统 - 从零基础到专家

## 目录

- [第一章：调度系统概述](#第一章调度系统概述)
- [第二章：Apache Airflow](#第二章apache-airflow)
- [第三章：Azkaban](#第三章azkaban)
- [第四章：Oozie](#第四章oozie)
- [第五章：DolphinScheduler](#第五章dolphinscheduler)
- [第六章：XXL-JOB](#第六章xxl-job)
- [第七章：调度系统选型与对比](#第七章调度系统选型与对比)
- [第八章：最佳实践](#第八章最佳实践)

---

## 第一章：调度系统概述

### 1.1 什么是调度系统

调度系统（Workflow Scheduler）是用于管理和执行定时任务、工作流的平台。在大数据场景中，调度系统负责协调各种数据处理任务的执行顺序、依赖关系和运行时间。

### 1.2 调度系统解决的问题

1. **任务依赖管理**：处理任务间的复杂依赖关系
2. **定时执行**：按指定时间周期自动执行任务
3. **资源管理**：合理分配计算资源
4. **容错处理**：失败重试、告警通知
5. **监控运维**：任务状态监控和日志管理

### 1.3 调度系统的核心功能

```
┌─────────────────────────────────────────────────────────────┐
│                    调度系统核心功能                          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐         │
│  │ 任务编排    │  │ 定时调度    │  │ 依赖管理    │         │
│  │             │  │             │  │             │         │
│  │ • DAG定义   │  │ • Cron表达式│  │ • 任务依赖  │         │
│  │ • 工作流设计│  │ • 事件触发  │  │ • 跨DAG依赖 │         │
│  │ • 参数传递  │  │ • 补数机制  │  │ • 动态依赖  │         │
│  └─────────────┘  └─────────────┘  └─────────────┘         │
│                                                             │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐         │
│  │ 资源管理    │  │ 容错处理    │  │ 监控告警    │         │
│  │             │  │             │  │             │         │
│  │ • 并发控制  │  │ • 失败重试  │  │ • 状态监控  │         │
│  │ • 优先级    │  │ • 超时处理  │  │ • 日志查看  │         │
│  │ • 资源隔离  │  │ • 告警通知  │  │ • 性能指标  │         │
│  └─────────────┘  └─────────────┘  └─────────────┘         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.4 调度系统在大数据中的位置

```
┌─────────────────────────────────────────────────────────────┐
│                    大数据平台架构                            │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   数据应用层                         │   │
│  │     (BI报表 / 数据大屏 / 机器学习 / 推荐系统)        │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│  ┌────────────────────────┼─────────────────────────────┐   │
│  │                        ▼                             │   │
│  │  ┌─────────────────────────────────────────────────┐ │   │
│  │  │              调度系统 (Airflow/DolphinScheduler)│ │   │
│  │  │                                                 │ │   │
│  │  │   ETL任务 → 数据仓库 → 数据湖 → 报表生成        │ │   │
│  │  └─────────────────────────────────────────────────┘ │   │
│  │                        │                             │   │
│  └────────────────────────┼─────────────────────────────┘   │
│                           │                                 │
│  ┌────────────────────────┼─────────────────────────────┐   │
│  │                        ▼                             │   │
│  │  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐ │   │
│  │  │ 数据采集 │ │ 数据存储 │ │ 数据计算 │ │ 数据服务 │ │   │
│  │  │(Flume/   │ │(HDFS/    │ │(Spark/   │ │(Presto/  │ │   │
│  │  │ Kafka)   │ │ Hive)    │ │ Flink)   │ │ ClickHouse│ │   │
│  │  └──────────┘ └──────────┘ └──────────┘ └──────────┘ │   │
│  │                                                      │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第二章：Apache Airflow

### 2.1 Airflow 概述

Apache Airflow 是Airbnb开源的分布式任务调度系统，使用Python代码定义工作流（DAG），具有强大的扩展性和灵活性。

**核心特点：**
- 代码即配置（DAG as Code）
- 丰富的Operator生态
- 强大的Web UI
- 支持分布式执行

### 2.2 核心概念

```
┌─────────────────────────────────────────────────────────────┐
│                   Apache Airflow 架构                        │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   Web Server                         │   │
│  │         (Flask应用，提供UI和REST API)                │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│  ┌────────────────────────┼─────────────────────────────┐   │
│  │                        ▼                             │   │
│  │  ┌─────────────────────────────────────────────────┐ │   │
│  │  │              Scheduler (调度器)                  │ │   │
│  │  │     (解析DAG → 生成任务实例 → 调度执行)          │ │   │
│  │  └─────────────────────────────────────────────────┘ │   │
│  │                        │                             │   │
│  │                        ▼                             │   │
│  │  ┌─────────────────────────────────────────────────┐ │   │
│  │  │              Executor (执行器)                   │ │   │
│  │  │  ┌─────────┐ ┌─────────┐ ┌─────────┐           │ │   │
│  │  │  │ Sequential│ │ Local   │ │ Celery  │           │ │   │
│  │  │  │ (单线程) │ │ (多进程) │ │ (分布式) │           │ │   │
│  │  │  └─────────┘ └─────────┘ └─────────┘           │ │   │
│  │  └─────────────────────────────────────────────────┘ │   │
│  │                        │                             │   │
│  │                        ▼                             │   │
│  │  ┌─────────────────────────────────────────────────┐ │   │
│  │  │              Worker (工作节点)                   │ │   │
│  │  │         (执行实际的任务)                         │ │   │
│  │  └─────────────────────────────────────────────────┘ │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              Metadata Database (PostgreSQL/MySQL)    │   │
│  │         (存储DAG、任务实例、执行状态等元数据)        │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

**核心概念：**
- **DAG（有向无环图）**：工作流的定义，包含任务和依赖关系
- **Operator**：任务类型，定义具体执行的操作
- **Task**：DAG中的节点，Operator的实例
- **Task Instance**：任务的某次执行实例

### 2.3 安装与配置

```bash
# 使用 pip 安装
pip install apache-airflow

# 设置环境变量
export AIRFLOW_HOME=~/airflow

# 初始化数据库
airflow db init

# 创建用户
airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com \
    --password admin

# 启动 Web Server
airflow webserver --port 8080

# 启动 Scheduler（另一个终端）
airflow scheduler
```

**Docker Compose 部署：**
```yaml
version: '3.8'
services:
  postgres:
    image: postgres:13
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow

  redis:
    image: redis:latest

  airflow-webserver:
    image: apache/airflow:2.7.0
    command: webserver
    ports:
      - "8080:8080"
    environment:
      AIRFLOW__CORE__EXECUTOR: CeleryExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
    volumes:
      - ./dags:/opt/airflow/dags
      - ./logs:/opt/airflow/logs
      - ./plugins:/opt/airflow/plugins

  airflow-scheduler:
    image: apache/airflow:2.7.0
    command: scheduler
    environment:
      AIRFLOW__CORE__EXECUTOR: CeleryExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow

  airflow-worker:
    image: apache/airflow:2.7.0
    command: celery worker
    environment:
      AIRFLOW__CORE__EXECUTOR: CeleryExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
```

### 2.4 DAG 开发

```python
# dags/example_dag.py
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

# 默认参数
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email': ['alert@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# 定义DAG
dag = DAG(
    'example_data_pipeline',
    default_args=default_args,
    description='A simple data pipeline example',
    schedule_interval=timedelta(days=1),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'data_pipeline'],
)

# 任务1：数据抽取
def extract_data(**kwargs):
    """从API抽取数据"""
    import requests
    import json
    
    url = 'https://api.example.com/data'
    response = requests.get(url)
    data = response.json()
    
    # 保存到XCom供下游任务使用
    kwargs['ti'].xcom_push(key='raw_data', value=json.dumps(data))
    return f"Extracted {len(data)} records"

extract_task = PythonOperator(
    task_id='extract_data',
    python_callable=extract_data,
    dag=dag,
)

# 任务2：数据转换
def transform_data(**kwargs):
    """转换数据"""
    import json
    
    ti = kwargs['ti']
    raw_data = ti.xcom_pull(task_ids='extract_data', key='raw_data')
    data = json.loads(raw_data)
    
    # 数据清洗和转换
    transformed = []
    for record in data:
        transformed.append({
            'id': record['id'],
            'name': record['name'].strip().upper(),
            'amount': float(record['amount']),
            'date': record['timestamp'][:10]
        })
    
    ti.xcom_push(key='transformed_data', value=json.dumps(transformed))
    return f"Transformed {len(transformed)} records"

transform_task = PythonOperator(
    task_id='transform_data',
    python_callable=transform_data,
    dag=dag,
)

# 任务3：数据加载到数据库
load_task = PostgresOperator(
    task_id='load_to_postgres',
    postgres_conn_id='postgres_default',
    sql="""
        INSERT INTO sales_summary (date, total_amount, record_count)
        SELECT 
            date,
            SUM(amount) as total_amount,
            COUNT(*) as record_count
        FROM temp_data
        GROUP BY date;
    """,
    dag=dag,
)

# 任务4：数据验证
validate_task = BashOperator(
    task_id='validate_data',
    bash_command='''
        count=$(psql -c "SELECT COUNT(*) FROM sales_summary WHERE date = '{{ ds }}'" -t)
        if [ $count -eq 0 ]; then
            echo "Validation failed: No data for {{ ds }}"
            exit 1
        fi
        echo "Validation passed: $count records found"
    ''',
    dag=dag,
)

# 定义依赖关系
extract_task >> transform_task >> load_task >> validate_task
```

### 2.5 高级特性

```python
# 动态任务生成
from airflow.decorators import dag, task
from pendulum import datetime

@dag(
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
)
def dynamic_tasks_example():
    
    @task
    def process_table(table_name: str):
        print(f"Processing table: {table_name}")
        # 处理逻辑
        return f"Processed {table_name}"
    
    # 动态生成任务
    tables = ['users', 'orders', 'products', 'sales']
    for table in tables:
        process_table(table)

dynamic_tasks_example()

# TaskGroup：任务分组
from airflow.utils.task_group import TaskGroup

with DAG('task_group_example', ...) as dag:
    
    start = DummyOperator(task_id='start')
    
    with TaskGroup('etl_process', tooltip='ETL Tasks') as etl_group:
        extract = BashOperator(task_id='extract', bash_command='echo extract')
        transform = BashOperator(task_id='transform', bash_command='echo transform')
        load = BashOperator(task_id='load', bash_command='echo load')
        extract >> transform >> load
    
    with TaskGroup('validation', tooltip='Validation Tasks') as validation_group:
        check_count = BashOperator(task_id='check_count', bash_command='echo check')
        check_quality = BashOperator(task_id='check_quality', bash_command='echo quality')
        check_count >> check_quality
    
    end = DummyOperator(task_id='end')
    
    start >> etl_group >> validation_group >> end

# 分支和条件
from airflow.operators.python import BranchPythonOperator

def branch_logic(**kwargs):
    """根据条件选择分支"""
    execution_date = kwargs['execution_date']
    if execution_date.weekday() < 5:  # 工作日
        return 'weekday_task'
    else:  # 周末
        return 'weekend_task'

branch_task = BranchPythonOperator(
    task_id='branch_task',
    python_callable=branch_logic,
    dag=dag,
)

weekday_task = BashOperator(task_id='weekday_task', bash_command='echo weekday', dag=dag)
weekend_task = BashOperator(task_id='weekend_task', bash_command='echo weekend', dag=dag)

branch_task >> [weekday_task, weekend_task]
```

---

## 第三章：Azkaban

### 3.1 Azkaban 概述

Azkaban 是LinkedIn开源的批处理工作流调度系统，通过Web界面管理作业依赖和调度，支持Hadoop生态系统的任务调度。

**核心特点：**
- 基于Web的界面管理
- 简单的作业依赖定义
- 支持工作流可视化
- 权限管理

### 3.2 核心架构

```
┌─────────────────────────────────────────────────────────────┐
│                    Azkaban 架构                              │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   Azkaban Web Server                 │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│  │  │   Web UI    │  │   Project   │  │   Schedule  │ │   │
│  │  │             │  │   Manager   │  │   Manager   │ │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘ │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   Azkaban Executor Server            │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│  │  │   Job       │  │   Flow      │  │   Job       │ │   │
│  │  │   Runner    │  │   Runner    │  │   Type      │ │   │
│  │  │             │  │             │  │   Plugins   │ │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘ │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   MySQL Database                     │   │
│  │         (存储项目、工作流、执行历史等)               │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 3.3 安装与配置

```bash
# 下载 Azkaban
git clone https://github.com/azkaban/azkaban.git
cd azkaban
./gradlew build installDist

# 配置 Web Server
cd azkaban-web-server/build/install/azkaban-web-server
mkdir -p conf
cat > conf/azkaban.properties << 'EOF'
# 数据库配置
azkaban.name=Test
azkaban.label=My Local Azkaban
azkaban.color=#FF3601
azkaban.default.servlet.path=/index
web.resource.dir=web/
default.timezone.id=Asia/Shanghai

# MySQL配置
database.type=mysql
mysql.port=3306
mysql.host=localhost
mysql.database=azkaban
mysql.user=azkaban
mysql.password=azkaban
mysql.numconnections=100

# Executor配置
executor.port=12321
EOF

# 配置 Executor Server
cd azkaban-exec-server/build/install/azkaban-exec-server
mkdir -p conf
cat > conf/azkaban.properties << 'EOF'
azkaban.name=Test
azkaban.label=My Local Azkaban
default.timezone.id=Asia/Shanghai

# MySQL配置
database.type=mysql
mysql.port=3306
mysql.host=localhost
mysql.database=azkaban
mysql.user=azkaban
mysql.password=azkaban
mysql.numconnections=100

# Executor配置
executor.port=12321
executor.maxThreads=50
EOF

# 启动服务
# 1. 启动 Executor
azkaban-exec-server/build/install/azkaban-exec-server/bin/start-exec.sh

# 2. 激活 Executor
curl -G "localhost:12321/executor?action=activate" && echo

# 3. 启动 Web Server
azkaban-web-server/build/install/azkaban-web-server/bin/start-web.sh
```

### 3.4 工作流定义

```bash
# 项目结构
my_project/
├── job1.job
├── job2.job
├── job3.job
└── flow20.project

# flow20.project
azkaban-flow-version: 2.0

# job1.job - 命令类型
type=command
command=echo "Job 1 started"
command.1=python /path/to/extract_data.py

# job2.job - 依赖job1
type=command
dependencies=job1
command=hive -f /path/to/transform.hql

# job3.job - 依赖job2
type=command
dependencies=job2
command=spark-submit --class MyApp /path/to/app.jar

# 带参数的作业
type=command
dependencies=job1
command=python process.py ${date} ${region}
parameters.date=${azkaban.flow.start.year}-${azkaban.flow.start.month}-${azkaban.flow.start.day}
parameters.region=US
```

### 3.5 高级特性

```bash
# 条件工作流
# job2.job
type=command
dependencies=job1
condition=${job1:status} == 'SUCCEEDED' && ${job1:param} > 100
command=echo "Job 2 executed"

# 内嵌工作流
# flow.job
type=flow
dependencies=job1
flow.name=sub_flow

# 定时调度
# 通过Web UI配置Cron表达式
# 0 0 2 * * ?  # 每天凌晨2点

# 告警配置
# 在azkaban.properties中配置
job.failure.email=alert@example.com
job.success.email=
```

---

## 第四章：Oozie

### 4.1 Oozie 概述

Oozie 是Apache开源的Hadoop工作流调度系统，专为Hadoop生态系统设计，支持MapReduce、Pig、Hive等Hadoop任务的调度。

**核心特点：**
- 与Hadoop深度集成
- 基于XML定义工作流
- 支持Coordinator定时调度
- 支持Bundle批量管理

### 4.2 核心架构

```
┌─────────────────────────────────────────────────────────────┐
│                    Oozie 架构                                │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   Oozie Server                       │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│  │  │   Workflow  │  │  Coordinator│  │   Bundle    │ │   │
│  │  │   Engine    │  │   Engine    │  │   Engine    │ │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘ │   │
│  │         │                │                │          │   │
│  │         └────────────────┼────────────────┘          │   │
│  │                          ▼                           │   │
│  │  ┌─────────────────────────────────────────────────┐ │   │
│  │  │              Command Queue & Executor            │ │   │
│  │  └─────────────────────────────────────────────────┘ │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│           ┌───────────────┼───────────────┐                 │
│           ▼               ▼               ▼                 │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐         │
│  │  MapReduce  │  │    Hive     │  │    Spark    │         │
│  │    Job      │  │    Job      │  │    Job      │         │
│  └─────────────┘  └─────────────┘  └─────────────┘         │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              Shared Library (HDFS)                   │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 4.3 安装与配置

```bash
# 下载 Oozie
wget https://dlcdn.apache.org/oozie/5.2.1/oozie-5.2.1.tar.gz
tar -xzf oozie-5.2.1.tar.gz
cd oozie-5.2.1

# 编译
bin/mkdistro.sh -DskipTests

# 配置
cd distro/target/oozie-5.2.1-distro/oozie-5.2.1
mkdir -p libext

# 下载依赖包到 libext
# - ExtJS
# - JDBC drivers

# 配置 oozie-site.xml
cat > conf/oozie-site.xml << 'EOF'
<configuration>
    <property>
        <name>oozie.service.JPAService.jdbc.driver</name>
        <value>org.apache.derby.jdbc.EmbeddedDriver</value>
    </property>
    <property>
        <name>oozie.service.JPAService.jdbc.url</name>
        <value>jdbc:derby:${oozie.data.dir}/${oozie.db.schema.name}-db;create=true</value>
    </property>
    <property>
        <name>oozie.service.HadoopAccessorService.hadoop.configurations</name>
        <value>*=/etc/hadoop/conf</value>
    </property>
</configuration>

# 初始化数据库
bin/ooziedb.sh create -sqlfile oozie.sql -run

# 启动 Oozie
bin/oozied.sh start

# 检查状态
bin/oozie admin -oozie http://localhost:11000/oozie -status
```

### 4.4 工作流定义

```xml
<!-- workflow.xml -->
<workflow-app xmlns="uri:oozie:workflow:1.0" name="example-workflow">
    
    <!-- 开始节点 -->
    <start to="extract-data"/>
    
    <!-- 数据抽取 -->
    <action name="extract-data">
        <sqoop xmlns="uri:oozie:sqoop-action:0.4">
            <job-tracker>${jobTracker}</job-tracker>
            <name-node>${nameNode}</name-node>
            <command>import --connect jdbc:mysql://dbhost/mydb --table users --target-dir /data/users</command>
        </sqoop>
        <ok to="transform-data"/>
        <error to="fail"/>
    </action>
    
    <!-- 数据转换 -->
    <action name="transform-data">
        <hive xmlns="uri:oozie:hive-action:0.5">
            <job-tracker>${jobTracker}</job-tracker>
            <name-node>${nameNode}</name-node>
            <script>transform.hql</script>
            <param>INPUT=/data/users</param>
            <param>OUTPUT=/data/users_transformed</param>
        </hive>
        <ok to="load-data"/>
        <error to="fail"/>
    </action>
    
    <!-- 数据加载 -->
    <action name="load-data">
        <spark xmlns="uri:oozie:spark-action:0.2">
            <job-tracker>${jobTracker}</job-tracker>
            <name-node>${nameNode}</name-node>
            <master>yarn</master>
            <mode>cluster</mode>
            <name>Load Data Job</name>
            <class>com.example.LoadData</class>
            <jar>/lib/myapp.jar</jar>
            <arg>/data/users_transformed</arg>
            <arg>/data/final_output</arg>
        </spark>
        <ok to="end"/>
        <error to="fail"/>
    </action>
    
    <!-- 失败处理 -->
    <kill name="fail">
        <message>Workflow failed, error message[${wf:errorMessage(wf:lastErrorNode())}]</message>
    </kill>
    
    <!-- 结束节点 -->
    <end name="end"/>
</workflow-app>
```

```xml
<!-- coordinator.xml -->
<coordinator-app name="daily-etl" 
                 frequency="${coord:days(1)}"
                 start="${startTime}" 
                 end="${endTime}" 
                 timezone="UTC"
                 xmlns="uri:oozie:coordinator:0.4">
    
    <action>
        <workflow>
            <app-path>${workflowAppUri}</app-path>
            <configuration>
                <property>
                    <name>jobTracker</name>
                    <value>${jobTracker}</value>
                </property>
                <property>
                    <name>nameNode</name>
                    <value>${nameNode}</value>
                </property>
                <property>
                    <name>date</name>
                    <value>${coord:formatTime(coord:actualTime(), 'yyyy-MM-dd')}</value>
                </property>
            </configuration>
        </workflow>
    </action>
</coordinator-app>
```

### 4.5 提交和监控

```bash
# 上传工作流到HDFS
hdfs dfs -mkdir -p /user/oozie/workflows/example
hdfs dfs -put workflow.xml /user/oozie/workflows/example/
hdfs dfs -put coordinator.xml /user/oozie/workflows/example/

# 提交工作流
oozie job -oozie http://localhost:11000/oozie -config job.properties -run

# 提交Coordinator
oozie job -oozie http://localhost:11000/oozie -config coord.properties -run

# 查看作业状态
oozie job -oozie http://localhost:11000/oozie -info <job-id>

# 杀死作业
oozie job -oozie http://localhost:11000/oozie -kill <job-id>

# 查看日志
oozie job -oozie http://localhost:11000/oozie -log <job-id>
```

---

## 第五章：DolphinScheduler

### 5.1 DolphinScheduler 概述

Apache DolphinScheduler（原EasyScheduler）是Apache开源的分布式易扩展的可视化DAG工作流任务调度系统，专为大数据场景设计。

**核心特点：**
- 可视化DAG拖拽设计
- 丰富的任务类型支持
- 高可靠和高性能
- 支持多租户和资源隔离

### 5.2 核心架构

```
┌─────────────────────────────────────────────────────────────┐
│                Apache DolphinScheduler 架构                  │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   API Server                         │   │
│  │         (REST API接口，前后端交互)                   │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│  ┌────────────────────────┼─────────────────────────────┐   │
│  │                        ▼                             │   │
│  │  ┌─────────────────────────────────────────────────┐ │   │
│  │  │              UI (Vue.js)                         │ │   │
│  │  │     (可视化DAG设计、任务监控、告警配置)          │ │   │
│  │  └─────────────────────────────────────────────────┘ │   │
│  └──────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              Master Server                           │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│  │  │   DAG       │  │   Task      │  │   Command   │ │   │
│  │  │   Splitter  │  │   Queue     │  │   Consumer  │ │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘ │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              Worker Server                           │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│  │  │   Task      │  │   Logger    │  │   Alert     │ │   │
│  │  │   Executor  │  │   Service   │  │   Sender    │ │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘ │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              Registry (ZooKeeper)                    │   │
│  │         (集群管理和容错)                             │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 5.3 安装与配置

```bash
# 下载 DolphinScheduler
wget https://dlcdn.apache.org/dolphinscheduler/3.2.0/apache-dolphinscheduler-3.2.0-bin.tar.gz
tar -xzf apache-dolphinscheduler-3.2.0-bin.tar.gz
cd apache-dolphinscheduler-3.2.0-bin

# 配置数据库（PostgreSQL/MySQL）
cat > bin/env/dolphinscheduler_env.sh << 'EOF'
export DATABASE=${DATABASE:-postgresql}
export SPRING_PROFILES_ACTIVE=${DATABASE}
export SPRING_DATASOURCE_URL="jdbc:postgresql://localhost:5432/dolphinscheduler"
export SPRING_DATASOURCE_USERNAME="ds_user"
export SPRING_DATASOURCE_PASSWORD="ds_password"

# JDK配置
export JAVA_HOME=/usr/lib/jvm/java-1.8.0-openjdk

# 其他配置
export REGISTRY_TYPE=${REGISTRY_TYPE:-zookeeper}
export REGISTRY_ZOOKEEPER_CONNECT_STRING=${REGISTRY_ZOOKEEPER_CONNECT_STRING:-localhost:2181}
EOF

# 初始化数据库
bash tools/bin/upgrade-schema.sh

# 配置集群（伪分布式）
cat > bin/env/install_env.sh << 'EOF'
ips="localhost"
sshPort="22"
masters="localhost"
workers="localhost:default"
alertServer="localhost"
apiServers="localhost"
EOF

# 安装并启动
bash bin/install.sh

# 访问 UI
http://localhost:12345/dolphinscheduler
# 默认用户名: admin 密码: dolphinscheduler123
```

### 5.4 任务类型

```python
# Shell 任务
#!/bin/bash
echo "Hello DolphinScheduler"
echo "Current date: $(date)"
echo "Business date: ${dt}