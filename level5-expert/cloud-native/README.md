# 云原生大数据 - 从零基础到专家

## 目录

- [第一章：云原生概述](#第一章云原生概述)
- [第二章：容器化基础](#第二章容器化基础)
- [第三章：Kubernetes基础](#第三章kubernetes基础)
- [第四章：Kubernetes上的大数据](#第四章kubernetes上的大数据)
- [第五章：云原生数据湖](#第五章云原生数据湖)
- [第六章：Serverless大数据](#第六章serverless大数据)
- [第七章：云原生数据平台](#第七章云原生数据平台)
- [第八章：多云与混合云](#第八章多云与混合云)
- [第九章：最佳实践](#第九章最佳实践)

---

## 第一章：云原生概述

### 1.1 什么是云原生

云原生（Cloud Native）是一种构建和运行应用程序的方法，充分利用云计算的弹性、分布式和自动化优势。云原生技术使组织能够在现代动态环境（如公有云、私有云和混合云）中构建和运行可扩展的应用。

### 1.2 云原生核心技术

```
┌─────────────────────────────────────────────────────────────┐
│                    云原生核心技术栈                          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐         │
│  │   容器化    │  │  微服务     │  │  DevOps     │         │
│  │             │  │             │  │             │         │
│  │ • Docker    │  │ • 服务拆分  │  │ • CI/CD     │         │
│  │ • 镜像标准  │  │ • API网关   │  │ • GitOps    │         │
│  │ • 容器运行时│  │ • 服务网格  │  │ • 自动化    │         │
│  └─────────────┘  └─────────────┘  └─────────────┘         │
│                                                             │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐         │
│  │  容器编排   │  │  可观测性   │  │  声明式API  │         │
│  │             │  │             │  │             │         │
│  │ • Kubernetes│  │ • 日志      │  │ • YAML配置  │         │
│  │ • 自动扩缩容│  │ • 监控      │  │ • 基础设施  │
│  │ • 服务发现  │  │ • 链路追踪  │  │   即代码    │         │
│  └─────────────┘  └─────────────┘  └─────────────┘         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.3 云原生大数据的优势

1. **弹性伸缩**：根据负载自动扩缩容
2. **资源隔离**：容器提供良好的资源隔离
3. **快速部署**：镜像化部署，分钟级启动
4. **成本优化**：按需使用，避免资源浪费
5. **高可用性**：自动故障恢复和迁移

---

## 第二章：容器化基础

### 2.1 Docker基础

```dockerfile
# 大数据基础镜像示例
FROM openjdk:8-jdk-slim

# 安装基础工具
RUN apt-get update && apt-get install -y \
    wget \
    curl \
    net-tools \
    procps \
    && rm -rf /var/lib/apt/lists/*

# 设置环境变量
ENV HADOOP_VERSION=3.3.4
ENV HADOOP_HOME=/opt/hadoop
ENV PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin

# 下载并安装Hadoop
RUN wget https://dlcdn.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz \
    && tar -xzf hadoop-${HADOOP_VERSION}.tar.gz -C /opt \
    && mv /opt/hadoop-${HADOOP_VERSION} $HADOOP_HOME \
    && rm hadoop-${HADOOP_VERSION}.tar.gz

# 配置Hadoop
COPY conf/core-site.xml $HADOOP_HOME/etc/hadoop/
COPY conf/hdfs-site.xml $HADOOP_HOME/etc/hadoop/
COPY conf/yarn-site.xml $HADOOP_HOME/etc/hadoop/

# 创建数据目录
RUN mkdir -p /data/hdfs/namenode /data/hdfs/datanode

# 暴露端口
EXPOSE 8020 8088 9870 9864 19888

# 启动脚本
COPY scripts/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]
```

### 2.2 多阶段构建

```dockerfile
# Spark应用多阶段构建
# 阶段1：构建
FROM maven:3.8-openjdk-8 AS builder

WORKDIR /app
COPY pom.xml .
COPY src ./src

RUN mvn clean package -DskipTests

# 阶段2：运行
FROM bitnami/spark:3.3.0

# 复制构建产物
COPY --from=builder /app/target/my-spark-app-1.0.jar /opt/spark/jars/

# 复制依赖
COPY --from=builder /app/target/lib /opt/spark/lib/

# 入口点
ENTRYPOINT ["/opt/spark/bin/spark-submit"]
CMD ["--class", "com.example.Main", "/opt/spark/jars/my-spark-app-1.0.jar"]
```

### 2.3 镜像优化

```dockerfile
# 优化的大数据镜像
FROM openjdk:8-jdk-alpine AS base

# 使用alpine减小体积
RUN apk add --no-cache bash curl

# 分层构建，缓存依赖层
FROM base AS dependencies

ENV SPARK_VERSION=3.3.0
ENV HADOOP_VERSION=3.3.4

# 下载并解压（这一层会被缓存）
RUN wget -qO- https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz | tar xz -C /opt \
    && ln -s /opt/spark-${SPARK_VERSION}-bin-hadoop3 /opt/spark

# 最终镜像
FROM base

# 从依赖层复制
COPY --from=dependencies /opt/spark /opt/spark

ENV SPARK_HOME=/opt/spark
ENV PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin

# 清理不必要的文件减少镜像大小
RUN rm -rf $SPARK_HOME/examples \
    && rm -rf $SPARK_HOME/data/mllib \
    && rm -rf $SPARK_HOME/python/test

WORKDIR /opt/spark
```

---

## 第三章：Kubernetes基础

### 3.1 Kubernetes核心概念

```
┌─────────────────────────────────────────────────────────────┐
│                    Kubernetes架构                            │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   Master Node                        │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│  │  │ API Server  │  │   etcd      │  │  Scheduler  │ │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘ │   │
│  │  ┌─────────────┐                                    │   │
│  │  │ Controller  │                                    │   │
│  │  │ Manager     │                                    │   │
│  │  └─────────────┘                                    │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│                           ▼                                 │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   Worker Node                        │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│  │  │   kubelet   │  │  kube-proxy │  │  Container  │ │   │
│  │  │             │  │             │  │  Runtime    │ │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘ │   │
│  │  ┌─────────────────────────────────────────────┐   │   │
│  │  │              Pods                            │   │   │
│  │  │  ┌───────┐ ┌───────┐ ┌───────┐             │   │   │
│  │  │  │Container│ │Container│ │Container│             │   │   │
│  │  │  └───────┘ └───────┘ └───────┘             │   │   │
│  │  └─────────────────────────────────────────────┘   │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 3.2 基本资源对象

```yaml
# Pod示例 - Spark Driver
apiVersion: v1
kind: Pod
metadata:
  name: spark-driver
  namespace: bigdata
  labels:
    app: spark
    component: driver
spec:
  containers:
  - name: spark-driver
    image: bitnami/spark:3.3.0
    command: ["/opt/spark/bin/spark-submit"]
    args:
      - "--master"
      - "k8s://https://kubernetes.default.svc"
      - "--deploy-mode"
      - "client"
      - "--name"
      - "spark-job"
      - "--class"
      - "com.example.Main"
      - "local:///opt/spark/jars/app.jar"
    resources:
      requests:
        memory: "4Gi"
        cpu: "2"
      limits:
        memory: "8Gi"
        cpu: "4"
    env:
    - name: SPARK_USER
      value: "spark"
    volumeMounts:
    - name: spark-jars
      mountPath: /opt/spark/jars
  volumes:
  - name: spark-jars
    persistentVolumeClaim:
      claimName: spark-pvc
---
# Deployment示例 - Hive Metastore
apiVersion: apps/v1
kind: Deployment
metadata:
  name: hive-metastore
  namespace: bigdata
spec:
  replicas: 2
  selector:
    matchLabels:
      app: hive-metastore
  template:
    metadata:
      labels:
        app: hive-metastore
    spec:
      containers:
      - name: metastore
        image: apache/hive:3.1.3
        command: ["/bin/bash"]
        args: ["-c", "/opt/hive/bin/hive --service metastore"]
        ports:
        - containerPort: 9083
        env:
        - name: DB_HOST
          valueFrom:
            secretKeyRef:
              name: hive-secrets
              key: db-host
        resources:
          requests:
            memory: "2Gi"
            cpu: "1"
          limits:
            memory: "4Gi"
            cpu: "2"
---
# Service示例
apiVersion: v1
kind: Service
metadata:
  name: hive-metastore
  namespace: bigdata
spec:
  selector:
    app: hive-metastore
  ports:
  - port: 9083
    targetPort: 9083
  type: ClusterIP
---
# ConfigMap示例
apiVersion: v1
kind: ConfigMap
metadata:
  name: spark-config
  namespace: bigdata
data:
  spark-defaults.conf: |
    spark.kubernetes.container.image=bitnami/spark:3.3.0
    spark.kubernetes.authenticate.driver.serviceAccountName=spark
    spark.executor.instances=3
    spark.executor.memory=4g
    spark.executor.cores=2
---
# Secret示例
apiVersion: v1
kind: Secret
metadata:
  name: db-credentials
  namespace: bigdata
type: Opaque
stringData:
  username: admin
  password: secret123
```

### 3.3 存储与网络

```yaml
# StorageClass - 动态存储
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: fast-ssd
provisioner: kubernetes.io/gce-pd
parameters:
  type: pd-ssd
  replication-type: regional
reclaimPolicy: Retain
allowVolumeExpansion: true
mountOptions:
  - debug
volumeBindingMode: Immediate
---
# PersistentVolumeClaim
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: hdfs-namenode-pvc
  namespace: bigdata
spec:
  accessModes:
    - ReadWriteOnce
  storageClassName: fast-ssd
  resources:
    requests:
      storage: 100Gi
---
# NetworkPolicy
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: bigdata-network-policy
  namespace: bigdata
spec:
  podSelector:
    matchLabels:
      app: spark
  policyTypes:
  - Ingress
  - Egress
  ingress:
  - from:
    - namespaceSelector:
        matchLabels:
          name: bigdata
    ports:
    - protocol: TCP
      port: 4040
    - protocol: TCP
      port: 8080
  egress:
  - to:
    - namespaceSelector:
        matchLabels:
          name: bigdata
```

---

## 第四章：Kubernetes上的大数据

### 4.1 Spark on Kubernetes

```yaml
# Spark Application CRD
apiVersion: sparkoperator.k8s.io/v1beta2
kind: SparkApplication
metadata:
  name: spark-pi
  namespace: bigdata
spec:
  type: Scala
  mode: cluster
  image: bitnami/spark:3.3.0
  imagePullPolicy: Always
  mainClass: org.apache.spark.examples.SparkPi
  mainApplicationFile: local:///opt/spark/examples/jars/spark-examples_2.12-3.3.0.jar
  sparkVersion: 3.3.0
  restartPolicy:
    type: OnFailure
    onFailureRetries: 3
    onFailureRetryInterval: 10
    onSubmissionFailureRetries: 5
    onSubmissionFailureRetryInterval: 20
  driver:
    cores: 1
    coreLimit: 1200m
    memory: 512m
    labels:
      version: 3.3.0
    serviceAccount: spark
  executor:
    cores: 1
    instances: 2
    memory: 512m
    labels:
      version: 3.3.0
  monitoring:
    exposeDriverMetrics: true
    exposeExecutorMetrics: true
    prometheus:
      jmxExporterJar: "/prometheus/jmx_prometheus_javaagent-0.11.0.jar"
      port: 8090
```

```bash
# 使用spark-submit直接提交到K8s
spark-submit \
  --master k8s://https://<k8s-api-server>:443 \
  --deploy-mode cluster \
  --name spark-pi \
  --class org.apache.spark.examples.SparkPi \
  --conf spark.executor.instances=3 \
  --conf spark.kubernetes.container.image=bitnami/spark:3.3.0 \
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark \
  --conf spark.kubernetes.driver.pod.name=spark-pi-driver \
  local:///opt/spark/examples/jars/spark-examples_2.12-3.3.0.jar
```

### 4.2 Flink on Kubernetes

```yaml
# Flink Deployment
apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: basic-flink-deployment
  namespace: bigdata
spec:
  image: flink:1.16
  flinkVersion: v1.16
  jobManager:
    resource:
      memory: "2048m"
      cpu: 1
  taskManager:
    resource:
      memory: "2048m"
      cpu: 1
  serviceAccount: flink
  job:
    jarURI: local:///opt/flink/examples/streaming/StateMachineExample.jar
    parallelism: 2
    upgradeMode: stateful
    state: running
---
# Flink Session Cluster
apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: session-cluster
  namespace: bigdata
spec:
  image: flink:1.16
  flinkVersion: v1.16
  mode: native
  ingress:
    template: "{{name}}.{{namespace}}.flink.example.com"
    className: nginx
  podTemplate:
    spec:
      containers:
        - name: flink-main-container
          env:
          - name: ENABLE_BUILT_IN_PLUGINS
            value: flink-metrics-prometheus-1.16.0.jar
  jobManager:
    resource:
      memory: "4096m"
      cpu: 2
  taskManager:
    resource:
      memory: "8192m"
      cpu: 4
```

### 4.3 Kafka on Kubernetes

```yaml
# Kafka CRD (Strimzi Operator)
apiVersion: kafka.strimzi.io/v1beta2
kind: Kafka
metadata:
  name: my-cluster
  namespace: bigdata
spec:
  kafka:
    version: 3.4.0
    replicas: 3
    listeners:
      - name: plain
        port: 9092
        type: internal
        tls: false
      - name: tls
        port: 9093
        type: internal
        tls: true
      - name: external
        port: 9094
        type: loadbalancer
        tls: false
    config:
      offsets.topic.replication.factor: 3
      transaction.state.log.replication.factor: 3
      transaction.state.log.min.isr: 2
      default.replication.factor: 3
      min.insync.replicas: 2
      inter.broker.protocol.version: "3.4"
    storage:
      type: persistent-claim
      size: 100Gi
      class: fast-ssd
    metricsConfig:
      type: jmxPrometheusExporter
      valueFrom:
        configMapKeyRef:
          name: kafka-metrics
          key: kafka-metrics-config.yml
    resources:
      requests:
        memory: 4Gi
        cpu: "2"
      limits:
        memory: 8Gi
        cpu: "4"
  zookeeper:
    replicas: 3
    storage:
      type: persistent-claim
      size: 10Gi
      class: fast-ssd
  entityOperator:
    topicOperator: {}
    userOperator: {}
---
# Kafka Topic
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaTopic
metadata:
  name: my-topic
  namespace: bigdata
  labels:
    strimzi.io/cluster: my-cluster
spec:
  partitions: 12
  replicas: 3
  config:
    retention.ms: 604800000
    segment.bytes: 1073741824
```

---

## 第五章：云原生数据湖

### 5.1 云原生数据湖架构

```
┌─────────────────────────────────────────────────────────────┐
│                   云原生数据湖架构                           │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   数据消费层                         │   │
│  │  (BI工具 / ML平台 / 数据应用)                        │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│  ┌────────────────────────┼─────────────────────────────┐   │
│  │                        ▼                             │   │
│  │  ┌─────────────────────────────────────────────────┐ │   │
│  │  │              查询引擎层                          │ │   │
│  │  │  (Trino / Spark SQL / Dremio / StarRocks)       │ │   │
│  │  └─────────────────────────────────────────────────┘ │   │
│  │                        │                             │   │
│  │                        ▼                             │   │
│  │  ┌─────────────────────────────────────────────────┐ │   │
│  │  │              数据湖格式层                        │ │   │
│  │  │  (Delta Lake / Apache Hudi / Apache Iceberg)    │ │   │
│  │  └─────────────────────────────────────────────────┘ │   │
│  │                        │                             │   │
│  │                        ▼                             │   │
│  │  ┌─────────────────────────────────────────────────┐ │   │
│  │  │              对象存储层                          │ │   │
│  │  │  (S3 / GCS / Azure Blob / MinIO / Ceph)         │ │   │
│  │  └─────────────────────────────────────────────────┘ │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              元数据层 (Hive Metastore / Glue /      │   │
│  │              Unity Catalog / Apache Polaris)         │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 5.2 Delta Lake on Kubernetes

```yaml
# Delta Lake Spark Job
apiVersion: sparkoperator.k8s.io/v1beta2
kind: SparkApplication
metadata:
  name: delta-lake-job
  namespace: bigdata
spec:
  type: Scala
  mode: cluster
  image: deltaio/delta-docker:latest
  mainClass: com.example.DeltaLakeJob
  mainApplicationFile: s3a://bucket/jobs/delta-job.jar
  sparkVersion: 3.3.0
  deps:
    jars:
      - https://repo1.maven.org/maven2/io/delta/delta-core_2.12/2.2.0/delta-core_2.12-2.2.0.jar
  driver:
    cores: 1
    memory: 2g
    serviceAccount: spark
  executor:
    cores: 2
    instances: 3
    memory: 4g
  sparkConf:
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension"
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    "spark.delta.logRetentionDuration": "interval 30 days"
    "spark.delta.deletedFileRetentionDuration": "interval 7 days"
```

```python
# Delta Lake 云原生操作
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = SparkSession.builder \
    .appName("DeltaLakeOnK8s") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio-service:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# 写入Delta表
df.write \
    .format("delta") \
    .mode("overwrite") \
    .save("s3a://datalake/bronze/events")

# 读取Delta表
delta_df = spark.read.format("delta").load("s3a://datalake/bronze/events")

# 时间旅行
delta_df = spark.read \
    .format("delta") \
    .option("versionAsOf", 0) \
    .load("s3a://datalake/bronze/events")

# 自动优化
spark.sql("""
    ALTER TABLE delta.`s3a://datalake/bronze/events` 
    SET TBLPROPERTIES ('delta.autoOptimize.optimizeWrite' = true)
""")
```

### 5.3 数据湖表格式对比

| 特性 | Delta Lake | Apache Hudi | Apache Iceberg |
|------|------------|-------------|----------------|
| **ACID事务** | ✅ | ✅ | ✅ |
**Time Travel** | ✅ | ✅ | ✅ |
| **Schema演进** | ✅ | ✅ | ✅ |
| **隐藏分区** | ✅ | ✅ | ✅ |
| **增量处理** | ✅ | ✅ | ✅ |
| **并发控制** | 乐观锁 | 乐观锁/MVCC | 乐观锁 |
| **流式读取** | ✅ | ✅ 优秀 | ✅ |
| **云原生** | ✅ | ✅ | ✅ 优秀 |
| **引擎支持** | Spark为主 | Spark/Flink | Spark/Flink/Trino |

---

## 第六章：Serverless大数据

### 6.1 Serverless架构

```
┌─────────────────────────────────────────────────────────────┐
│                   Serverless大数据架构                       │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  事件源                                                      │
│  ├── S3 / GCS / Blob Storage (文件上传)                     │
│  ├── Kafka / Kinesis (流数据)                               │
│  ├── CloudWatch / EventBridge (定时/告警)                   │
│  └── API Gateway (HTTP请求)                                 │
│                            │                                │
│                            ▼                                │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              Serverless计算层                        │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│  │  │ AWS Lambda  │  │Google Cloud│  │Azure        │ │   │
│  │  │             │  │ Functions  │  │ Functions   │ │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘ │   │
│  │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │   │
│  │  │ AWS EMR     │  │Google       │  │Azure        │ │   │
│  │  │ Serverless  │  │ Dataproc   │  │ HDInsight   │ │   │
│  │  └─────────────┘  └─────────────┘  └─────────────┘ │   │
│  └─────────────────────────────────────────────────────┘   │
│                            │                                │
│                            ▼                                │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              数据存储层                              │   │
│  │  (S3 / GCS / Azure Blob / DynamoDB / BigQuery)       │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 6.2 AWS EMR Serverless

```python
# Boto3 EMR Serverless 示例
import boto3

client = boto3.client('emr-serverless')

# 创建应用
response = client.create_application(
    name='spark-etl-app',
    type='SPARK',
    releaseLabel='emr-6.9.0',
    initialCapacity={
        'DRIVER': {
            'workerCount': 1,
            'workerConfiguration': {
                'cpu': '2 vCPU',
                'memory': '4 GB'
            }
        },
        'EXECUTOR': {
            'workerCount': 10,
            'workerConfiguration': {
                'cpu': '4 vCPU',
                'memory': '16 GB',
                'disk': '200 GB'
            }
        }
    },
    maximumCapacity={
        'cpu': '400 vCPU',
        'memory': '1024 GB',
        'disk': '10000 GB'
    }
)

application_id = response['applicationId']

# 提交作业
job_response = client.start_job_run(
    applicationId=application_id,
    executionRoleArn='arn:aws:iam::123456789:role/EMRServerlessRole',
    jobDriver={
        'sparkSubmit': {
            'entryPoint': 's3://bucket/scripts/etl.py',
            'entryPointArguments': ['--date', '2024-01-01'],
            'sparkSubmitParameters': '--conf spark.executor.cores=4 --conf spark.executor.memory=16g'
        }
    },
    configurationOverrides={
        'monitoringConfiguration': {
            's3MonitoringConfiguration': {
                'logUri': 's3://bucket/logs/'
            }
        }
    }
)

print(f"Job started: {job_response['jobRunId']}")
```

### 6.3 Google BigQuery

```python
# BigQuery Serverless查询
from google.cloud import bigquery

client = bigquery.Client()

# 执行查询
query = """
    SELECT 
        user_id,
        COUNT(*) as event_count,
        SUM(amount) as total_amount
    FROM `project.dataset.events`
    WHERE DATE(event_time) = @event_date
    GROUP BY user_id
    ORDER BY total_amount DESC
    LIMIT 100
"""

job_config = bigquery.QueryJobConfig(
    query_parameters=[
        bigquery.ScalarQueryParameter("event_date", "DATE", "2024-01-01")
    ],
    priority=bigquery.QueryPriority.INTERACTIVE,
    use_query_cache=True
)

query_job = client.query(query, job_config=job_config)
results = query_job.result()

for row in results:
    print(f"{row.user_id}: {row.event_count} events, ${row.total_amount}")

# 批量加载数据
job_config = bigquery.LoadJobConfig(
    source_format=bigquery.SourceFormat.PARQUET,
    write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
    time_partitioning=bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY,
        field="event_time"
    )
)

load_job = client.load_table_from_uri(
    "gs://bucket/data/*.parquet",
    "project.dataset.events",
    job_config=job_config
)
load_job.result()
```

---

## 第七章：云原生数据平台

### 7.1 开源数据平台

```yaml
# Apache Airflow on Kubernetes
apiVersion: airflow.apache.org/v1alpha1
kind: AirflowCluster
metadata:
  name: airflow-cluster
  namespace: bigdata
spec:
  executor: Kubernetes
  version: "2.6.0"
  redis:
    name: airflow-redis
  scheduler:
    version: "2.6.0"
    replicas: 2
  ui:
    version: "2.6.0"
    replicas: 2
  worker:
    version: "2.6.0"
    replicas: 3
    resources:
      requests:
        cpu: "2"
        memory: 4Gi
      limits:
        cpu: "4"
        memory: 8Gi
  dags:
    subdir: "dags/"
    git:
      repo: "https://github.com/org/airflow-dags.git"
      branch: "main"
      wait: 60
  airflowbase:
    name: airflow-base
  config:
    airflow:
      AIRFLOW__KUBERNETES__WORKER_CONTAINER_REPOSITORY: "apache/airflow"
      AIRFLOW__KUBERNETES__WORKER_CONTAINER_TAG: "2.6.0"
      AIRFLOW__KUBERNETES__NAMESPACE: "bigdata"
      AIRFLOW__KUBERNETES__WORKER_SERVICE_ACCOUNT_NAME: "airflow-worker"
---
# Kubeflow Pipeline
apiVersion: pipelines.kubeflow.org/v1alpha1
kind: Pipeline
metadata:
  name: data-processing-pipeline
  namespace: kubeflow
spec:
  templates:
  - name: data-extraction
    container:
      image: gcr.io/project/data-extractor:latest
      command: [python, extract.py]
      args: [--date, "{{inputs.parameters.date}}"]
    inputs:
      parameters:
      - name: date
  - name: data-transformation
    container:
      image: gcr.io/project/spark-job:latest
      command: [spark-submit]
      args: [--class, Transform, /app/transform.jar]
    inputs:
      parameters:
      - name: input_path
  - name: data-loading
    container:
      image: gcr.io/project/data-loader:latest
      command: [python, load.py]
  dag:
    tasks:
    - name: extract
      template: data-extraction
    - name: transform
      template: data-transformation
      dependencies: [extract]
    - name: load
      template: data-loading
      dependencies: [transform]
```

### 7.2 商业数据平台

| 平台 | 厂商 | 特点 | 适用场景 |
|------|------|------|----------|
| **Databricks** | Databricks | 统一的Lakehouse平台 | 企业级数据湖 |
| **Snowflake** | Snowflake | 云原生数据仓库 | 数据仓库现代化 |
| **BigQuery** | Google | 全托管Serverless | GCP生态 |
| **Redshift** | AWS | 云数据仓库 | AWS生态 |
| **Synapse** | Azure | 统一分析平台 | Azure生态 |
| **Palantir** | Palantir | 数据集成与AI | 政府/金融 |

---

## 第八章：多云与混合云

### 8.1 多云架构

```
┌─────────────────────────────────────────────────────────────┐
│                    多云大数据架构                            │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │                   统一管理层                         │   │
│  │  (Terraform / Crossplane / Anthos / Azure Arc)      │   │
│  └─────────────────────────────────────────────────────┘   │
│                           │                                 │
│        ┌──────────────────┼──────────────────┐             │
│        │                  │                  │             │
│        ▼                  ▼                  ▼             │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐      │
│  │   AWS       │   │   GCP       │   │   Azure     │      │
│  │             │   │             │   │             │      │
│  │ • S3        │   │ • GCS       │   │ • Blob      │      │
│  │ • EMR       │   │ • Dataproc  │   │ • HDInsight │      │
│  │ • Redshift  │   │ • BigQuery  │   │ • Synapse   │      │
│  │ • Kinesis   │   │ • Pub/Sub   │   │ • EventHubs │      │
│  └─────────────┘   └─────────────┘   └─────────────┘      │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              数据同步层 (Airbyte / Fivetran /        │   │
│  │              Kafka MirrorMaker / Cloud Pub/Sub)      │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 8.2 混合云架构

```yaml
# 混合云数据同步 - Kafka MirrorMaker
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaMirrorMaker2
metadata:
  name: hybrid-cloud-mirror
  namespace: bigdata
spec:
  version: 3.4.0
  replicas: 2
  connectCluster: "target"
  clusters:
  - alias: "source"
    bootstrapServers: kafka-source.on-premise.local:9092
    config:
      config.storage.replication.factor: -1
      offset.storage.replication.factor: -1
      status.storage.replication.factor: -1
  - alias: "target"
    bootstrapServers: kafka-target.cloud-provider.com:9092
    authentication:
      type: tls
    tls:
      trustedCertificates: []
  mirrors:
  - sourceCluster: "source"
    targetCluster: "target"
    sourceConnector:
      config:
        replication.factor: 3
        offset-syncs.topic.replication.factor: 3
        sync.topic.acls.enabled: "false"
    heartbeatConnector:
      config:
        heartbeats.topic.replication.factor: 3
    checkpointConnector:
      config:
        checkpoints.topic.replication.factor: 3
    topicsPattern: "replicated-.*"
    groupsPattern: "replicated-.*"
```

---

## 第九章：最佳实践

### 9.1 云原生设计原则

```
┌─────────────────────────────────────────────────────────────┐
│                   云原生设计原则                             │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  1. 容器化设计                                              │
│     • 应用无状态化                                          │
│     • 配置外部化（ConfigMap/Secret）                        │
│     • 健康检查和优雅关闭                                    │
│                                                             │
│  2. 可观测性                                                │
│     • 结构化日志                                            │
│     • 指标采集（Prometheus）                                │
│     • 分布式追踪（Jaeger/Zipkin）                           │
│                                                             │
│  3. 弹性设计                                                │
│     • 自动扩缩容（HPA/VPA）                                 │
│     • 健康检查和自愈                                        │
│     • 熔断和限流                                            │
│                                                             │
│  4. 安全设计                                                │
│     • 最小权限原则                                          │
│     • 网络隔离（NetworkPolicy）                             │
│     • 密钥管理                                              │
│                                                             │
│  5. 成本优化                                                │
│     • 资源请求和限制                                        │
│     • Spot/Preemptible实例                                  │
│     • 自动休眠和唤醒                                        │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 9.2 CI/CD流水线

```yaml
# .github/workflows/data-pipeline.yaml
name: Data Pipeline CI/CD

on:
  push:
    branches: [ main ]
  pull_request:
    branches: [ main ]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
    - uses: actions/checkout@v3
    
    - name: Set up Python
      uses: actions/setup-python@v4
      with:
        python-version: '3.9'
    
    - name: Install dependencies
      run: |
        pip install -r requirements.txt
        pip install pytest pyspark
    
    - name: Run unit tests
      run: pytest tests/
    
    - name: Run data quality checks
      run: |
        great_expectations checkpoint run staging

  build:
    needs: test
    runs-on: ubuntu-latest
    steps:
    - uses: actions/checkout@v3
    
    - name: Build Spark image
      run: |
        docker build -t myregistry/spark-job:${{ github.sha }} .
    
    - name: Push to registry
      run: |
        docker push myregistry/spark-job:${{ github.sha }}

  deploy:
    needs: build
    runs-on: ubuntu-latest
    steps:
    - uses: actions/checkout@v3
    
    - name: Configure kubectl
      uses: azure/setup-kubectl@v3
    
    - name: Deploy to Kubernetes
      run: |
        kubectl set image deployment/spark-job \
          spark-job=myregistry/spark-job:${{ github.sha }} \
          -n bigdata
        kubectl rollout status deployment/spark-job -n bigdata
```

### 9.3 学习路径

```
┌─────────────────────────────────────────────────────────────┐
│                   云原生大数据学习路径                        │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  初级                                                        │
│  ├── Docker基础和容器化概念                                 │
│  ├── Kubernetes核心概念和操作                               │
│  ├── Helm包管理器使用                                       │
│  └── 基础的大数据组件部署                                   │
│                                                             │
│  中级                                                        │
│  ├── 大数据组件的K8s化部署                                  │
│  ├── 存储和网络配置                                         │
│  ├── 监控和日志收集                                         │
│  ├── CI/CD流水线建设                                        │
│  └── 云原生数据湖搭建                                       │
│                                                             │
│  高级                                                        │
│  ├── 多租户和资源隔离                                       │
│  ├── 自动扩缩容策略                                         │
│  ├── 多云和混合云架构                                       │
│  ├── Serverless大数据应用                                   │
│  └── 成本优化和FinOps                                       │
│                                                             │
│  专家                                                        │
│  ├── 云原生数据平台架构设计                                 │
│  ├── 大规模集群运维                                         │
│  ├── 云原生大数据安全                                       │
│  ├── 自定义Operator开发                                     │
│  └── 云原生大数据治理                                       │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
