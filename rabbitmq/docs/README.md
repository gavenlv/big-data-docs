# RabbitMQ Kubernetes 专题

## 概述

本专题提供从基础到专家级的 RabbitMQ 在 Kubernetes 环境中的部署和管理教程，涵盖 RabbitMQ 核心概念、集群原理、Kubernetes 部署配置、存储管理、网络配置、监控和运维最佳实践。每个章节都包含详细的代码示例、原理解释和验证步骤，帮助读者深入理解 RabbitMQ 在 Kubernetes 中的运行机制。

## 目录结构

```
rabbitmq/
├── docs/                                  # 文档目录
│   ├── README.md                          # 本文件 - 文档索引
│   ├── 01-rabbitmq-fundamentals.md        # RabbitMQ基础和核心原理
│   ├── 02-rabbitmq-clustering.md          # RabbitMQ集群原理与配置
│   ├── 03-rabbitmq-kubernetes.md          # RabbitMQ Kubernetes部署配置
│   ├── 04-rabbitmq-storage.md             # 存储和持久化配置
│   ├── 05-rabbitmq-networking.md          # 网络和服务配置
│   ├── 06-rabbitmq-monitoring.md          # 监控和管理
│   └── 07-rabbitmq-operations.md          # 集群管理、维护、规划与升级
├── rabbit-k8s/                            # Kubernetes部署文件
│   ├── namespace.yaml                     # 命名空间配置
│   ├── storageclass.yaml                  # 存储类配置
│   ├── configmap.yaml                     # ConfigMap配置
│   ├── secret.yaml                        # Secret配置
│   ├── service-account.yaml               # ServiceAccount配置
│   ├── role.yaml                          # RBAC角色配置
│   ├── services.yaml                      # Service配置
│   ├── statefulset.yaml                   # StatefulSet配置
│   ├── pdb.yaml                           # Pod中断预算配置
│   ├── ingress.yaml                       # Ingress配置
│   ├── prometheus/                        # Prometheus监控配置
│   │   ├── service-monitor.yaml
│   │   └── grafana-dashboard.yaml
│   ├── scripts/                           # 辅助脚本
│   │   ├── switch-context.ps1
│   │   └── validate-local.sh
│   ├── local-validate.md                  # 本地验证指南
│   ├── debugging-guide.md                 # 调试过程文档
│   └── local-vs-gcp-deployment.md         # 本地与GCP部署差异
├── rabbitmq-docker-compose/               # Docker Compose部署文件
│   ├── docker-compose.yaml                # 单节点配置
│   ├── docker-compose-ha.yaml             # 高可用集群配置
│   ├── conf/                              # 配置文件
│   │   ├── rabbitmq.conf
│   │   ├── enabled_plugins
│   │   ├── definitions.json
│   │   └── haproxy.cfg
│   └── scripts/                           # 辅助脚本
│       ├── init.sh
│       ├── cluster-join.sh
│       └── test-cluster.sh
└── codes/                                # 代码示例目录（待填充）
    └── README.md
```

## 版本信息

- **RabbitMQ**: 4.2 (最新稳定版)
- **Erlang**: 27.x (RabbitMQ 4.2 要求)
- **Kubernetes**: 1.28+
- **Docker Compose**: 2.0+

## 章节内容

### 01. RabbitMQ基础和核心原理

**内容概览：**
- RabbitMQ架构和核心组件
- 消息队列核心概念
- Exchange和Queue原理
- 绑定和路由机制
- 虚拟主机（VHost）
- 用户和权限管理
- 插件系统

**学习目标：**
- 理解RabbitMQ的核心概念
- 掌握Exchange类型和路由规则
- 理解消息生命周期
- 学会配置虚拟主机和用户权限

### 02. RabbitMQ集群原理与配置

**内容概览：**
- 集群架构原理
- Erlang Cookie机制
- Mnesia数据库
- 节点发现和集群形成
- 镜像队列配置
- 分区处理策略
- 故障转移和恢复

**学习目标：**
- 理解RabbitMQ集群的底层原理
- 掌握Erlang Cookie的作用和重要性
- 理解Mnesia数据库在集群中的作用
- 学会配置高可用镜像队列

**代码示例：**
- 手动创建集群
- 配置镜像队列
- 设置分区策略
- 集群节点管理

### 03. RabbitMQ Kubernetes部署配置

**内容概览：**
- StatefulSet vs Deployment
- ConfigMap和Secret配置
- Service配置（Headless/LoadBalancer）
- RBAC权限配置
- Pod中断预算
- 健康检查和探针
- 资源限制配置

**学习目标：**
- 理解StatefulSet在RabbitMQ部署中的优势
- 掌握Kubernetes中RabbitMQ配置方法
- 学会配置适当的探针和资源限制
- 理解RBAC在RabbitMQ中的应用

**代码示例：**
- StatefulSet完整配置
- ConfigMap配置
- Secret管理
- 多服务配置

### 04. 存储和持久化配置

**内容概览：**
- PersistentVolumeClaim原理
- StorageClass配置
- 本地存储 vs 网络存储
- 数据持久化策略
- 存储扩容
- 备份和恢复

**学习目标：**
- 理解Kubernetes存储机制
- 掌握不同存储类型的特点
- 学会在不同环境中配置存储
- 理解数据持久化的重要性

**代码示例：**
- hostpath存储配置（本地环境）
- GCP PD存储配置（生产环境）
- 存储扩容配置
- PVC备份脚本

### 05. 网络和服务配置

**内容概览：**
- RabbitMQ端口说明
- Service类型选择
- Headless Service原理
- LoadBalancer配置
- Ingress配置
- 端口转发和调试
- 网络策略

**学习目标：**
- 理解RabbitMQ各端口的用途
- 掌握Kubernetes Service配置
- 学会在不同环境中暴露服务
- 理解网络策略的安全性

**代码示例：**
- 多端口Service配置
- Headless Service配置
- LoadBalancer配置
- 网络策略配置

### 06. 监控和管理

**内容概览：**
- Management插件配置
- Prometheus指标导出
- 日志管理
- 集群健康管理
- 用户和权限管理
- 队列监控
- 性能调优

**学习目标：**
- 学会使用Management界面
- 掌握Prometheus监控集成
- 理解RabbitMQ性能调优方法
- 学会诊断常见问题

**代码示例：**
- Management API调用
- Prometheus抓取配置
- 日志收集配置
- 性能监控查询

### 07. 集群管理、维护、规划与升级

**内容概览：**
- 集群日常管理操作（节点、用户、队列）
- 维护任务（健康检查、日志、存储）
- 故障恢复和备份策略
- 容量规划
- 滚动升级流程
- 回滚计划

**学习目标：**
- 掌握集群的日常运维操作
- 学会容量规划和性能基准测试
- 掌握滚动升级的正确流程
- 理解故障恢复和备份策略

**代码示例：**
- 节点管理命令
- 备份恢复脚本
- 性能测试命令
- 升级回滚操作

---

## 前置要求

### 知识要求
- 了解Docker基础概念
- 了解Kubernetes基础（Pod、Service、Deployment、StatefulSet）
- 了解Linux命令行基础

### 环境要求
- Docker Desktop with Kubernetes 或 Minikube（本地验证）
- kubectl命令行工具
- RabbitMQ客户端工具（可选）

### 推荐学习路径

```
1. 先学习01-rabbitmq-fundamentals
   └── 理解RabbitMQ核心概念

2. 再学习02-rabbitmq-clustering
   └── 理解RabbitMQ集群原理

3. 对照03-rabbitmq-kubernetes
   └── 理解Kubernetes部署配置

4. 结合rabbit-k8s/目录下的配置文件
   └── 实践部署配置

5. 参考04-07深入特定主题
   └── 根据需要深入学习
```

## 快速开始

### Docker Compose 单节点部署

```bash
cd rabbitmq-docker-compose
docker-compose up -d
```

访问 Management 界面: http://localhost:15672
默认用户: admin / admin123

### Docker Compose 集群部署

```bash
cd rabbitmq-docker-compose
docker-compose -f docker-compose-ha.yaml up -d
```

### Kubernetes 部署

```bash
cd rabbit-k8s
kubectl apply -f namespace.yaml
kubectl apply -f .
```

---

## 相关资源

- [RabbitMQ 官方文档](https://www.rabbitmq.com/docs)
- [RabbitMQ Kubernetes 文档](https://www.rabbitmq.com/docs/kubernetes)
- [Docker Hub RabbitMQ](https://hub.docker.com/_/rabbitmq)
