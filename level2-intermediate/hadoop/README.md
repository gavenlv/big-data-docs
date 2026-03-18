# Hadoop 生态 - 从零基础到专家

## 目录

- [第一章：Hadoop 概述](#第一章hadoop-概述)
- [第二章：HDFS 分布式文件系统](#第二章hdfs-分布式文件系统)
- [第三章：MapReduce 分布式计算框架](#第三章mapreduce-分布式计算框架)
- [第四章：YARN 资源调度器](#第四章yarn-资源调度器)
- [第五章：Hadoop 集群搭建](#第五章hadoop-集群搭建)
- [第六章：Hadoop 生态组件](#第六章hadoop-生态组件)
- [第七章：Hadoop 性能调优](#第七章hadoop-性能调优)
- [第八章：Hadoop 安全与权限](#第八章hadoop-安全与权限)
- [第九章：Hadoop 运维与监控](#第九章hadoop-运维与监控)
- [第十章：Hadoop 最佳实践](#第十章hadoop-最佳实践)

---

## 第一章：Hadoop 概述

### 1.1 什么是 Hadoop？

Hadoop 是一个由 Apache基金会开发的分布式系统基础架构，主要用于分布式存储（HDFS）和分布式计算（MapReduce）。

```
Hadoop 核心组件
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                    Hadoop 生态系统                    │    │
│  ├─────────────────────────────────────────────────────┤    │
│  │                                                     │    │
│  │   ┌─────────────┐  ┌─────────────┐  ┌────────────┐ │    │
│  │   │    HDFS     │  │   MapReduce │  │    YARN   │ │    │
│  │   │  分布式存储  │  │  分布式计算  │  │ 资源调度  │ │    │
│  │   └─────────────┘  └─────────────┘  └────────────┘ │    │
│  │                                                     │    │
│  │   ┌─────────────────────────────────────────────┐  │    │
│  │   │              其他生态组件                    │  │    │
│  │   │  Hive | HBase | Spark | Flink | Sqoop ...  │  │    │
│  │   └─────────────────────────────────────────────┘  │    │
│  │                                                     │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.2 Hadoop 发展历史

```
Hadoop 发展历程
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  2003      Google 发布 GFS 论文                             │
│  2004      Google 发布 MapReduce 论文                       │
│  2006      Hadoop 诞生（Nutch 子项目）                      │
│  2008      Hadoop 成为 Apache 顶级项目                      │
│  2011      Hadoop 1.0 发布                                 │
│  2012      Hadoop 2.0 发布（引入 YARN）                    │
│  2017      Hadoop 3.0 发布（多NameNode支持）              │
│  至今      Hadoop 3.x 持续演进                             │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.3 Hadoop 核心特性

```markdown
Hadoop 特性
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 高可靠性                                                │
│     - 数据多副本存储                                        │
│     - 自动故障转移                                          │
│     - 数据自动恢复                                          │
│                                                             │
│  2. 高扩展性                                                │
│     - 横向扩展存储和计算能力                                │
│     - 支持数千节点集群                                      │
│     - 动态添加/移除节点                                     │
│                                                             │
│  3. 高效性                                                  │
│     - 数据本地化处理                                        │
│     - 并行计算                                              │
│     - 动态负载均衡                                          │
│                                                             │
│  4. 容错性                                                  │
│     - 数据冗余存储                                          │
│     - 任务失败自动重试                                      │
│     - 推测执行优化                                          │
│                                                             │
│  5. 成本效益                                                │
│     - 运行在普通硬件上                                      │
│     - 开源免费                                              │
│     - 支持存储大量数据                                      │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.4 Hadoop 版本选择

| 版本 | 特性 | 适用场景 |
|------|------|----------|
| Hadoop 2.x | 稳定版本，YARN 支持 | 生产环境主流选择 |
| Hadoop 3.x | 多NameNode、容器支持 | 新项目，考虑新特性 |
| CDH/CDP | Cloudera 发行版 | 企业级支持需求 |
| HDP | Hortonworks 发行版 | 已逐步迁移至 CDP |

---

## 第二章：HDFS 分布式文件系统

### 2.1 HDFS 架构

```
HDFS 架构图
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│                    NameNode (主节点)                        │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 元数据管理                                        │    │
│  │  • 文件系统命名空间                                  │    │
│  │  • Block 映射信息                                    │    │
│  │  • 处理客户端读写请求                                │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                    │
│                         │                                    │
│    ┌───────────────────┼───────────────────┐               │
│    │                   │                   │               │
│    ▼                   ▼                   ▼               │
│ ┌────────┐        ┌────────┐         ┌────────┐          │
│ │DataNode│        │DataNode│         │DataNode│          │
│ │ 块存储 │        │ 块存储 │         │ 块存储 │          │
│ └────────┤        └────────┤         └────────┤          │
│          │               │                │               │
│    Block │          Block │           Block │              │
│    副本1 │          副本2  │           副本3  │              │
│                                                             │
│  SecondaryNameNode (辅助节点)                              │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • EditLog 合并                                     │    │
│  │  • FsImage 备份                                     │    │
│  │  • 减轻 NameNode 负担                               │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.2 HDFS 基本概念

```markdown
核心概念
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  Block（数据块）                                            │
│  - 默认大小：128MB（Hadoop 3.x）                            │
│  - 最小化寻址开销                                            │
│  - 支持流式数据访问                                          │
│                                                             │
│  NameNode（元数据节点）                                      │
│  - 管理文件系统的命名空间                                    │
│  - 存储元数据（FsImage + EditLog）                          │
│  - 记录 Block 到 DataNode 的映射                           │
│                                                             │
│  DataNode（数据节点）                                       │
│  - 存储实际数据                                              │
│  - 执行数据读写操作                                          │
│  - 定期向 NameNode 发送心跳                                  │
│                                                             │
│  SecondaryNameNode（辅助节点）                             │
│  - 定期合并 EditLog 和 FsImage                              │
│  - 不是 NameNode 的热备份                                   │
│                                                             │
│  Rack（机架）                                               │
│  - 同一机架内数据传输快                                      │
│  - 副本优先存放在不同机架                                    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.3 HDFS 命令行操作

```bash
# 基本文件操作
hdfs dfs -ls /                         # 列出文件
hdfs dfs -ls -R /                      # 递归列出
hdfs dfs -mkdir /user/test             # 创建目录
hdfs dfs -rm /user/test/file.txt      # 删除文件
hdfs dfs -rm -r /user/test            # 删除目录

# 文件上传下载
hdfs dfs -put local.txt /user/hdfs/   # 上传文件
hdfs dfs -get /user/hdfs/remote.txt   # 下载文件
hdfs dfs -copyFromLocal local.txt /   # 本地复制到HDFS
hdfs dfs -copyToLocal /hdfs.txt ./    # HDFS复制到本地

# 文件查看
hdfs dfs -cat /user/test/data.txt     # 查看文件内容
hdfs dfs -head /user/test/data.txt    # 查看文件头
hdfs dfs -tail /user/test/data.txt    # 查看文件尾
hdfs dfs -text /user/test/data.txt    # 查看文本文件

# 文件权限管理
hdfs dfs -chmod 755 /user/test        # 修改权限
hdfs dfs -chown user:group /user/test  # 修改所有者和组
hdfs dfs -chgrp group /user/test       # 修改组

# 文件复制移动
hdfs dfs -cp /source /dest            # 复制
hdfs dfs -mv /source /dest            # 移动/重命名

# 文件信息
hdfs dfs -du /user/test                # 查看目录大小
hdfs dfs -df /                         # 查看磁盘空间
hdfs dfs -count /user/test             # 统计文件和目录数

# 文件合并下载
hdfs dfs -getmerge /user/test ./merged.txt

# 创建空文件
hdfs dfs -touchz /user/test/empty.txt

# 权限检查（不实际操作）
hdfs dfs -test -e /user/test && echo "存在"
```

### 2.4 Java API 操作 HDFS

```java
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IOUtils;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;

public class HdfsClient {
    private FileSystem fs;
    
    public HdfsClient() throws IOException {
        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", "hdfs://namenode:9000");
        this.fs = FileSystem.get(conf);
    }
    
    public void uploadLocalFileToHdfs(String localPath, String hdfsPath) 
            throws IOException {
        Path src = new Path(localPath);
        Path dst = new Path(hdfsPath);
        fs.copyFromLocalFile(src, dst);
        System.out.println("上传成功: " + hdfsPath);
    }
    
    public void downloadFileFromHdfs(String hdfsPath, String localPath) 
            throws IOException {
        Path src = new Path(hdfsPath);
        Path dst = new Path(localPath);
        fs.copyToLocalFile(src, dst);
        System.out.println("下载成功: " + localPath);
    }
    
    public void mkdir(String path) throws IOException {
        Path dir = new Path(path);
        if (!fs.exists(dir)) {
            fs.mkdirs(dir);
            System.out.println("目录创建成功: " + path);
        }
    }
    
    public boolean delete(String path, boolean recursive) throws IOException {
        Path target = new Path(path);
        return fs.delete(target, recursive);
    }
    
    public void readFile(String hdfsPath) throws IOException {
        Path file = new Path(hdfsPath);
        InputStream in = null;
        try {
            in = fs.open(file);
            IOUtils.copyBytes(in, System.out, 4096, false);
        } finally {
            IOUtils.closeStream(in);
        }
    }
    
    public void writeFile(String hdfsPath, String content) throws IOException {
        Path file = new Path(hdfsPath);
        OutputStream out = null;
        try {
            out = fs.create(file);
            out.write(content.getBytes());
            System.out.println("文件写入成功: " + hdfsPath);
        } finally {
            IOUtils.closeStream(out);
        }
    }
    
    public void listFiles(String path) throws IOException {
        Path dir = new Path(path);
        FileStatus[] files = fs.listStatus(dir);
        for (FileStatus file : files) {
            System.out.println(file.getPath() + " - " + 
                (file.isDirectory() ? "目录" : "文件"));
        }
    }
    
    public void getFileBlockLocations(String hdfsPath) throws IOException {
        Path file = new Path(hdfsPath);
        FileStatus fileStatus = fs.getFileStatus(file);
        BlockLocation[] locations = fs.getFileBlockLocations(
            fileStatus, 0, fileStatus.getLen());
        for (BlockLocation location : locations) {
            System.out.println("Block: " + location.getOffset() + 
                ", Hosts: " + String.join(",", location.getHosts()));
        }
    }
    
    public void close() throws IOException {
        fs.close();
    }
    
    public static void main(String[] args) {
        try {
            HdfsClient client = new HdfsClient();
            client.mkdir("/user/test");
            client.uploadLocalFileToHdfs("/tmp/data.txt", "/user/test/data.txt");
            client.readFile("/user/test/data.txt");
            client.listFiles("/user/test");
            client.getFileBlockLocations("/user/test/data.txt");
            client.close();
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
}
```

### 2.5 HDFS 读写流程

```
HDFS 写入流程
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 客户端请求写入                                           │
│     ┌──────────┐                                           │
│     │  Client  │ ────── create("/data.txt")                │
│     └──────────┘                                           │
│            │                                                │
│            ▼                                                │
│  2. NameNode 检查权限，返回 DataNode 列表                    │
│     ┌──────────┐                                           │
│     │NameNode  │ ── 返回 DataNode 列表                     │
│     └──────────┘                                           │
│            │                                                │
│     ┌──────┴──────┐                                        │
│     ▼             ▼                                         │
│  ┌──────┐   ┌──────┐   ┌──────┐                           │
│  │ DN1  │   │ DN2  │   │ DN3  │  (Pipeline)              │
│  │      │◄──│      │◄──│      │                          │
│  └──────┘   └──────┘   └──────┘                           │
│     │                                                  │
│     ▼                                                  │
│  3. 数据写入                                               │
│     - 数据packet写入 Pipeline                             │
│     - 每节点确认后继续                                      │
│     - 逐个节点确认 ACK                                      │
│                                                             │
│  4. 完成写入                                               │
│     - 关闭数据流                                           │
│     - 通知 NameNode 完成                                    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.6 HDFS 副本机制

```markdown
副本策略
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  默认副本数：3                                               │
│                                                             │
│  副本分配策略：                                              │
│  1. 第一个副本：写入请求的节点（客户端同节点优先）          │
│  2. 第二个副本：不同机架的随机节点                           │
│  3. 第三个副本：与第二个副本同机架的不同节点                │
│                                                             │
│  机架感知：                                                  │
│  - 减少跨机架网络传输                                       │
│  - 提高容错性                                               │
│                                                             │
│  hdfs-site.xml 配置：                                       │
│  <property>                                                 │
│    <name>dfs.replication</name>                           │
│    <value>3</value>                                        │
│  </property>                                               │
│                                                             │
│  特定文件设置副本数：                                        │
│  hdfs dfs -setrep -w 3 /user/data/file.txt                │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第三章：MapReduce 分布式计算框架

### 3.1 MapReduce 架构

```
MapReduce 架构图
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│                      JobTracker (Hadoop 1.x)               │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 任务调度                                           │    │
│  │  • 资源分配                                           │    │
│  │  • 任务监控                                           │    │
│  │  • 故障检测                                           │    │
│  └─────────────────────────────────────────────────────┘    │
│                          │                                   │
│         ┌────────────────┼────────────────┐                │
│         ▼                ▼                ▼                │
│  ┌──────────┐      ┌──────────┐      ┌──────────┐          │
│  │TaskTracker│      │TaskTracker│      │TaskTracker│        │
│  │ (Map)    │      │ (Reduce) │      │ (Map)    │          │
│  └──────────┘      └──────────┘      └──────────┘          │
│                                                             │
│  Hadoop 2.x YARN 架构                                      │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                    ResourceManager                  │    │
│  │  • 资源管理                                          │    │
│  │  • 任务调度                                          │    │
│  └─────────────────────────────────────────────────────┘    │
│                          │                                   │
│         ┌────────────────┼────────────────┐                │
│         ▼                ▼                ▼                 │
│  ┌──────────┐      ┌──────────┐      ┌──────────┐          │
│  │ NodeMgr  │      │ NodeMgr  │      │ NodeMgr  │          │
│  │Container │      │Container │      │Container │          │
│  └──────────┘      └──────────┘      └──────────┘          │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 3.2 MapReduce 工作流程

```
MapReduce 流程图
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌──────────────────────────────────────────────────────┐   │
│  │                   Input Split                         │   │
│  │     ┌─────┐  ┌─────┐  ┌─────┐  ┌─────┐            │   │
│  │     │split1│  │split2│  │split3│  │split4│            │   │
│  │     └─────┘  └─────┘  └─────┘  └─────┘            │   │
│  └──────────────────────────────────────────────────────┘   │
│                          │                                    │
│                          ▼                                    │
│  ┌──────────────────────────────────────────────────────┐   │
│  │              Map 阶段                                 │   │
│  │  ┌──────┐  ┌──────┐  ┌──────┐  ┌──────┐            │   │
│  │  │ Map1 │  │ Map2 │  │ Map3 │  │ Map4 │            │   │
│  │  │ (k1,v1)│ │ (k1,v1)│ │ (k1,v1)│ │ (k1,v1)│          │   │
│  │  │  →   │  │  →   │  │  →   │  │  →   │            │   │
│  │  │(k2,v2)│  │(k2,v2)│  │(k2,v2)│  │(k2,v2)│            │   │
│  │  └──────┘  └──────┘  └──────┘  └──────┘            │   │
│  └──────────────────────────────────────────────────────┘   │
│                          │                                    │
│           ┌──────────────┼──────────────┐                   │
│           ▼              ▼              ▼                   │
│  ┌──────────────────────────────────────────────────────┐   │
│  │              Shuffle 阶段（排序、分区、合并）          │   │
│  │  ┌────────┐  ┌────────┐  ┌────────┐                │   │
│  │  │Partition│  │Partition│  │Partition│               │   │
│  │  │  0     │  │   1    │  │   2    │                │   │
│  │  └────────┘  └────────┘  └────────┘                │   │
│  └──────────────────────────────────────────────────────┘   │
│                          │                                    │
│                          ▼                                    │
│  ┌──────────────────────────────────────────────────────┐   │
│  │              Reduce 阶段                              │   │
│  │  ┌────────┐  ┌────────┐  ┌────────┐                │   │
│  │  │Reduce1 │  │Reduce2 │  │Reduce3 │                │   │
│  │  │ (k2,list│  │ (k2,list│  │ (k2,list│              │   │
│  │  │  [v2]) │  │  [v2]) │  │  [v2]) │               │   │
│  │  │   →    │  │   →    │  │   →    │               │   │
│  │  │  (k3,v3)│  │ (k3,v3)│  │ (k3,v3)│               │   │
│  │  └────────┘  └────────┘  └────────┘                │   │
│  └──────────────────────────────────────────────────────┘   │
│                          │                                    │
│                          ▼                                    │
│  ┌──────────────────────────────────────────────────────┐   │
│  │                   Output                             │   │
│  │     ┌─────┐  ┌─────┐  ┌─────┐                      │   │
│  │     │part-0│  │part-1│  │part-2│                    │   │
│  │     └─────┘  └─────┘  └─────┘                      │   │
│  └──────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 3.3 MapReduce WordCount 示例

```java
import java.io.IOException;
import java.util.StringTokenizer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class WordCount {
    
    public static class TokenizerMapper 
            extends Mapper<Object, Text, Text, IntWritable> {
        
        private final static IntWritable one = new IntWritable(1);
        private Text word = new Text();
        
        @Override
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
        
        @Override
        public void reduce(Text key, Iterable<IntWritable> values,
                Context context) throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable val : values) {
                sum += val.get();
            }
            result.set(sum);
            context.write(key, result);
        }
    }
    
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "word count");
        
        job.setJarByClass(WordCount.class);
        
        job.setMapperClass(TokenizerMapper.class);
        job.setCombinerClass(IntSumReducer.class);
        job.setReducerClass(IntSumReducer.class);
        
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
```

### 3.4 MapReduce 数据类型

| Hadoop 类型 | Java 类型 | 说明 |
|-------------|-----------|------|
| Text | String | 文本类型 |
| IntWritable | Integer | 32位整数 |
| LongWritable | Long | 64位整数 |
| FloatWritable | Float | 浮点数 |
| DoubleWritable | Double | 双精度浮点数 |
| BooleanWritable | Boolean | 布尔值 |
| NullWritable | null | 空值 |
| BytesWritable | byte[] | 字节数组 |
| MapWritable | Map | Map类型 |
| ArrayWritable | Array | 数组类型 |

---

## 第四章：YARN 资源调度器

### 4.1 YARN 架构

```
YARN 架构图
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│                    ResourceManager                          │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  ┌─────────────┐    ┌─────────────────────────┐   │    │
│  │  │   Scheduler │    │    ApplicationsManager   │   │    │
│  │  │  (调度器)    │    │    (应用程序管理器)       │   │    │
│  │  └─────────────┘    └─────────────────────────┘   │    │
│  │         │                      │                     │    │
│  │  ┌──────┴──────────────────────┴────────────┐       │    │
│  │  │            NodeManager 监控               │       │    │
│  │  │           (节点资源管理)                   │       │    │
│  │  └───────────────────────────────────────────┘       │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                    │
│         ┌───────────────┼───────────────┐                   │
│         ▼               ▼               ▼                    │
│  ┌────────────┐   ┌────────────┐   ┌────────────┐          │
│  │ NodeManager│   │ NodeManager│   │ NodeManager│          │
│  │ Container  │   │ Container  │   │ Container  │          │
│  │ ┌────────┐ │   │ ┌────────┐ │   │ ┌────────┐ │          │
│  │ │AppMaster│ │   │ │Map Task│ │   │ │Reduce  │ │          │
│  │ └────────┘ │   │ └────────┘ │   │ └────────┘ │          │
│  └────────────┘   └────────────┘   └────────────┘          │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 4.2 YARN 核心组件

```markdown
YARN 组件说明
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ResourceManager (RM)                                       │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 集群资源统一管理                                  │    │
│  │  • 接收用户作业提交                                  │    │
│  │  • 调度器分配资源                                    │    │
│  │  • 与 NodeManager 通信                              │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  NodeManager (NM)                                           │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 管理单个节点资源                                  │    │
│  │  • 启动和监控 Container                             │    │
│  │  • 向 ResourceManager 汇报状态                      │    │
│  │  • 处理 Container 生命周期                           │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  ApplicationMaster (AM)                                      │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 为应用程序申请资源                                │    │
│  │  • 任务调度和监控                                    │    │
│  │  • 任务容错                                          │    │
│  │  • 与 ResourceManager 协商资源                     │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Container                                                  │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 资源抽象（内存、CPU、磁盘、网络）                 │    │
│  │  • 任务运行载体                                      │    │
│  │  • 环境隔离                                          │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 4.3 YARN 调度器

```
YARN 调度器对比
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  FIFO Scheduler (先进先出调度器)                            │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 简单队列                                          │    │
│  │  • 先提交的作业先执行                                │    │
│  │  • 大作业会阻塞小作业                                │    │
│  │  • 适用场景：小型集群                                │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Capacity Scheduler (容量调度器)                            │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 多个队列，每个队列有容量                          │    │
│  │  • 资源复用                                          │    │
│  │  • 支持优先级                                        │    │
│  │  • 适用场景：多用户共享集群                          │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Fair Scheduler (公平调度器)                                │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 资源公平分配                                      │    │
│  │  • 作业自动放置                                      │    │
│  │  • 支持抢占                                           │    │
│  │  • 适用场景：多用户多作业                            │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第五章：Hadoop 集群搭建

### 5.1 集群规划

```
集群规划示例
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  节点规划（5节点集群）                                       │
│                                                             │
│  ┌──────────────┬──────────────┬──────────────┐           │
│  │   节点名称    │     IP       │    角色      │           │
│  ├──────────────┼──────────────┼──────────────┤           │
│  │  namenode    │  192.168.1.1 │ NameNode     │           │
│  │              │              │ ResourceMgr  │           │
│  ├──────────────┼──────────────┼──────────────┤           │
│  │  datanode1   │  192.168.1.2 │ DataNode     │           │
│  │              │              │ NodeManager  │           │
│  ├──────────────┼──────────────┼──────────────┤           │
│  │  datanode2   │  192.168.1.3 │ DataNode     │           │
│  │              │              │ NodeManager  │           │
│  ├──────────────┼──────────────┼──────────────┤           │
│  │  datanode3   │  192.168.1.4 │ DataNode     │           │
│  │              │              │ NodeManager  │           │
│  ├──────────────┼──────────────┼──────────────┤           │
│  │  secondary   │  192.168.1.5 │ SecondaryNN  │           │
│  │              │              │ NodeManager  │           │
│  └──────────────┴──────────────┴──────────────┘           │
│                                                             │
│  硬件建议：                                                 │
│  - NameNode: 8+ 核 CPU, 16GB+ 内存, SSD                   │
│  - DataNode: 8+ 核 CPU, 16GB+ 内存, 多盘                  │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 5.2 环境准备

```bash
# 1. 安装 JDK
sudo tar -xzf jdk-8u361-linux-x64.tar.gz -C /usr/local/
sudo ln -s /usr/local/jdk1.8.0_361 /usr/local/jdk

# 配置环境变量 /etc/profile
export JAVA_HOME=/usr/local/jdk
export PATH=$JAVA_HOME/bin:$PATH

# 2. 配置 hosts
sudo vi /etc/hosts
192.168.1.1 namenode
192.168.1.2 datanode1
192.168.1.3 datanode2
192.168.1.4 datanode3
192.168.1.5 secondary

# 3. 配置 SSH 免密登录
ssh-keygen -t rsa
ssh-copy-id -i ~/.ssh/id_rsa.pub namenode

# 4. 关闭防火墙
sudo systemctl stop firewalld
sudo systemctl disable firewalld

# 5. 关闭 SELinux
sudo setenforce 0

# 6. 配置 NTP 时间同步
sudo yum install ntp
sudo systemctl start ntpd
```

### 5.3 Hadoop 配置

```xml
<!-- core-site.xml -->
<configuration>
    <property>
        <name>fs.defaultFS</name>
        <value>hdfs://namenode:9000</value>
    </property>
    <property>
        <name>hadoop.tmp.dir</name>
        <value>/usr/local/hadoop/data/tmp</value>
    </property>
</configuration>
```

```xml
<!-- hdfs-site.xml -->
<configuration>
    <property>
        <name>dfs.replication</name>
        <value>2</value>
    </property>
    <property>
        <name>dfs.namenode.name.dir</name>
        <value>file:///usr/local/hadoop/data/namenode</value>
    </property>
    <property>
        <name>dfs.datanode.data.dir</name>
        <value>file:///usr/local/hadoop/data/datanode</value>
    </property>
</configuration>
```

```xml
<!-- mapred-site.xml -->
<configuration>
    <property>
        <name>mapreduce.framework.name</name>
        <value>yarn</value>
    </property>
</configuration>
```

```xml
<!-- yarn-site.xml -->
<configuration>
    <property>
        <name>yarn.resourcemanager.hostname</name>
        <value>namenode</value>
    </property>
    <property>
        <name>yarn.nodemanager.aux-services</name>
        <value>mapreduce_shuffle</value>
    </property>
    <property>
        <name>yarn.nodemanager.resource.memory-mb</name>
        <value>8192</value>
    </property>
    <property>
        <name>yarn.nodemanager.resource.cpu-vcores</name>
        <value>4</value>
    </property>
</configuration>
```

```bash
<!-- workers -->
datanode1
datanode2
datanode3
```

### 5.4 集群启动

```bash
# 1. 格式化 NameNode（首次启动）
hdfs namenode -format

# 2. 启动 HDFS
start-dfs.sh

# 3. 启动 YARN
start-yarn.sh

# 4. 检查进程
jps

# 5. Web UI 访问
# NameNode: http://namenode:9870
# ResourceManager: http://namenode:8088
```

---

## 第六章：Hadoop 生态组件

### 6.1 生态组件概览

```
Hadoop 生态系统
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  数据采集层                                                  │
│  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐      │
│  │  Sqoop  │  │  Flume  │  │  Canal  │  │  DataX  │      │
│  │ RDB→HDFS│  │ 日志采集 │  │ MySQL→  │  │ 离线    │      │
│  │        │  │        │  │  HDFS   │  │ 数据同步│      │
│  └─────────┘  └─────────┘  └─────────┘  └─────────┘      │
│                                                             │
│  数据存储层                                                  │
│  ┌─────────┐  ┌─────────┐  ┌─────────┐                   │
│  │   HDFS  │  │  HBase  │  │  Kafka  │                   │
│  │ 文件存储 │  │列式存储 │  │消息队列 │                   │
│  └─────────┘  └─────────┘  └─────────┘                   │
│                                                             │
│  数据处理层                                                  │
│  ┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐      │
│  │ MapReduce│  │  Hive   │  │  Spark  │  │  Flink  │      │
│  │ 批处理   │  │ SQL查询  │  │ 统一计算│  │流处理   │      │
│  └─────────┘  └─────────┘  └─────────┘  └─────────┘      │
│                                                             │
│  调度管理层                                                  │
│  ┌─────────┐  ┌─────────┐  ┌─────────┐                     │
│  │  Oozie  │  │Azkaban │  │ Airflow │                     │
│  │ 工作流  │  │ 任务调度│  │ 任务编排│                     │
│  └─────────┘  └─────────┘  └─────────┘                     │
│                                                             │
│  协调服务层                                                  │
│  ┌─────────────┐                                          │
│  │  ZooKeeper │                                          │
│  │ 分布式协调  │                                          │
│  └─────────────┘                                          │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 6.2 Sqoop 数据同步

```bash
# Sqoop - 关系数据库与 HDFS 数据同步

# 导入数据
sqoop import \
    --connect jdbc:mysql://localhost:3306/mydb \
    --username root \
    --password password \
    --table employees \
    --target-dir /user/hdfs/employees \
    --fields-terminated-by ',' \
    -m 4

# 增量导入
sqoop import \
    --connect jdbc:mysql://localhost:3306/mydb \
    --username root \
    --password password \
    --table employees \
    --target-dir /user/hdfs/employees \
    --check-column id \
    --incremental append \
    --last-value 1000

# 导出数据
sqoop export \
    --connect jdbc:mysql://localhost:3306/mydb \
    --username root \
    --password password \
    --table employees \
    --export-dir /user/hdfs/employees \
    --input-fields-terminated-by ','
```

### 6.3 HBase 列式数据库

```bash
# HBase Shell 操作

# 创建表
create 'user_behavior', 'info', 'behavior'

# 插入数据
put 'user_behavior', 'row1', 'info:user_id', '10001'
put 'user_behavior', 'row1', 'behavior:action', 'click'

# 查询数据
get 'user_behavior', 'row1'
scan 'user_behavior'

# 删除数据
delete 'user_behavior', 'row1', 'behavior:action'
```

### 6.4 ZooKeeper 分布式协调

```bash
# ZooKeeper 基本操作

# 启动 ZooKeeper
zkServer.sh start

# 连接 ZooKeeper
zkCli.sh -server localhost:2181

# 基本操作
ls /
create /test "data"
get /test
set /test "newdata"
delete /test
```

---

## 第七章：Hadoop 性能调优

### 7.1 HDFS 性能调优

```xml
<!-- hdfs-site.xml 调优配置 -->

<!-- NameNode 调优 -->
<property>
    <name>dfs.namenode.handler.count</name>
    <value>20</value>
</property>

<!-- DataNode 调优 -->
<property>
    <name>dfs.datanode.handler.count</name>
    <value>10</value>
</property>

<!-- 块大小调整 -->
<property>
    <name>dfs.blocksize</name>
    <value>134217728</value>
</property>
```

### 7.2 MapReduce 性能调优

```xml
<!-- mapred-site.xml 调优配置 -->

<!-- Map 任务调优 -->
<property>
    <name>mapreduce.map.memory.mb</name>
    <value>2048</value>
</property>
<property>
    <name>mapreduce.map.output.compress</name>
    <value>true</value>
</property>

<!-- Reduce 任务调优 -->
<property>
    <name>mapreduce.reduce.memory.mb</name>
    <value>4096</value>
</property>
<property>
    <name>mapreduce.reduce.shuffle.parallelcopies</name>
    <value>10</value>
</property>

<!-- Shuffle 调优 -->
<property>
    <name>mapreduce.task.io.sort.mb</name>
    <value>512</value>
</property>
```

### 7.3 YARN 资源调优

```xml
<!-- yarn-site.xml 调优配置 -->

<!-- NodeManager 调优 -->
<property>
    <name>yarn.nodemanager.resource.memory-mb</name>
    <value>16384</value>
</property>
<property>
    <name>yarn.nodemanager.resource.cpu-vcores</name>
    <value>8</value>
</property>

<!-- Container 调优 -->
<property>
    <name>yarn.scheduler.minimum-allocation-mb</name>
    <value>1024</value>
</property>
<property>
    <name>yarn.scheduler.maximum-allocation-mb</name>
    <value>8192</value>
</property>
```

---

## 第八章：Hadoop 安全与权限

### 8.1 Hadoop 安全机制

```
Hadoop 安全体系
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  认证 (Authentication)                                      │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • Kerberos 认证                                     │    │
│  │  • SSL/TLS 加密传输                                  │    │
│  │  • Token 机制                                        │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  授权 (Authorization)                                       │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • ACL 访问控制列表                                  │    │
│  │  • 权限模型 (Owner/Group/Other)                     │    │
│  │  • Ranger / Sentry 策略管理                         │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  审计 (Audit)                                               │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 操作日志记录                                      │    │
│  │  • 审计日志导出                                      │    │
│  │  • 合规性报告                                        │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 8.2 HDFS 权限管理

```bash
# HDFS 权限操作

# 查看权限
hdfs dfs -ls /user

# 创建目录并设置权限
hdfs dfs -mkdir -p /user/hadoop/project
hdfs dfs -chmod 755 /user/hadoop/project

# 修改所有者
hdfs dfs -chown hadoop:hadoop /user/hadoop/project

# 设置 ACL
hdfs dfs -setfacl -m user:alice:rwx /user/hadoop/project
hdfs dfs -getfacl /user/hadoop/project
```

---

## 第九章：Hadoop 运维与监控

### 9.1 集群管理命令

```bash
# HDFS 管理命令

# 格式化 NameNode
hdfs namenode -format

# 安全模式操作
hdfs dfsadmin -safemode get
hdfs dfsadmin -safemode enter
hdfs dfsadmin -safemode leave

# 刷新节点
hdfs dfsadmin -refreshNodes

# 查看集群状态
hdfs dfsadmin -report

# 均衡集群
hdfs balancer
```

```bash
# YARN 管理命令

# 查看集群状态
yarn node -list -all

# 应用程序管理
yarn application -list
yarn application -kill <app-id>

# 查看日志
yarn logs -applicationId <app-id>
```

### 9.2 监控指标

```
Hadoop 监控指标
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  HDFS 监控指标                                              │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 集群容量使用率                                    │    │
│  │  • DataNode 存活数量                                │    │
│  │  • Block 副本不足数量                               │    │
│  │  • NameNode 内存使用                                │    │
│  │  • 读写请求延迟                                      │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  YARN 监控指标                                              │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 集群可用内存和 CPU                               │    │
│  │  • 正在运行的 Container 数量                        │    │
│  │  • 队列资源使用率                                    │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  常用监控工具                                               │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • Apache Ambari                                    │    │
│  │  • Cloudera Manager                                 │    │
│  │  • Prometheus + Grafana                             │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第十章：Hadoop 最佳实践

### 10.1 开发最佳实践

```java
// Hadoop 开发最佳实践

// 1. 合理使用 Counter
public class MyMapper extends Mapper<LongWritable, Text, Text, NullWritable> {
    
    private Counter invalidRecordCounter;
    
    @Override
    protected void setup(Context context) {
        invalidRecordCounter = context.getCounter("MyGroup", "InvalidRecords");
    }
    
    @Override
    public void map(...) {
        try {
            // 业务逻辑
        } catch (Exception e) {
            invalidRecordCounter.increment(1);
        }
    }
}

// 2. 错误处理和恢复
public class FaultTolerantMapper extends Mapper<...> {
    
    private MultipleOutputs<Text, NullWritable> mos;
    
    @Override
    protected void setup(Context context) {
        mos = new MultipleOutputs<>(context);
    }
    
    @Override
    public void map(...) {
        try {
            // 处理数据
        } catch (Exception e) {
            mos.write("error", key, value, "/errors");
        }
    }
    
    @Override
    protected void cleanup(Context context) throws IOException {
        mos.close();
    }
}

// 3. 合理使用复用对象
public class OptimizeMapper extends Mapper<...> {
    
    private Text outputKey = new Text();
    private IntWritable outputValue = new IntWritable();
}
```

### 10.2 运维最佳实践

```bash
# 1. 定期检查集群健康
hdfs dfsadmin -report
yarn node -list

# 2. 定期清理临时文件
hdfs dfs -rm -r -skipTrash /tmp/hadoop-yarn/*

# 3. 定期备份 NameNode 元数据
hdfs dfsadmin -safemode enter
hdfs dfs -cp /hdfs/path /backup/path
hdfs dfsadmin -safemode leave

# 4. 合理设置副本数
hdfs dfs -setrep -w 3 /important/data

# 5. 定期执行均衡
hdfs balancer -threshold 10
```

### 10.3 Hadoop 学习路径

```
Hadoop 学习路径
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  初级 (1-2个月)                                              │
│  ├── Hadoop 基础概念与架构                                  │
│  ├── HDFS 基本操作与原理                                    │
│  ├── MapReduce 编程基础                                     │
│  ├── YARN 基本概念                                          │
│  └── 单节点集群搭建                                          │
│                                                             │
│  中级 (2-3个月)                                              │
│  ├── 完整集群搭建与配置                                      │
│  ├── MapReduce 高级编程                                     │
│  ├── HDFS 原理与调优                                        │
│  ├── YARN 调度器详解                                       │
│  └── 生态组件入门（Hive, HBase, Sqoop）                    │
│                                                             │
│  高级 (3-6个月)                                              │
│  ├── Hadoop 安全配置（Kerberos）                           │
│  ├── 集群性能调优                                           │
│  ├── 高可用配置                                             │
│  └── 分布式协调服务 Zookeeper                               │
│                                                             │
│  专家 (持续学习)                                             │
│  ├── Hadoop 内核源码                                        │
│  ├── 大数据平台架构设计                                      │
│  ├── 云原生大数据技术                                        │
│  └── 新一代数据湖技术                                       │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
