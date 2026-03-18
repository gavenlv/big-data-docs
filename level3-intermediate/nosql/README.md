# NoSQL 数据库 - 从零基础到专家

## 目录

- [第一章：NoSQL 概述](#第一章nosql-概述)
- [第二章：HBase](#第二章hbase)
- [第三章：Redis](#第三章redis)
- [第四章：MongoDB](#第四章mongodb)
- [第五章：Cassandra](#第五章cassandra)
- [第六章：Elasticsearch](#第六章elasticsearch)
- [第七章：NoSQL 选型](#第七章nosql-选型)
- [第八章：最佳实践](#第八章最佳实践)

---

## 第一章：NoSQL 概述

### 1.1 什么是 NoSQL？

NoSQL（Not Only SQL）是指非关系型数据库，它打破了传统关系型数据库的范式约束，提供了更灵活的数据模型，能够更好地处理大规模、高并发、非结构化数据。

```
NoSQL 定位
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                    NoSQL 核心特点                      │    │
│  ├─────────────────────────────────────────────────────┤    │
│  │                                                     │    │
│  │  ┌─────────┐  ┌─────────┐  ┌─────────┐          │    │
│  │  │ 灵活模式 │  │ 水平扩展 │  │ 高性能   │          │    │
│  │  │         │  │         │  │         │          │    │
│  │  └─────────┘  └─────────┘  └─────────┘          │    │
│  │                                                     │    │
│  │  特点：无模式 | 分布式 | 高可用 | 高性能         │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.2 NoSQL 分类

```
NoSQL 数据库分类
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 键值存储（Key-Value）                                    │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 数据模型：键值对                                   │    │
│  │  • 代表：Redis、Memcached、Riak                      │    │
│  │  • 适用：缓存、会话存储、高速读写                     │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  2. 列族存储（Column Family）                                │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 数据模型：列族                                     │    │
│  │  • 代表：HBase、Cassandra                            │    │
│  │  • 适用：海量数据存储、时间序列数据                   │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  3. 文档存储（Document）                                     │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 数据模型：JSON/BSON 文档                           │    │
│  │  • 代表：MongoDB、CouchDB                            │    │
│  │  • 适用：内容管理、用户资料、游戏数据                 │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  4. 图数据库（Graph）                                        │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 数据模型：节点、边、属性                           │    │
│  │  • 代表：Neo4j、JanusGraph                           │    │
│  │  • 适用：社交网络、推荐系统、知识图谱                 │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  5. 搜索引擎（Search Engine）                                │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  • 数据模型：倒排索引                                 │    │
│  │  • 代表：Elasticsearch、Solr                         │    │
│  │  • 适用：全文搜索、日志分析、数据分析                 │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.3 NoSQL vs SQL

| 特性 | SQL | NoSQL |
|------|-----|-------|
| 数据模型 | 表结构，固定模式 | 灵活模式 |
| 扩展性 | 垂直扩展 | 水平扩展 |
| 事务 | ACID | BASE |
| 查询 | SQL | 各数据库特有 |
| 适用场景 | 复杂查询、事务 | 高并发、大数据 |
| 一致性 | 强一致性 | 最终一致性 |

---

## 第二章：HBase

### 2.1 HBase 概述

HBase 是一个分布式、可扩展、面向列的开源 NoSQL 数据库，基于 Google Bigtable 论文实现，运行在 HDFS 之上。

```
HBase 架构
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌─────────────────────────────────────────────────────┐    │
│  │              HMaster（主节点）                        │    │
│  │  • 管理 RegionServer                                  │    │
│  │  • 分配 Region                                        │    │
│  │  • DDL 操作                                           │    │
│  └─────────────────────────────────────────────────────┘    │
│                         │                                   │
│         ┌───────────────┼───────────────┐                   │
│         ▼               ▼               ▼                    │
│  ┌────────────┐   ┌────────────┐   ┌────────────┐          │
│  │RegionServer│   │RegionServer│   │RegionServer│          │
│  │   RS1     │   │   RS2     │   │   RS3     │          │
│  │ ┌────────┐│   │ ┌────────┐│   │ ┌────────┐│          │
│  │ │Region 0││   │ │Region 1││   │ │Region 2││          │
│  │ │Region 3││   │ │Region 4││   │ │Region 5││          │
│  │ └────────┘│   │ └────────┘│   │ └────────┘│          │
│  │  WAL(HLog)│   │  WAL(HLog)│   │  WAL(HLog)│          │
│  │ BlockCache│   │ BlockCache│   │ BlockCache│          │
│  └────────────┘   └────────────┘   └────────────┘          │
│                                                             │
│  ZooKeeper：协调服务、Master选举、元数据存储                 │
│  HDFS：底层存储                                             │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.2 HBase 数据模型

```
HBase 数据模型
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  Table（表）                                                │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  Row Key（行键）                                      │    │
│  │  ┌─────────────────────────────────────────────┐     │    │
│  │  │  Column Family 1（列族）                     │     │    │
│  │  │  ┌─────────┬─────────┬─────────┐          │     │    │
│  │  │  │ Column  │ Column  │ Column  │          │     │    │
│  │  │  │  Qualifier│  Qualifier│  Qualifier│          │     │    │
│  │  │  │ (value) │ (value) │ (value) │          │     │    │
│  │  │  └─────────┴─────────┴─────────┘          │     │    │
│  │  └─────────────────────────────────────────────┘     │    │
│  │  ┌─────────────────────────────────────────────┐     │    │
│  │  │  Column Family 2（列族）                     │     │    │
│  │  │  ┌─────────┬─────────┐                     │     │    │
│  │  │  │ Column  │ Column  │                     │     │    │
│  │  │  │  Qualifier│  Qualifier│                     │     │    │
│  │  │  │ (value) │ (value) │                     │     │    │
│  │  │  └─────────┴─────────┘                     │     │    │
│  │  └─────────────────────────────────────────────┘     │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  特点：                                                     │
│  • Row Key 是唯一的，按字典序排序                          │
│  • 列族是列的集合，表定义时确定                            │
│  • 列标识符（Column Qualifier）动态添加                    │
│  • 每个单元格可以存储多个版本（Timestamp）                 │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 2.3 HBase Shell 操作

```bash
# 进入 HBase Shell
hbase shell

# 1. 表操作
# 创建表
create 'users', 'info', 'address'
create 'users', {NAME => 'info', VERSIONS => 3}, {NAME => 'address', TTL => '86400'}

# 查看所有表
list

# 查看表详情
describe 'users'

# 禁用/启用表
disable 'users'
enable 'users'

# 删除表
disable 'users'
drop 'users'

# 2. 数据操作
# 插入数据
put 'users', 'row1', 'info:name', '张三'
put 'users', 'row1', 'info:age', '25'
put 'users', 'row1', 'address:city', '北京'

# 读取数据
get 'users', 'row1'
get 'users', 'row1', {COLUMN => 'info'}
get 'users', 'row1', {COLUMN => ['info:name', 'address:city']}

# 扫描表
scan 'users'
scan 'users', {LIMIT => 10}
scan 'users', {STARTROW => 'row1', STOPROW => 'row5'}
scan 'users', {COLUMNS => 'info:name'}

# 删除数据
delete 'users', 'row1', 'info:age'
deleteall 'users', 'row1'

# 3. 其他操作
# 统计行数
count 'users'

# 清空表
truncate 'users'

# 修改表结构
alter 'users', {NAME => 'info', VERSIONS => 5}

# 退出
exit
```

### 2.4 Java API

```java
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.*;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;

public class HBaseDemo {
    
    private static final String TABLE_NAME = "users";
    private static final String CF_INFO = "info";
    private static final String CF_ADDRESS = "address";
    
    public static void main(String[] args) throws Exception {
        // 创建配置
        Configuration conf = HBaseConfiguration.create();
        conf.set("hbase.zookeeper.quorum", "localhost");
        conf.set("hbase.zookeeper.property.clientPort", "2181");
        
        // 创建连接
        Connection connection = ConnectionFactory.createConnection(conf);
        Admin admin = connection.getAdmin();
        
        // 1. 创建表
        TableName tableName = TableName.valueOf(TABLE_NAME);
        if (!admin.tableExists(tableName)) {
            TableDescriptorBuilder tableDescBuilder = TableDescriptorBuilder.newBuilder(tableName);
            
            ColumnFamilyDescriptor cfInfo = ColumnFamilyDescriptorBuilder
                .newBuilder(Bytes.toBytes(CF_INFO))
                .setMaxVersions(3)
                .build();
            
            ColumnFamilyDescriptor cfAddress = ColumnFamilyDescriptorBuilder
                .newBuilder(Bytes.toBytes(CF_ADDRESS))
                .build();
            
            tableDescBuilder.setColumnFamily(cfInfo);
            tableDescBuilder.setColumnFamily(cfAddress);
            
            admin.createTable(tableDescBuilder.build());
            System.out.println("Table created");
        }
        
        // 2. 插入数据
        Table table = connection.getTable(tableName);
        Put put = new Put(Bytes.toBytes("row1"));
        put.addColumn(Bytes.toBytes(CF_INFO), Bytes.toBytes("name"), Bytes.toBytes("张三"));
        put.addColumn(Bytes.toBytes(CF_INFO), Bytes.toBytes("age"), Bytes.toBytes("25"));
        put.addColumn(Bytes.toBytes(CF_ADDRESS), Bytes.toBytes("city"), Bytes.toBytes("北京"));
        table.put(put);
        System.out.println("Data inserted");
        
        // 3. 查询数据
        Get get = new Get(Bytes.toBytes("row1"));
        Result result = table.get(get);
        byte[] nameValue = result.getValue(Bytes.toBytes(CF_INFO), Bytes.toBytes("name"));
        System.out.println("Name: " + Bytes.toString(nameValue));
        
        // 4. 扫描数据
        Scan scan = new Scan();
        scan.withStartRow(Bytes.toBytes("row1"));
        scan.withStopRow(Bytes.toBytes("row5"));
        ResultScanner scanner = table.getScanner(scan);
        for (Result r : scanner) {
            System.out.println("Row: " + Bytes.toString(r.getRow()));
        }
        scanner.close();
        
        // 5. 删除数据
        Delete delete = new Delete(Bytes.toBytes("row1"));
        delete.addColumn(Bytes.toBytes(CF_INFO), Bytes.toBytes("age"));
        table.delete(delete);
        System.out.println("Data deleted");
        
        // 关闭资源
        table.close();
        admin.close();
        connection.close();
    }
}
```

---

## 第三章：Redis

### 3.1 Redis 概述

Redis 是一个开源的内存数据结构存储系统，可用作数据库、缓存和消息代理。它支持多种数据结构，如字符串、哈希、列表、集合、有序集合等。

```
Redis 特点
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 内存存储                                                │
│     - 数据存储在内存中，读写速度极快                       │
│     - 支持持久化（RDB、AOF）                               │
│                                                             │
│  2. 丰富的数据类型                                          │
│     - String、Hash、List、Set、Sorted Set                  │
│     - Bitmap、HyperLogLog、Geo、Stream                     │
│                                                             │
│  3. 高性能                                                  │
│     - 单线程模型，避免锁竞争                               │
│     - QPS 可达 10万+                                       │
│                                                             │
│  4. 高可用                                                  │
│     - 主从复制                                             │
│     - Sentinel 哨兵                                        │
│     - Cluster 集群                                         │
│                                                             │
│  5. 功能丰富                                                │
│     - 发布订阅                                             │
│     - 事务                                                 │
│     - Lua 脚本                                             │
│     - 管道                                                 │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 3.2 Redis 数据类型

```bash
# 1. String（字符串）
SET name "张三"
GET name
SET counter 100
INCR counter
INCRBY counter 10
DECR counter
SETEX session 3600 "user123"  # 设置过期时间

# 2. Hash（哈希）
HSET user:1 name "张三" age 25 city "北京"
HGET user:1 name
HGETALL user:1
HMSET user:2 name "李四" age 30
HINCRBY user:1 age 1

# 3. List（列表）
LPUSH queue "task1"
LPUSH queue "task2"
RPUSH queue "task3"
LRANGE queue 0 -1
LPOP queue
RPOP queue
LLEN queue

# 4. Set（集合）
SADD tags "redis" "database" "nosql"
SMEMBERS tags
SISMEMBER tags "redis"
SREM tags "nosql"
SINTER tags1 tags2  # 交集
SUNION tags1 tags2  # 并集

# 5. Sorted Set（有序集合）
ZADD leaderboard 100 "player1" 200 "player2" 150 "player3"
ZRANGE leaderboard 0 -1 WITHSCORES
ZRANGEBYSCORE leaderboard 100 200
ZREVRANGE leaderboard 0 2  # 前三名
ZINCRBY leaderboard 50 "player1"

# 6. Bitmap（位图）
SETBIT online:20240101 1001 1
GETBIT online:20240101 1001
BITCOUNT online:20240101

# 7. HyperLogLog（基数统计）
PFADD visitors user1 user2 user3
PFCOUNT visitors

# 8. Geo（地理位置）
GEOADD cities 116.40 39.90 "北京" 121.47 31.23 "上海"
GEODIST cities "北京" "上海" km
GEORADIUS cities 116.40 39.90 500 km
```

### 3.3 Redis 持久化

```bash
# RDB 持久化（快照）
# 配置 redis.conf
save 900 1      # 900秒内至少1个key变化则保存
save 300 10     # 300秒内至少10个key变化则保存
save 60 10000   # 60秒内至少10000个key变化则保存

# AOF 持久化（日志）
# 配置 redis.conf
appendonly yes
appendfsync everysec  # 每秒同步
# appendfsync always  # 每次写入都同步
# appendfsync no      # 由操作系统决定

# 手动触发保存
SAVE        # 阻塞保存
BGSAVE      # 后台保存
```

### 3.4 Redis 集群

```bash
# 1. 主从复制
# 从节点配置
replicaof master_host 6379
masterauth password

# 2. Sentinel 哨兵模式
# sentinel.conf
sentinel monitor mymaster 127.0.0.1 6379 2
sentinel down-after-milliseconds mymaster 5000
sentinel failover-timeout mymaster 60000
sentinel parallel-syncs mymaster 1

# 启动 Sentinel
redis-sentinel sentinel.conf

# 3. Cluster 集群模式
# 创建集群
redis-cli --cluster create \
  192.168.1.1:6379 192.168.1.2:6379 192.168.1.3:6379 \
  192.168.1.4:6379 192.168.1.5:6379 192.168.1.6:6379 \
  --cluster-replicas 1
```

### 3.5 Java 操作 Redis

```java
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

public class RedisDemo {
    
    public static void main(String[] args) {
        // 创建连接池
        JedisPoolConfig config = new JedisPoolConfig();
        config.setMaxTotal(100);
        config.setMaxIdle(50);
        
        JedisPool pool = new JedisPool(config, "localhost", 6379);
        
        try (Jedis jedis = pool.getResource()) {
            // String
            jedis.set("name", "张三");
            String name = jedis.get("name");
            System.out.println("Name: " + name);
            
            // Hash
            jedis.hset("user:1", "name", "张三");
            jedis.hset("user:1", "age", "25");
            Map<String, String> user = jedis.hgetAll("user:1");
            System.out.println("User: " + user);
            
            // List
            jedis.lpush("queue", "task1", "task2");
            List<String> queue = jedis.lrange("queue", 0, -1);
            System.out.println("Queue: " + queue);
            
            // Set
            jedis.sadd("tags", "redis", "database");
            Set<String> tags = jedis.smembers("tags");
            System.out.println("Tags: " + tags);
            
            // Sorted Set
            jedis.zadd("leaderboard", 100, "player1");
            jedis.zadd("leaderboard", 200, "player2");
            Set<Tuple> leaderboard = jedis.zrangeWithScores("leaderboard", 0, -1);
            System.out.println("Leaderboard: " + leaderboard);
            
            // 设置过期时间
            jedis.setex("session", 3600, "user123");
            
        } finally {
            pool.close();
        }
    }
}
```

---

## 第四章：MongoDB

### 4.1 MongoDB 概述

MongoDB 是一个基于分布式文件存储的文档数据库，使用 JSON 风格的 BSON 格式存储数据，具有高性能、易部署、易使用等特点。

```
MongoDB 特点
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 文档模型                                                │
│     - BSON 格式（Binary JSON）                             │
│     - 灵活的数据结构                                       │
│     - 支持嵌套文档和数组                                   │
│                                                             │
│  2. 高性能                                                  │
│     - 内存映射存储引擎                                     │
│     - 支持索引                                             │
│     - 支持聚合管道                                         │
│                                                             │
│  3. 高可用                                                  │
│     - 副本集                                               │
│     - 自动故障转移                                         │
│                                                             │
│  4. 水平扩展                                                │
│     - 分片集群                                             │
│     - 自动数据分布                                         │
│                                                             │
│  5. 丰富的功能                                              │
│     - 聚合框架                                             │
│     - 全文搜索                                             │
│     - 地理空间查询                                         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 4.2 MongoDB 基本操作

```bash
# 1. 数据库操作
# 切换/创建数据库
use mydb

# 查看当前数据库
db

# 查看所有数据库
show dbs

# 删除数据库
db.dropDatabase()

# 2. 集合操作
# 创建集合
db.createCollection("users")

# 查看集合
show collections

# 删除集合
db.users.drop()

# 3. 文档操作
# 插入文档
db.users.insertOne({
    name: "张三",
    age: 25,
    email: "zhangsan@example.com",
    address: {
        city: "北京",
        zip: "100000"
    },
    tags: ["developer", "mongodb"]
})

db.users.insertMany([
    { name: "李四", age: 30 },
    { name: "王五", age: 35 }
])

# 查询文档
db.users.find()
db.users.find({ age: { $gte: 25 } })
db.users.find({ name: "张三" })
db.users.findOne({ name: "张三" })

# 条件查询
# $eq, $ne, $gt, $gte, $lt, $lte, $in, $nin
db.users.find({ age: { $gte: 25, $lte: 35 } })
db.users.find({ tags: { $in: ["developer"] } })

# 逻辑操作
# $and, $or, $not, $nor
db.users.find({
    $and: [
        { age: { $gte: 25 } },
        { city: "北京" }
    ]
})

# 更新文档
db.users.updateOne(
    { name: "张三" },
    { $set: { age: 26 } }
)

db.users.updateMany(
    { age: { $lt: 30 } },
    { $set: { status: "young" } }
)

# 删除文档
db.users.deleteOne({ name: "张三" })
db.users.deleteMany({ age: { $lt: 25 } })
```

### 4.3 MongoDB 聚合

```bash
# 聚合管道
# $match, $group, $sort, $project, $limit, $skip, $lookup

db.orders.aggregate([
    { $match: { status: "completed" } },
    { $group: {
        _id: "$customer_id",
        total: { $sum: "$amount" },
        count: { $sum: 1 }
    }},
    { $sort: { total: -1 } },
    { $limit: 10 }
])

# 关联查询（$lookup）
db.orders.aggregate([
    {
        $lookup: {
            from: "customers",
            localField: "customer_id",
            foreignField: "_id",
            as: "customer"
        }
    }
])

# MapReduce
db.orders.mapReduce(
    function() { emit(this.customer_id, this.amount); },
    function(key, values) { return Array.sum(values); },
    {
        query: { status: "completed" },
        out: "order_totals"
    }
)
```

### 4.4 Java 操作 MongoDB

```java
import com.mongodb.client.*;
import org.bson.Document;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;

public class MongoDBDemo {
    
    public static void main(String[] args) {
        // 创建连接
        MongoClient client = MongoClients.create("mongodb://localhost:27017");
        MongoDatabase database = client.getDatabase("mydb");
        MongoCollection<Document> collection = database.getCollection("users");
        
        // 插入文档
        Document doc = new Document()
            .append("name", "张三")
            .append("age", 25)
            .append("email", "zhangsan@example.com")
            .append("address", new Document("city", "北京").append("zip", "100000"))
            .append("tags", Arrays.asList("developer", "mongodb"));
        collection.insertOne(doc);
        
        // 查询文档
        Document found = collection.find(Filters.eq("name", "张三")).first();
        System.out.println("Found: " + found.toJson());
        
        // 更新文档
        collection.updateOne(
            Filters.eq("name", "张三"),
            Updates.set("age", 26)
        );
        
        // 删除文档
        collection.deleteOne(Filters.eq("name", "张三"));
        
        // 聚合查询
        AggregateIterable<Document> results = collection.aggregate(Arrays.asList(
            new Document("$match", new Document("age", new Document("$gte", 25))),
            new Document("$group", new Document("_id", "$address.city")
                .append("count", new Document("$sum", 1))),
            new Document("$sort", new Document("count", -1))
        ));
        
        for (Document result : results) {
            System.out.println(result.toJson());
        }
        
        client.close();
    }
}
```

---

## 第五章：Cassandra

### 5.1 Cassandra 概述

Apache Cassandra 是一个开源的分布式 NoSQL 数据库，具有高可用性、高扩展性、无单点故障等特点，适合处理大规模数据。

```
Cassandra 特点
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 分布式架构                                              │
│     - 去中心化设计                                         │
│     - 无主从架构                                           │
│     - 所有节点对等                                         │
│                                                             │
│  2. 高可用性                                                │
│     - 多数据中心复制                                       │
│     - 无单点故障                                           │
│     - 自动故障恢复                                         │
│                                                             │
│  3. 线性扩展                                                │
│     - 水平扩展                                             │
│     - 添加节点即可扩展                                     │
│     - 性能随节点线性增长                                   │
│                                                             │
│  4. 灵活的数据模型                                          │
│     - 列族存储                                             │
│     - 动态列                                               │
│     - 支持复杂数据类型                                     │
│                                                             │
│  5. 可调一致性                                              │
│     - 支持多种一致性级别                                   │
│     - 在一致性和可用性之间权衡                             │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 5.2 Cassandra CQL

```sql
-- 1. Keyspace 操作
-- 创建 Keyspace
CREATE KEYSPACE mykeyspace
WITH replication = {
    'class': 'SimpleStrategy',
    'replication_factor': 3
};

-- 使用 Keyspace
USE mykeyspace;

-- 删除 Keyspace
DROP KEYSPACE mykeyspace;

-- 2. 表操作
-- 创建表
CREATE TABLE users (
    user_id UUID PRIMARY KEY,
    username TEXT,
    email TEXT,
    created_at TIMESTAMP
);

-- 复合主键
CREATE TABLE orders (
    user_id UUID,
    order_id UUID,
    amount DECIMAL,
    status TEXT,
    PRIMARY KEY (user_id, order_id)
) WITH CLUSTERING ORDER BY (order_id DESC);

-- 查看表结构
DESCRIBE TABLE users;

-- 删除表
DROP TABLE users;

-- 3. 数据操作
-- 插入数据
INSERT INTO users (user_id, username, email, created_at)
VALUES (uuid(), '张三', 'zhangsan@example.com', toTimestamp(now()));

-- 查询数据
SELECT * FROM users;
SELECT * FROM users WHERE user_id = ?;
SELECT * FROM orders WHERE user_id = ? ORDER BY order_id DESC LIMIT 10;

-- 更新数据
UPDATE users SET email = 'newemail@example.com' WHERE user_id = ?;

-- 删除数据
DELETE FROM users WHERE user_id = ?;

-- 4. 集合类型
-- Set
CREATE TABLE products (
    product_id UUID PRIMARY KEY,
    name TEXT,
    tags SET<TEXT>
);

INSERT INTO products (product_id, name, tags)
VALUES (uuid(), 'iPhone', {'phone', 'apple', 'electronics'});

-- List
CREATE TABLE posts (
    post_id UUID PRIMARY KEY,
    title TEXT,
    comments LIST<TEXT>
);

-- Map
CREATE TABLE users_profile (
    user_id UUID PRIMARY KEY,
    attributes MAP<TEXT, TEXT>
);

INSERT INTO users_profile (user_id, attributes)
VALUES (uuid(), {'age': '25', 'city': '北京'});
```

---

## 第六章：Elasticsearch

### 6.1 Elasticsearch 概述

Elasticsearch 是一个开源的分布式搜索和分析引擎，基于 Apache Lucene 构建，提供近实时的全文搜索、结构化搜索和分析功能。

```
Elasticsearch 特点
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 全文搜索                                                │
│     - 基于 Lucene 的倒排索引                               │
│     - 支持分词                                             │
│     - 相关性评分                                           │
│                                                             │
│  2. 分布式架构                                              │
│     - 自动分片和副本                                       │
│     - 横向扩展                                             │
│     - 高可用                                               │
│                                                             │
│  3. 实时分析                                                │
│     - 近实时搜索                                           │
│     - 聚合分析                                             │
│     - 时序数据分析                                         │
│                                                             │
│  4. RESTful API                                             │
│     - HTTP 接口                                            │
│     - JSON 格式                                            │
│     - 易于集成                                             │
│                                                             │
│  5. 生态丰富                                                │
│     - ELK Stack（Elasticsearch, Logstash, Kibana）        │
│     - Beats 数据采集                                       │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 6.2 Elasticsearch 基本操作

```bash
# 1. 索引操作
# 创建索引
PUT /myindex
{
    "settings": {
        "number_of_shards": 3,
        "number_of_replicas": 1
    },
    "mappings": {
        "properties": {
            "title": { "type": "text" },
            "content": { "type": "text" },
            "author": { "type": "keyword" },
            "publish_date": { "type": "date" },
            "views": { "type": "integer" }
        }
    }
}

# 查看索引
GET /myindex

# 删除索引
DELETE /myindex

# 2. 文档操作
# 创建文档
POST /myindex/_doc/1
{
    "title": "Elasticsearch 入门",
    "content": "Elasticsearch 是一个分布式搜索和分析引擎...",
    "author": "张三",
    "publish_date": "2024-01-01",
    "views": 100
}

# 获取文档
GET /myindex/_doc/1

# 更新文档
POST /myindex/_doc/1/_update
{
    "doc": {
        "views": 150
    }
}

# 删除文档
DELETE /myindex/_doc/1

# 3. 搜索操作
# 简单搜索
GET /myindex/_search
{
    "query": {
        "match": {
            "title": "Elasticsearch"
        }
    }
}

# 多字段搜索
GET /myindex/_search
{
    "query": {
        "multi_match": {
            "query": "搜索",
            "fields": ["title", "content"]
        }
    }
}

# 布尔查询
GET /myindex/_search
{
    "query": {
        "bool": {
            "must": [
                { "match": { "title": "Elasticsearch" } }
            ],
            "filter": [
                { "range": { "views": { "gte": 100 } } }
            ]
        }
    }
}

# 聚合分析
GET /myindex/_search
{
    "aggs": {
        "by_author": {
            "terms": {
                "field": "author"
            }
        },
        "avg_views": {
            "avg": {
                "field": "views"
            }
        }
    }
}
```

---

## 第七章：NoSQL 选型

### 7.1 选型指南

```
NoSQL 选型决策树
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 数据模型需求                                            │
│     ┌─────────────────────────────────────────────────┐     │
│     │ 键值对？ → Redis、Memcached                     │     │
│     │ 文档？   → MongoDB、CouchDB                     │     │
│     │ 列族？   → HBase、Cassandra                     │     │
│     │ 图？     → Neo4j、JanusGraph                    │     │
│     │ 搜索？   → Elasticsearch、Solr                  │     │
│     └─────────────────────────────────────────────────┘     │
│                                                             │
│  2. 一致性需求                                              │
│     ┌─────────────────────────────────────────────────┐     │
│     │ 强一致性？ → HBase、MongoDB（副本集）           │     │
│     │ 最终一致性？ → Cassandra、Redis                 │     │
│     └─────────────────────────────────────────────────┘     │
│                                                             │
│  3. 扩展性需求                                              │
│     ┌─────────────────────────────────────────────────┐     │
│     │ 水平扩展？ → Cassandra、HBase、MongoDB分片      │     │
│     │ 垂直扩展？ → Redis                              │     │
│     └─────────────────────────────────────────────────┘     │
│                                                             │
│  4. 使用场景                                                │
│     ┌─────────────────────────────────────────────────┐     │
│     │ 缓存？ → Redis、Memcached                       │     │
│     │ 会话存储？ → Redis                              │     │
│     │ 日志/时序？ → HBase、Elasticsearch              │     │
│     │ 内容管理？ → MongoDB                            │     │
│     │ 社交图谱？ → Neo4j                              │     │
│     │ 全文搜索？ → Elasticsearch                      │     │
│     └─────────────────────────────────────────────────┘     │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 7.2 对比总结

| 数据库 | 类型 | 最佳场景 | 优点 | 缺点 |
|--------|------|----------|------|------|
| Redis | 键值 | 缓存、会话 | 极快、丰富数据结构 | 内存限制 |
| HBase | 列族 | 海量数据、时序 | 高吞吐、强一致 | 复杂、延迟 |
| MongoDB | 文档 | 内容管理、敏捷开发 | 灵活、易用 | 内存消耗大 |
| Cassandra | 列族 | 高可用、多数据中心 | 线性扩展、高可用 | 一致性弱 |
| Elasticsearch | 搜索 | 全文搜索、日志分析 | 强大的搜索能力 | 写入性能 |

---

## 第八章：最佳实践

### 8.1 设计原则

```
NoSQL 设计原则
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. 数据建模                                                │
│     • 根据查询需求设计数据模型                             │
│     • 避免过多的关联操作                                   │
│     • 适当的数据冗余                                       │
│                                                             │
│  2. 主键设计                                                │
│     • 选择合适的主键类型                                   │
│     • 避免热点问题                                         │
│     • 考虑数据分布                                         │
│                                                             │
│  3. 索引策略                                                │
│     • 为常用查询字段建立索引                               │
│     • 避免过多索引影响写入性能                             │
│     • 定期分析和优化索引                                   │
│                                                             │
│  4. 容量规划                                                │
│     • 预估数据增长                                         │
│     • 规划分片和副本                                       │
│     • 监控资源使用                                         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 8.2 NoSQL 学习路径

```
NoSQL 学习路径
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  初级 (1-2个月)                                              │
│  ├── NoSQL 基础概念                                         │
│  ├── Redis 基础                                             │
│  ├── MongoDB 基础                                           │
│  └── 基本 CRUD 操作                                         │
│                                                             │
│  中级 (2-3个月)                                              │
│  ├── HBase 深入                                             │
│  ├── Redis 高级特性                                         │
│  ├── MongoDB 聚合与索引                                     │
│  ├── Cassandra 基础                                         │
│  └── Elasticsearch 搜索                                     │
│                                                             │
│  高级 (3-4个月)                                              │
│  ├── 集群部署与运维                                         │
│  ├── 性能优化                                               │
│  ├── 数据建模                                               │
│  └── 多数据库集成                                           │
│                                                             │
│  专家 (持续学习)                                             │
│  ├── 源码分析                                               │
│  ├── 大规模集群设计                                         │
│  ├── 企业级架构                                             │
│  └── NewSQL 与 HTAP                                         │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
