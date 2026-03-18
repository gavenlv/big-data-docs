# Java 编程 - 从零基础到专家

## 目录

- [第一章：Java 概述](#第一章java-概述)
- [第二章：环境搭建与基础语法](#第二章环境搭建与基础语法)
- [第三章：面向对象编程](#第三章面向对象编程)
- [第四章：集合框架](#第四章集合框架)
- [第五章：异常处理](#第五章异常处理)
- [第六章：IO 与 NIO](#第六章io-与-nio)
- [第七章：多线程编程](#第七章多线程编程)
- [第八章：JVM 原理](#第八章jvm-原理)
- [第九章：并发编程高级](#第九章并发编程高级)
- [第十章：性能调优](#第十章性能调优)
- [第十一章：大数据相关技术](#第十一章大数据相关技术)
- [第十二章：最佳实践与工程化](#第十二章最佳实践与工程化)

---

## 第一章：Java 概述

### 1.1 什么是 Java？

Java 是一种面向对象的编程语言，由 Sun Microsystems（现为 Oracle）于 1995 年发布。

```
Java 特点
┌─────────────────────────────────────────────────────────────┐
│                      Java 核心特点                           │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  1. 跨平台性 (Write Once, Run Anywhere)                      │
│     ├── JVM 屏蔽底层差异                                    │
│     ├── 字节码可在任何平台运行                               │
│     └── 一次编写，到处运行                                   │
│                                                             │
│  2. 面向对象                                                 │
│     ├── 封装、继承、多态                                    │
│     ├── 一切皆对象                                          │
│     └── 代码结构清晰                                        │
│                                                             │
│  3. 安全性                                                   │
│     ├── 无指针操作                                          │
│     ├── 字节码验证                                          │
│     └── 安全管理器                                          │
│                                                             │
│  4. 健壮性                                                   │
│     ├── 强类型检查                                          │
│     ├── 异常处理机制                                        │
│     └── 自动垃圾回收                                        │
│                                                             │
│  5. 高性能                                                   │
│     ├── JIT 即时编译                                        │
│     ├── 优化的 JVM                                          │
│     └── 多线程支持                                          │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.2 Java 解决什么问题？

| 领域 | 应用场景 | 主要框架/技术 |
|------|----------|---------------|
| **企业应用** | 后端服务、微服务 | Spring Boot, Spring Cloud |
| **大数据** | 分布式计算 | Hadoop, Spark, Flink |
| **Android** | 移动应用 | Android SDK |
| **Web应用** | 企业级系统 | Spring MVC, Struts |
| **嵌入式** | 物联网设备 | Java ME |

### 1.3 Java 版本选择

```
Java 版本历史
┌─────────────────────────────────────────────────────────────┐
│  版本      │  发布时间  │  重要特性              │  状态    │
├─────────────────────────────────────────────────────────────┤
│  Java 8    │  2014      │  Lambda, Stream API    │  LTS     │
│  Java 11   │  2018      │  HTTP Client, var      │  LTS     │
│  Java 17   │  2021      │  Sealed Classes        │  LTS     │
│  Java 21   │  2023      │  Virtual Threads       │  LTS     │
└─────────────────────────────────────────────────────────────┘

推荐版本：
├── 企业生产: Java 8 / Java 11 / Java 17
├── 新项目: Java 17 / Java 21
└── 大数据生态: Java 8 / Java 11
```

### 1.4 技术优缺点

**优点：**
- 跨平台，可移植性强
- 生态系统成熟，框架丰富
- 性能优秀（JIT编译）
- 多线程支持完善
- 企业级应用首选

**缺点：**
- 启动速度较慢
- 内存占用较高
- 语法相对繁琐
- 不适合底层开发

---

## 第二章：环境搭建与基础语法

### 2.1 环境搭建

```bash
# 安装 JDK
# 下载: https://adoptium.net/ (推荐 Temurin)

# 配置环境变量
# JAVA_HOME: JDK 安装目录
# PATH: 添加 %JAVA_HOME%\bin

# 验证安装
java -version
javac -version

# 编译运行
javac HelloWorld.java
java HelloWorld
```

### 2.2 基础语法

```java
// 单行注释
/* 多行注释 */
/** 文档注释 */

// 类定义
public class HelloWorld {
    // main 方法
    public static void main(String[] args) {
        System.out.println("Hello, World!");
    }
}

// 数据类型
// 基本类型
byte    b = 127;           // 1字节
short   s = 32767;         // 2字节
int     i = 2147483647;    // 4字节
long    l = 9223372036854775807L;  // 8字节
float   f = 3.14f;         // 4字节
double  d = 3.14159;       // 8字节
char    c = 'A';           // 2字节
boolean bool = true;       // 1位

// 引用类型
String str = "Hello";
Integer num = 100;

// 变量命名
// 字母、数字、下划线、$
// 不能以数字开头
// 区分大小写
// 驼峰命名法

// 运算符
// 算术运算符
+ - * / % ++ --

// 关系运算符
== != > < >= <=

// 逻辑运算符
&& || !

// 位运算符
& | ^ ~ << >> >>>

// 三元运算符
int max = a > b ? a : b;
```

### 2.3 流程控制

```java
// if-else
if (condition) {
    // code
} else if (condition2) {
    // code
} else {
    // code
}

// switch
switch (value) {
    case 1:
        // code
        break;
    case 2:
        // code
        break;
    default:
        // code
}

// for 循环
for (int i = 0; i < 10; i++) {
    System.out.println(i);
}

// 增强for循环
for (String item : list) {
    System.out.println(item);
}

// while 循环
while (condition) {
    // code
}

// do-while 循环
do {
    // code
} while (condition);

// break, continue
for (int i = 0; i < 10; i++) {
    if (i == 5) break;       // 跳出循环
    if (i == 3) continue;    // 跳过本次
    System.out.println(i);
}
```

---

## 第三章：面向对象编程

### 3.1 类与对象

```java
// 类定义
public class Person {
    // 成员变量（字段）
    private String name;
    private int age;
    
    // 静态变量
    public static int count = 0;
    
    // 构造方法
    public Person() {
        this("Unknown", 0);
    }
    
    public Person(String name, int age) {
        this.name = name;
        this.age = age;
        count++;
    }
    
    // 成员方法
    public String getName() {
        return name;
    }
    
    public void setName(String name) {
        this.name = name;
    }
    
    // 静态方法
    public static int getCount() {
        return count;
    }
    
    // toString 方法
    @Override
    public String toString() {
        return "Person{name='" + name + "', age=" + age + "}";
    }
}

// 创建对象
Person person = new Person("Alice", 25);
System.out.println(person.getName());
```

### 3.2 封装、继承、多态

```java
// 封装
public class BankAccount {
    private double balance;  // 私有变量
    
    public double getBalance() {
        return balance;
    }
    
    public void deposit(double amount) {
        if (amount > 0) {
            balance += amount;
        }
    }
}

// 继承
public class Animal {
    protected String name;
    
    public Animal(String name) {
        this.name = name;
    }
    
    public void speak() {
        System.out.println(name + " makes a sound");
    }
}

public class Dog extends Animal {
    private String breed;
    
    public Dog(String name, String breed) {
        super(name);  // 调用父类构造方法
        this.breed = breed;
    }
    
    @Override
    public void speak() {
        System.out.println(name + " barks");
    }
}

// 多态
Animal animal = new Dog("Buddy", "Golden Retriever");
animal.speak();  // 输出: Buddy barks

// 类型检查
if (animal instanceof Dog) {
    Dog dog = (Dog) animal;  // 向下转型
}
```

### 3.3 抽象类与接口

```java
// 抽象类
public abstract class Shape {
    protected String color;
    
    public Shape(String color) {
        this.color = color;
    }
    
    // 抽象方法
    public abstract double getArea();
    
    // 具体方法
    public String getColor() {
        return color;
    }
}

public class Circle extends Shape {
    private double radius;
    
    public Circle(String color, double radius) {
        super(color);
        this.radius = radius;
    }
    
    @Override
    public double getArea() {
        return Math.PI * radius * radius;
    }
}

// 接口
public interface Drawable {
    void draw();
    
    // 默认方法 (Java 8+)
    default void printInfo() {
        System.out.println("Drawable object");
    }
    
    // 静态方法 (Java 8+)
    static void staticMethod() {
        System.out.println("Static method");
    }
}

public class Rectangle extends Shape implements Drawable {
    private double width, height;
    
    @Override
    public void draw() {
        System.out.println("Drawing rectangle");
    }
}

// 多接口实现
public class SmartPhone implements Phone, Camera, GPS {
    // 实现所有接口方法
}
```

### 3.4 内部类

```java
// 成员内部类
public class Outer {
    private int x = 10;
    
    class Inner {
        public void print() {
            System.out.println(x);  // 访问外部类成员
        }
    }
}

// 静态内部类
public class Outer {
    private static int x = 10;
    
    static class StaticInner {
        public void print() {
            System.out.println(x);
        }
    }
}

// 局部内部类
public void method() {
    class LocalClass {
        public void print() {
            System.out.println("Local class");
        }
    }
    new LocalClass().print();
}

// 匿名内部类
Runnable runnable = new Runnable() {
    @Override
    public void run() {
        System.out.println("Running");
    }
};

// Lambda 表达式 (Java 8+)
Runnable runnable = () -> System.out.println("Running");
```

---

## 第四章：集合框架

### 4.1 集合框架概览

```
Java 集合框架
┌─────────────────────────────────────────────────────────────┐
│                      Iterable<E>                             │
│                          │                                   │
│          ┌───────────────┼───────────────┐                  │
│          ▼               ▼               ▼                  │
│      Collection<E>    Map<K,V>      其他                   │
│          │                                           │      │
│    ┌─────┼─────┐                                     │      │
│    ▼     ▼     ▼                                     │      │
│  List   Set  Queue                               Arrays    │
│    │     │     │                                  Collections│
│    ▼     ▼     ▼                                            │
│ ArrayList  HashSet  PriorityQueue                          │
│ LinkedList TreeSet  LinkedList                             │
│ Vector     LinkedHashSet ArrayDeque                        │
│ Stack                                                     │
│                                                            │
│ Map: HashMap, LinkedHashMap, TreeMap, ConcurrentHashMap    │
└─────────────────────────────────────────────────────────────┘
```

### 4.2 List 接口

```java
import java.util.*;

// ArrayList - 动态数组
List<String> arrayList = new ArrayList<>();
arrayList.add("A");
arrayList.add("B");
arrayList.add(1, "C");         // 插入
arrayList.get(0);              // 获取
arrayList.set(0, "D");         // 修改
arrayList.remove(0);           // 删除
arrayList.contains("A");       // 包含
arrayList.size();              // 大小
arrayList.isEmpty();           // 是否为空
arrayList.clear();             // 清空

// LinkedList - 双向链表
LinkedList<String> linkedList = new LinkedList<>();
linkedList.addFirst("First");  // 头部添加
linkedList.addLast("Last");    // 尾部添加
linkedList.getFirst();         // 获取头部
linkedList.getLast();          // 获取尾部
linkedList.removeFirst();      // 删除头部
linkedList.removeLast();       // 删除尾部

// Vector - 线程安全的动态数组（已过时）
Vector<String> vector = new Vector<>();

// 遍历方式
// 1. for 循环
for (int i = 0; i < list.size(); i++) {
    System.out.println(list.get(i));
}

// 2. 增强 for 循环
for (String item : list) {
    System.out.println(item);
}

// 3. Iterator
Iterator<String> iterator = list.iterator();
while (iterator.hasNext()) {
    System.out.println(iterator.next());
}

// 4. forEach + Lambda
list.forEach(item -> System.out.println(item));
list.forEach(System.out::println);
```

### 4.3 Set 接口

```java
// HashSet - 哈希表实现
Set<String> hashSet = new HashSet<>();
hashSet.add("A");
hashSet.add("B");
hashSet.add("A");              // 重复元素不添加
hashSet.contains("A");         // true
hashSet.remove("A");

// LinkedHashSet - 保持插入顺序
Set<String> linkedHashSet = new LinkedHashSet<>();

// TreeSet - 红黑树实现，有序
Set<String> treeSet = new TreeSet<>();
treeSet.add("C");
treeSet.add("A");
treeSet.add("B");
// 遍历顺序: A, B, C

// TreeSet 导航方法
TreeSet<Integer> set = new TreeSet<>();
set.add(1); set.add(3); set.add(5);
set.first();                   // 1
set.last();                    // 5
set.lower(3);                  // 1
set.higher(3);                 // 5
set.floor(4);                  // 3
set.ceiling(4);                // 5
```

### 4.4 Map 接口

```java
// HashMap - 哈希表实现
Map<String, Integer> hashMap = new HashMap<>();
hashMap.put("A", 1);
hashMap.put("B", 2);
hashMap.get("A");              // 1
hashMap.getOrDefault("C", 0);  // 0
hashMap.containsKey("A");      // true
hashMap.containsValue(1);      // true
hashMap.remove("A");
hashMap.keySet();              // 所有键
hashMap.values();              // 所有值
hashMap.entrySet();            // 所有键值对

// LinkedHashMap - 保持插入顺序
Map<String, Integer> linkedHashMap = new LinkedHashMap<>();

// TreeMap - 红黑树实现，有序
Map<String, Integer> treeMap = new TreeMap<>();

// ConcurrentHashMap - 线程安全
Map<String, Integer> concurrentMap = new ConcurrentHashMap<>();

// 遍历方式
// 1. 遍历键
for (String key : map.keySet()) {
    System.out.println(key + ": " + map.get(key));
}

// 2. 遍历键值对
for (Map.Entry<String, Integer> entry : map.entrySet()) {
    System.out.println(entry.getKey() + ": " + entry.getValue());
}

// 3. forEach
map.forEach((k, v) -> System.out.println(k + ": " + v));
```

### 4.5 集合工具类

```java
import java.util.Collections;
import java.util.Arrays;

// Collections 工具类
List<Integer> list = new ArrayList<>(Arrays.asList(3, 1, 4, 1, 5));

Collections.sort(list);                    // 排序
Collections.reverse(list);                 // 反转
Collections.shuffle(list);                 // 随机打乱
Collections.max(list);                     // 最大值
Collections.min(list);                     // 最小值
Collections.frequency(list, 1);            // 出现次数
Collections.binarySearch(list, 3);         // 二分查找
Collections.synchronizedList(list);        // 线程安全

// 不可变集合
List<String> immutable = Collections.unmodifiableList(list);

// Arrays 工具类
int[] arr = {3, 1, 4, 1, 5};
Arrays.sort(arr);                          // 排序
Arrays.binarySearch(arr, 3);               // 二分查找
Arrays.fill(arr, 0);                       // 填充
Arrays.equals(arr1, arr2);                 // 比较
Arrays.toString(arr);                      // 字符串表示
Arrays.asList(1, 2, 3);                    // 转为List
```

---

## 第五章：异常处理

### 5.1 异常体系

```
Java 异常体系
┌─────────────────────────────────────────────────────────────┐
│                      Throwable                               │
│                    /         \                               │
│               Error          Exception                       │
│              /    \         /       \                        │
│     VirtualMachineError  RuntimeException  IOException       │
│     OutOfMemoryError    NullPointerException  FileNotFoundException
│     StackOverflowError  ArrayIndexOutOfBoundsException      │
│                          IllegalArgumentException            │
│                                                             │
│  Error: 系统级错误，无法处理                                  │
│  Exception: 可处理的异常                                     │
│    ├── Checked Exception: 编译时检查                        │
│    └── Unchecked Exception: 运行时异常                      │
└─────────────────────────────────────────────────────────────┘
```

### 5.2 异常处理语法

```java
// try-catch
try {
    int result = 10 / 0;
} catch (ArithmeticException e) {
    System.out.println("除零错误: " + e.getMessage());
}

// 多重捕获
try {
    // 可能抛出多种异常的代码
} catch (IOException e) {
    // 处理IO异常
} catch (SQLException e) {
    // 处理SQL异常
}

// Java 7+ 多异常捕获
try {
    // code
} catch (IOException | SQLException e) {
    System.out.println(e.getMessage());
}

// try-catch-finally
try {
    // code
} catch (Exception e) {
    // 处理异常
} finally {
    // 始终执行（清理资源）
}

// try-with-resources (Java 7+)
try (FileReader reader = new FileReader("file.txt")) {
    // 使用资源
} catch (IOException e) {
    // 处理异常
}  // 自动关闭资源
```

### 5.3 自定义异常

```java
// 自定义受检异常
public class BusinessException extends Exception {
    private int errorCode;
    
    public BusinessException(String message) {
        super(message);
    }
    
    public BusinessException(String message, int errorCode) {
        super(message);
        this.errorCode = errorCode;
    }
    
    public int getErrorCode() {
        return errorCode;
    }
}

// 自定义运行时异常
public class ValidationException extends RuntimeException {
    public ValidationException(String message) {
        super(message);
    }
}

// 使用自定义异常
public void validate(int age) throws BusinessException {
    if (age < 0) {
        throw new BusinessException("年龄不能为负数", 400);
    }
}
```

---

## 第六章：IO 与 NIO

### 6.1 传统 IO

```java
import java.io.*;

// 文件读取
// 方式1: FileInputStream
try (FileInputStream fis = new FileInputStream("file.txt")) {
    int data;
    while ((data = fis.read()) != -1) {
        System.out.print((char) data);
    }
}

// 方式2: BufferedReader
try (BufferedReader reader = new BufferedReader(new FileReader("file.txt"))) {
    String line;
    while ((line = reader.readLine()) != null) {
        System.out.println(line);
    }
}

// 文件写入
try (BufferedWriter writer = new BufferedWriter(new FileWriter("output.txt"))) {
    writer.write("Hello, World!");
    writer.newLine();
}

// 复制文件
try (FileInputStream fis = new FileInputStream("source.txt");
     FileOutputStream fos = new FileOutputStream("dest.txt")) {
    byte[] buffer = new byte[1024];
    int length;
    while ((length = fis.read(buffer)) > 0) {
        fos.write(buffer, 0, length);
    }
}

// 序列化
public class User implements Serializable {
    private static final long serialVersionUID = 1L;
    private String name;
    private int age;
    // getters, setters
}

// 序列化到文件
try (ObjectOutputStream oos = new ObjectOutputStream(new FileOutputStream("user.dat"))) {
    oos.writeObject(user);
}

// 反序列化
try (ObjectInputStream ois = new ObjectInputStream(new FileInputStream("user.dat"))) {
    User user = (User) ois.readObject();
}
```

### 6.2 NIO (New IO)

```java
import java.nio.*;
import java.nio.channels.*;
import java.nio.file.*;

// Path 和 Files
Path path = Paths.get("file.txt");
Files.exists(path);
Files.createFile(path);
Files.createDirectory(Paths.get("dir"));
Files.copy(source, target, StandardCopyOption.REPLACE_EXISTING);
Files.delete(path);
Files.readAllLines(path);
Files.write(path, "Hello".getBytes());

// 文件读取
List<String> lines = Files.readAllLines(Paths.get("file.txt"));
String content = new String(Files.readAllBytes(Paths.get("file.txt")));

// 文件写入
Files.write(Paths.get("output.txt"), "Hello".getBytes());
Files.write(Paths.get("output.txt"), lines, StandardOpenOption.APPEND);

// Buffer
ByteBuffer buffer = ByteBuffer.allocate(1024);
buffer.put("Hello".getBytes());
buffer.flip();  // 切换到读模式
while (buffer.hasRemaining()) {
    System.out.print((char) buffer.get());
}
buffer.clear();  // 清空缓冲区

// Channel
try (FileChannel channel = FileChannel.open(Paths.get("file.txt"), 
        StandardOpenOption.READ)) {
    ByteBuffer buffer = ByteBuffer.allocate(1024);
    while (channel.read(buffer) > 0) {
        buffer.flip();
        // 处理数据
        buffer.clear();
    }
}

// 文件复制
try (FileChannel sourceChannel = FileChannel.open(Paths.get("source.txt"), 
            StandardOpenOption.READ);
     FileChannel destChannel = FileChannel.open(Paths.get("dest.txt"), 
            StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
    destChannel.transferFrom(sourceChannel, 0, sourceChannel.size());
}
```

---

## 第七章：多线程编程

### 7.1 线程基础

```java
// 创建线程方式1: 继承 Thread
class MyThread extends Thread {
    @Override
    public void run() {
        System.out.println("Thread running: " + Thread.currentThread().getName());
    }
}
new MyThread().start();

// 创建线程方式2: 实现 Runnable
class MyRunnable implements Runnable {
    @Override
    public void run() {
        System.out.println("Runnable running");
    }
}
new Thread(new MyRunnable()).start();

// 创建线程方式3: Lambda
new Thread(() -> System.out.println("Lambda thread")).start();

// 创建线程方式4: 实现 Callable (有返回值)
class MyCallable implements Callable<Integer> {
    @Override
    public Integer call() throws Exception {
        return 42;
    }
}
FutureTask<Integer> task = new FutureTask<>(new MyCallable());
new Thread(task).start();
Integer result = task.get();

// 线程常用方法
Thread.sleep(1000);           // 休眠1秒
Thread.yield();               // 让出CPU
thread.join();                // 等待线程结束
thread.interrupt();           // 中断线程
Thread.currentThread();       // 获取当前线程
thread.setPriority(Thread.MAX_PRIORITY);  // 设置优先级
thread.setDaemon(true);       // 设置为守护线程
```

### 7.2 线程同步

```java
// synchronized 关键字
public class Counter {
    private int count = 0;
    
    // 同步方法
    public synchronized void increment() {
        count++;
    }
    
    // 同步代码块
    public void decrement() {
        synchronized (this) {
            count--;
        }
    }
    
    // 静态同步方法
    public static synchronized void staticMethod() {
        // 锁的是 Class 对象
    }
}

// ReentrantLock
import java.util.concurrent.locks.*;

public class Counter {
    private final ReentrantLock lock = new ReentrantLock();
    private int count = 0;
    
    public void increment() {
        lock.lock();
        try {
            count++;
        } finally {
            lock.unlock();
        }
    }
}

// ReadWriteLock
public class Cache {
    private final ReadWriteLock rwLock = new ReentrantReadWriteLock();
    private Map<String, Object> map = new HashMap<>();
    
    public Object get(String key) {
        rwLock.readLock().lock();
        try {
            return map.get(key);
        } finally {
            rwLock.readLock().unlock();
        }
    }
    
    public void put(String key, Object value) {
        rwLock.writeLock().lock();
        try {
            map.put(key, value);
        } finally {
            rwLock.writeLock().unlock();
        }
    }
}
```

### 7.3 线程通信

```java
// wait/notify
public class ProducerConsumer {
    private final Object lock = new Object();
    private Queue<Integer> queue = new LinkedList<>();
    private int capacity = 10;
    
    public void produce() throws InterruptedException {
        synchronized (lock) {
            while (queue.size() == capacity) {
                lock.wait();  // 队列满，等待
            }
            queue.add(1);
            lock.notifyAll();  // 通知消费者
        }
    }
    
    public void consume() throws InterruptedException {
        synchronized (lock) {
            while (queue.isEmpty()) {
                lock.wait();  // 队列空，等待
            }
            queue.poll();
            lock.notifyAll();  // 通知生产者
        }
    }
}

// Condition
public class BoundedBuffer {
    private final Lock lock = new ReentrantLock();
    private final Condition notFull = lock.newCondition();
    private final Condition notEmpty = lock.newCondition();
    private Object[] items = new Object[10];
    private int putptr, takeptr, count;
    
    public void put(Object x) throws InterruptedException {
        lock.lock();
        try {
            while (count == items.length) {
                notFull.await();
            }
            items[putptr] = x;
            if (++putptr == items.length) putptr = 0;
            count++;
            notEmpty.signal();
        } finally {
            lock.unlock();
        }
    }
}
```

---

## 第八章：JVM 原理

### 8.1 JVM 架构

```
JVM 架构
┌─────────────────────────────────────────────────────────────┐
│                      类加载器                                │
│  Bootstrap -> Extension -> Application -> Custom            │
├─────────────────────────────────────────────────────────────┤
│                      运行时数据区                            │
│  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐           │
│  │  方法区     │ │   堆        │ │  虚拟机栈   │           │
│  │ (Metaspace) │ │  (Heap)     │ │ (Stack)     │           │
│  └─────────────┘ └─────────────┘ └─────────────┘           │
│  ┌─────────────┐ ┌─────────────┐                           │
│  │ 本地方法栈  │ │  程序计数器 │                           │
│  └─────────────┘ └─────────────┘                           │
├─────────────────────────────────────────────────────────────┤
│                      执行引擎                                │
│  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐           │
│  │ 解释器      │ │ JIT编译器   │ │ 垃圾回收器  │           │
│  └─────────────┘ └─────────────┘ └─────────────┘           │
├─────────────────────────────────────────────────────────────┤
│                      本地库接口                              │
│                      JNI                                     │
├─────────────────────────────────────────────────────────────┤
│                      本地方法库                              │
└─────────────────────────────────────────────────────────────┘
```

### 8.2 内存模型

```
JVM 内存结构
┌─────────────────────────────────────────────────────────────┐
│                      堆 (Heap)                               │
│  ┌───────────────────────────────────────────────────────┐ │
│  │                    Young Generation                    │ │
│  │  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐      │ │
│  │  │    Eden     │ │ Survivor 0  │ │ Survivor 1  │      │ │
│  │  └─────────────┘ └─────────────┘ └─────────────┘      │ │
│  └───────────────────────────────────────────────────────┘ │
│  ┌───────────────────────────────────────────────────────┐ │
│  │                  Old Generation                        │ │
│  └───────────────────────────────────────────────────────┘ │
├─────────────────────────────────────────────────────────────┤
│                      方法区 (Metaspace)                      │
│  类信息、常量、静态变量                                       │
├─────────────────────────────────────────────────────────────┤
│                      虚拟机栈                                │
│  ┌───────────────────────────────────────────────────────┐ │
│  │  栈帧: 局部变量表 | 操作数栈 | 动态链接 | 返回地址     │ │
│  └───────────────────────────────────────────────────────┘ │
├─────────────────────────────────────────────────────────────┤
│                      程序计数器                              │
│  当前执行的字节码行号                                        │
└─────────────────────────────────────────────────────────────┘
```

### 8.3 垃圾回收

```
垃圾回收算法
┌─────────────────────────────────────────────────────────────┐
│  1. 标记-清除 (Mark-Sweep)                                   │
│     标记存活对象，清除未标记对象                              │
│     缺点: 内存碎片                                          │
│                                                             │
│  2. 复制算法 (Copying)                                       │
│     将存活对象复制到另一块区域                                │
│     优点: 无碎片；缺点: 内存利用率低                         │
│                                                             │
│  3. 标记-整理 (Mark-Compact)                                 │
│     标记存活对象，整理到一端                                  │
│     优点: 无碎片                                            │
│                                                             │
│  4. 分代收集                                                 │
│     Young: 复制算法                                          │
│     Old: 标记-清除/标记-整理                                 │
└─────────────────────────────────────────────────────────────┘

垃圾回收器
┌─────────────────────────────────────────────────────────────┐
│  Serial: 单线程，适合客户端                                  │
│  Parallel: 多线程，吞吐量优先                                │
│  CMS: 并发标记清除，低延迟                                   │
│  G1: 分区收集，可预测停顿                                    │
│  ZGC: 低延迟，大内存                                        │
└─────────────────────────────────────────────────────────────┘
```

---

## 第九章：并发编程高级

### 9.1 线程池

```java
import java.util.concurrent.*;

// 创建线程池
// 方式1: ThreadPoolExecutor
ThreadPoolExecutor executor = new ThreadPoolExecutor(
    5,                          // 核心线程数
    10,                         // 最大线程数
    60L,                        // 空闲线程存活时间
    TimeUnit.SECONDS,
    new LinkedBlockingQueue<>(100),  // 工作队列
    Executors.defaultThreadFactory(),
    new ThreadPoolExecutor.CallerRunsPolicy()  // 拒绝策略
);

// 方式2: Executors 工厂方法（不推荐生产使用）
ExecutorService fixedPool = Executors.newFixedThreadPool(5);
ExecutorService cachedPool = Executors.newCachedThreadPool();
ScheduledExecutorService scheduledPool = Executors.newScheduledThreadPool(5);

// 提交任务
executor.execute(() -> System.out.println("Task"));  // 无返回值
Future<Integer> future = executor.submit(() -> 42);  // 有返回值
Integer result = future.get();

// 关闭线程池
executor.shutdown();          // 平滑关闭
executor.shutdownNow();       // 立即关闭
executor.awaitTermination(60, TimeUnit.SECONDS);

// CompletableFuture (Java 8+)
CompletableFuture<String> future1 = CompletableFuture.supplyAsync(() -> "Hello");
CompletableFuture<String> future2 = CompletableFuture.supplyAsync(() -> "World");

// 组合
CompletableFuture<String> combined = future1
    .thenCombine(future2, (s1, s2) -> s1 + " " + s2);

// 异步链式调用
CompletableFuture.supplyAsync(() -> "Hello")
    .thenApplyAsync(s -> s + " World")
    .thenAccept(System.out::println);

// 异常处理
CompletableFuture.supplyAsync(() -> {
    if (true) throw new RuntimeException("Error");
    return "Success";
}).exceptionally(e -> "Error: " + e.getMessage());
```

### 9.2 并发容器

```java
// ConcurrentHashMap
ConcurrentHashMap<String, Integer> map = new ConcurrentHashMap<>();
map.put("A", 1);
map.putIfAbsent("B", 2);      // 不存在才放入
map.compute("A", (k, v) -> v == null ? 1 : v + 1);

// CopyOnWriteArrayList
CopyOnWriteArrayList<String> list = new CopyOnWriteArrayList<>();
list.add("A");                // 写时复制

// BlockingQueue
BlockingQueue<String> queue = new ArrayBlockingQueue<>(10);
queue.put("item");            // 阻塞放入
String item = queue.take();   // 阻塞获取

// ConcurrentLinkedQueue
ConcurrentLinkedQueue<String> linkedQueue = new ConcurrentLinkedQueue<>();
linkedQueue.offer("A");       // 非阻塞放入
String item = linkedQueue.poll();  // 非阻塞获取

// DelayQueue
class DelayedTask implements Delayed {
    private long startTime;
    
    public DelayedTask(long delay) {
        this.startTime = System.currentTimeMillis() + delay;
    }
    
    @Override
    public long getDelay(TimeUnit unit) {
        return unit.convert(startTime - System.currentTimeMillis(), 
                           TimeUnit.MILLISECONDS);
    }
    
    @Override
    public int compareTo(Delayed o) {
        return Long.compare(this.startTime, ((DelayedTask) o).startTime);
    }
}
```

### 9.3 原子类

```java
import java.util.concurrent.atomic.*;

// AtomicInteger
AtomicInteger atomicInt = new AtomicInteger(0);
atomicInt.incrementAndGet();   // 原子自增
atomicInt.compareAndSet(0, 1); // CAS 操作

// AtomicReference
AtomicReference<String> ref = new AtomicReference<>("initial");
ref.compareAndSet("initial", "new");

// LongAdder (高并发计数)
LongAdder adder = new LongAdder();
adder.increment();
adder.add(10);
long sum = adder.sum();

// AtomicStampedReference (解决ABA问题)
AtomicStampedReference<Integer> stampedRef = 
    new AtomicStampedReference<>(1, 0);
int[] stamp = new int[1];
Integer value = stampedRef.get(stamp);
stampedRef.compareAndSet(value, 2, stamp[0], stamp[0] + 1);
```

---

## 第十章：性能调优

### 10.1 JVM 参数调优

```bash
# 堆内存设置
-Xms2g                        # 初始堆大小
-Xmx4g                        # 最大堆大小
-Xmn1g                        # 年轻代大小
-XX:MetaspaceSize=256m        # 元空间初始大小
-XX:MaxMetaspaceSize=512m     # 元空间最大大小

# 垃圾回收器选择
-XX:+UseG1GC                  # 使用 G1
-XX:+UseZGC                   # 使用 ZGC (Java 15+)
-XX:+UseParallelGC            # 使用 Parallel

# GC 日志
-Xlog:gc*:file=gc.log         # Java 9+
-XX:+PrintGCDetails           # Java 8
-XX:+PrintGCDateStamps

# OOM 时生成堆转储
-XX:+HeapDumpOnOutOfMemoryError
-XX:HeapDumpPath=dump.hprof
```

### 10.2 性能分析工具

```bash
# jstat - JVM 统计
jstat -gc <pid> 1000          # 每秒打印GC情况

# jmap - 内存映射
jmap -heap <pid>              # 堆内存信息
jmap -histo <pid>             # 对象统计
jmap -dump:format=b,file=dump.hprof <pid>  # 堆转储

# jstack - 线程堆栈
jstack <pid>                  # 打印线程堆栈

# jconsole - 图形化监控
jconsole

# VisualVM
jvisualvm

# Java Flight Recorder (JFR)
java -XX:StartFlightRecording=duration=60s,filename=recording.jfr MyApp
```

### 10.3 代码优化

```java
// 1. 字符串优化
// 慢
String s = "";
for (int i = 0; i < 1000; i++) {
    s += i;
}

// 快
StringBuilder sb = new StringBuilder();
for (int i = 0; i < 1000; i++) {
    sb.append(i);
}
String s = sb.toString();

// 2. 集合优化
// 指定初始容量
List<String> list = new ArrayList<>(1000);
Map<String, String> map = new HashMap<>(64);

// 3. 对象池
// 使用对象池减少对象创建
private static final ObjectPool<MyObject> pool = new GenericObjectPool<>(
    new BasePooledObjectFactory<MyObject>() {
        @Override
        public MyObject create() {
            return new MyObject();
        }
    }
);

// 4. 延迟加载
public class LazyHolder {
    private static class Holder {
        static final LazyHolder INSTANCE = new LazyHolder();
    }
    
    public static LazyHolder getInstance() {
        return Holder.INSTANCE;
    }
}
```

---

## 第十一章：大数据相关技术

### 11.1 Hadoop 生态 Java API

```java
// HDFS 操作
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;

Configuration conf = new Configuration();
conf.set("fs.defaultFS", "hdfs://namenode:8020");
FileSystem fs = FileSystem.get(conf);

// 创建目录
fs.mkdirs(new Path("/user/test"));

// 上传文件
fs.copyFromLocalFile(new Path("local.txt"), new Path("/user/test/remote.txt"));

// 下载文件
fs.copyToLocalFile(new Path("/user/test/remote.txt"), new Path("local.txt"));

// 列出文件
FileStatus[] statuses = fs.listStatus(new Path("/user/test"));

// 读取文件
FSDataInputStream in = fs.open(new Path("/user/test/file.txt"));
BufferedReader reader = new BufferedReader(new InputStreamReader(in));

// 写入文件
FSDataOutputStream out = fs.create(new Path("/user/test/output.txt"));
out.write("Hello HDFS".getBytes());
```

### 11.2 Spark Java API

```java
import org.apache.spark.api.java.*;
import org.apache.spark.sql.*;

// 创建 SparkSession
SparkSession spark = SparkSession.builder()
    .appName("JavaSparkExample")
    .master("local[*]")
    .getOrCreate();

// 创建 DataFrame
Dataset<Row> df = spark.read().json("data.json");

// DataFrame 操作
df.select("name", "age")
  .filter(functions.col("age").gt(25))
  .groupBy("name")
  .count()
  .show();

// SQL 查询
df.createOrReplaceTempView("people");
Dataset<Row> result = spark.sql("SELECT name, age FROM people WHERE age > 25");

// RDD 操作
JavaRDD<String> rdd = spark.sparkContext()
    .textFile("input.txt", 1)
    .toJavaRDD();

JavaRDD<String> words = rdd.flatMap(s -> Arrays.asList(s.split(" ")).iterator());
JavaPairRDD<String, Integer> counts = words
    .mapToPair(word -> new Tuple2<>(word, 1))
    .reduceByKey((a, b) -> a + b);
```

---

## 第十二章：最佳实践与工程化

### 12.1 代码规范

```java
// 命名规范
// 类名: 大驼峰
public class UserService {}

// 方法名/变量名: 小驼峰
public void calculateTotal() {}
private int totalCount;

// 常量: 全大写+下划线
public static final int MAX_SIZE = 100;

// 包名: 全小写
package com.example.project;

// 使用 Optional 避免 NPE
public Optional<User> findUser(Long id) {
    return Optional.ofNullable(userRepository.findById(id));
}

Optional<User> user = findUser(1L);
String name = user.map(User::getName).orElse("Unknown");

// 使用 try-with-resources
try (Connection conn = dataSource.getConnection();
     PreparedStatement stmt = conn.prepareStatement(sql)) {
    // 使用资源
}

// 使用 Builder 模式
User user = User.builder()
    .name("Alice")
    .age(25)
    .email("alice@example.com")
    .build();
```

### 12.2 单元测试

```java
import org.junit.jupiter.api.*;
import static org.junit.jupiter.api.Assertions.*;

class CalculatorTest {
    private Calculator calculator;
    
    @BeforeEach
    void setUp() {
        calculator = new Calculator();
    }
    
    @Test
    void testAdd() {
        assertEquals(5, calculator.add(2, 3));
    }
    
    @Test
    void testDivide() {
        assertThrows(ArithmeticException.class, () -> {
            calculator.divide(1, 0);
        });
    }
    
    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 4, 5})
    void testIsPositive(int number) {
        assertTrue(calculator.isPositive(number));
    }
}
```

### 12.3 项目结构

```
project/
├── src/
│   ├── main/
│   │   ├── java/
│   │   │   └── com/example/
│   │   │       ├── controller/
│   │   │       ├── service/
│   │   │       ├── repository/
│   │   │       ├── model/
│   │   │       └── Application.java
│   │   └── resources/
│   │       ├── application.yml
│   │       └── logback.xml
│   └── test/
│       └── java/
├── pom.xml
└── README.md
```

---

## 学习路径总结

```
Java 学习路径
┌─────────────────────────────────────────────────────────────┐
│  初级 (1-2个月)                                              │
│  ├── 基础语法与数据类型                                      │
│  ├── 面向对象基础                                            │
│  ├── 集合框架                                                │
│  └── 异常处理                                                │
├─────────────────────────────────────────────────────────────┤
│  中级 (2-3个月)                                              │
│  ├── IO/NIO                                                  │
│  ├── 多线程基础                                              │
│  ├── 泛型与注解                                              │
│  └── 常用框架                                                │
├─────────────────────────────────────────────────────────────┤
│  高级 (3-6个月)                                              │
│  ├── JVM 原理                                                │
│  ├── 并发编程                                                │
│  ├── 性能调优                                                │
│  └── 设计模式                                                │
├─────────────────────────────────────────────────────────────┤
│  专家 (持续学习)                                             │
│  ├── JVM 调优                                                │
│  ├── 分布式系统                                              │
│  ├── 大数据技术                                              │
│  └── 架构设计                                                │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
