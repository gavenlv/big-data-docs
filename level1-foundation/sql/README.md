# SQL 基础 - 从零基础到专家

## 目录

- [第一章：SQL 概述](#第一章sql-概述)
- [第二章：环境搭建与数据库基础](#第二章环境搭建与数据库基础)
- [第三章：数据定义语言（DDL）](#第三章数据定义语言ddl)
- [第四章：数据操作语言（DML）](#第四章数据操作语言dml)
- [第五章：查询详解](#第五章查询详解)
- [第六章：函数与表达式](#第六章函数与表达式)
- [第七章：多表查询](#第七章多表查询)
- [第八章：子查询](#第八章子查询)
- [第九章：索引与性能优化](#第九章索引与性能优化)
- [第十章：事务与并发控制](#第十章事务与并发控制)
- [第十一章：视图与存储过程](#第十一章视图与存储过程)
- [第十二章：SQL 最佳实践与工程化](#第十二章sql-最佳实践与工程化)

---

## 第一章：SQL 概述

### 1.1 什么是 SQL？

SQL（Structured Query Language，结构化查询语言）是一种用于管理和操作关系型数据库的标准计算机语言。

```
SQL 作用
┌─────────────────────────────────────────────────────────────┐
│                      SQL 核心功能                            │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐        │
│  │   数据查询   │  │   数据定义   │  │   数据操作   │        │
│  │  (SELECT)   │  │   (DDL)     │  │   (DML)     │        │
│  └─────────────┘  └─────────────┘  └─────────────┘        │
│                                                             │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐        │
│  │   事务控制   │  │   权限管理   │  │   完整性     │        │
│  │  (TCL)     │  │   (DCL)     │  │   约束      │        │
│  └─────────────┘  └─────────────┘  └─────────────┘        │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.2 关系型数据库概述

关系型数据库以表格的形式组织数据，表之间通过关系（外键）相互关联。

```
关系型数据库核心概念
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│   表（Table）     →     行（Row）     →     记录           │
│                    →     列（Column）  →     字段           │
│                                                             │
│   主键（Primary Key）     唯一标识每行数据                   │
│   外键（Foreign Key）     建立表与表之间的关联               │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.3 主流关系型数据库

| 数据库 | 特点 | 适用场景 |
|--------|------|----------|
| MySQL | 开源、免费、社区活跃 | Web应用、中小企业 |
| PostgreSQL | 功能丰富、扩展性强 | 企业级应用、数据分析 |
| Oracle | 商业级、高可靠性 | 金融、电信大型系统 |
| SQL Server | 微软生态、集成度高 | Windows企业环境 |
| SQLite | 轻量级、嵌入式 | 移动应用、嵌入式设备 |

### 1.4 SQL 语言分类

```
SQL 语言分类
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌─────────────────────────────────────────────────────┐  │
│  │                   DDL (数据定义语言)                  │  │
│  │  CREATE、ALTER、DROP、TRUNCATE、RENAME              │  │
│  └─────────────────────────────────────────────────────┘  │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐  │
│  │                   DML (数据操作语言)                  │  │
│  │  SELECT、INSERT、UPDATE、DELETE                      │  │
│  └─────────────────────────────────────────────────────┘  │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐  │
│  │                   TCL (事务控制语言)                  │  │
│  │  COMMIT、ROLLBACK、SAVEPOINT                        │  │
│  └─────────────────────────────────────────────────────┘  │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐  │
│  │                   DCL (数据控制语言)                  │  │
│  │  GRANT、REVOKE                                      │  │
│  └─────────────────────────────────────────────────────┘  │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第二章：环境搭建与数据库基础

### 2.1 MySQL 安装与配置

**Windows 安装：**

```powershell
# 使用 Chocolatey 安装
choco install mysql

# 或下载 MySQL Installer 进行安装
# https://dev.mysql.com/downloads/installer/
```

**Linux 安装：**

```bash
# Ubuntu/Debian
sudo apt update
sudo apt install mysql-server

# CentOS/RHEL
sudo yum install mysql-server

# 启动服务
sudo systemctl start mysqld
sudo systemctl enable mysqld
```

**初始化配置：**

```bash
# 安全初始化
mysql_secure_installation

# 登录 MySQL
mysql -u root -p
```

### 2.2 PostgreSQL 安装

```bash
# Ubuntu
sudo apt install postgresql postgresql-contrib

# 启动服务
sudo systemctl start postgresql
sudo systemctl enable postgresql

# 切换到 postgres 用户
sudo -u postgres psql
```

### 2.3 数据库基本操作

```sql
-- 查看所有数据库
SHOW DATABASES;

-- 创建数据库
CREATE DATABASE mydb;

-- 使用数据库
USE mydb;

-- 删除数据库
DROP DATABASE mydb;

-- 查看当前数据库
SELECT DATABASE();
```

### 2.4 表的基本概念

```
表结构示例：员工表 (employees)
┌─────────────────────────────────────────────────────────────────┐
│                     employees 表                                 │
├──────────┬──────────┬──────────┬──────────┬────────────────────┤
│ emp_id   │ emp_name │ dept_id  │ salary   │ hire_date         │
│ (主键)   │          │ (外键)   │          │                    │
├──────────┼──────────┼──────────┼──────────┼────────────────────┤
│ 1        │ 张三     │ 101      │ 8000     │ 2020-01-15         │
│ 2        │ 李四     │ 102      │ 9000     │ 2019-03-20         │
│ 3        │ 王五     │ 101      │ 7500     │ 2021-06-10         │
└──────────┴──────────┴──────────┴──────────┴────────────────────┘
```

### 2.5 数据类型

```sql
-- 数值类型
INT              -- 整数 (-2147483648 ~ 2147483647)
BIGINT           -- 大整数
DECIMAL(10,2)    -- 精确数值（10位，其中2位小数）
FLOAT            -- 浮点数
DOUBLE           -- 双精度浮点数

-- 字符串类型
CHAR(10)         -- 固定长度字符串
VARCHAR(255)     -- 可变长度字符串
TEXT             -- 长文本

-- 日期时间类型
DATE             -- 日期 (YYYY-MM-DD)
TIME             -- 时间 (HH:MM:SS)
DATETIME         -- 日期时间 (YYYY-MM-DD HH:MM:SS)
TIMESTAMP        -- 时间戳

-- 其他类型
BOOLEAN          -- 布尔值
ENUM('a','b','c') -- 枚举
JSON             -- JSON 数据 (MySQL 5.7+)
```

---

## 第三章：数据定义语言（DDL）

### 3.1 创建表

```sql
-- 基本语法
CREATE TABLE table_name (
    column1 datatype [约束],
    column2 datatype [约束],
    ...
);

-- 示例：创建员工表
CREATE TABLE employees (
    emp_id INT PRIMARY KEY AUTO_INCREMENT,
    emp_name VARCHAR(50) NOT NULL,
    email VARCHAR(100) UNIQUE,
    phone VARCHAR(20),
    dept_id INT,
    salary DECIMAL(10, 2),
    hire_date DATE,
    status TINYINT DEFAULT 1,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- PostgreSQL 语法
CREATE TABLE employees (
    emp_id SERIAL PRIMARY KEY,
    emp_name VARCHAR(50) NOT NULL,
    email VARCHAR(100) UNIQUE,
    phone VARCHAR(20),
    dept_id INT,
    salary DECIMAL(10, 2),
    hire_date DATE,
    status SMALLINT DEFAULT 1,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

### 3.2 约束类型

```
SQL 约束类型
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  PRIMARY KEY    主键约束    唯一且非空，标识记录             │
│  FOREIGN KEY    外键约束    引用其他表的主键                 │
│  NOT NULL       非空约束    字段不能为空                     │
│  UNIQUE         唯一约束    字段值唯一                       │
│  DEFAULT        默认值      未指定时使用默认值               │
│  CHECK          检查约束    限制字段取值范围                 │
│  AUTO_INCREMENT 自动递增    MySQL 主键自增                   │
│  SERIAL         序列        PostgreSQL 主键自增              │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

**完整约束示例：**

```sql
-- 创建部门表
CREATE TABLE departments (
    dept_id INT PRIMARY KEY,
    dept_name VARCHAR(50) NOT NULL,
    manager_id INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 创建员工表（带完整约束）
CREATE TABLE employees (
    emp_id INT PRIMARY KEY AUTO_INCREMENT,
    emp_name VARCHAR(50) NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    phone VARCHAR(20),
    dept_id INT NOT NULL,
    manager_id INT,
    salary DECIMAL(10, 2) CHECK (salary >= 0),
    hire_date DATE NOT NULL,
    status TINYINT DEFAULT 1,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    
    -- 外键约束
    FOREIGN KEY (dept_id) REFERENCES departments(dept_id),
    FOREIGN KEY (manager_id) REFERENCES employees(emp_id)
);
```

### 3.3 修改表结构

```sql
-- 添加新列
ALTER TABLE employees ADD COLUMN bonus DECIMAL(10, 2);

-- 添加带约束的列
ALTER TABLE employees ADD COLUMN identity_card VARCHAR(18) UNIQUE;

-- 修改列类型
ALTER TABLE employees MODIFY COLUMN salary DECIMAL(12, 2);

-- 修改列名和类型
ALTER TABLE employees CHANGE COLUMN salary base_salary DECIMAL(12, 2);

-- 删除列
ALTER TABLE employees DROP COLUMN bonus;

-- 添加主键
ALTER TABLE employees ADD PRIMARY KEY (emp_id);

-- 添加外键
ALTER TABLE employees 
    ADD CONSTRAINT fk_dept FOREIGN KEY (dept_id) 
    REFERENCES departments(dept_id);

-- 删除约束
ALTER TABLE employees DROP FOREIGN KEY fk_dept;

-- 重命名表
RENAME TABLE employees TO staff;
```

### 3.4 索引操作

```sql
-- 创建索引
CREATE INDEX idx_dept ON employees(dept_id);
CREATE INDEX idx_name ON employees(emp_name);
CREATE INDEX idx_composite ON employees(dept_id, hire_date);

-- 唯一索引
CREATE UNIQUE INDEX idx_email ON employees(email);

-- 删除索引
DROP INDEX idx_dept ON employees;

-- 查看索引
SHOW INDEX FROM employees;
```

### 3.5 删除表

```sql
-- 删除表（结构和数据）
DROP TABLE employees;

-- 删除表（保留结构，清空数据）
TRUNCATE TABLE employees;

-- 删除外键关联表（先删除子表）
DROP TABLE employees;
DROP TABLE departments;
```

---

## 第四章：数据操作语言（DML）

### 4.1 插入数据

```sql
-- 插入单条数据
INSERT INTO employees (emp_name, email, dept_id, salary, hire_date)
VALUES ('张三', 'zhangsan@example.com', 101, 8000.00, '2020-01-15');

-- 插入多条数据
INSERT INTO employees (emp_name, email, dept_id, salary, hire_date)
VALUES 
    ('李四', 'lisi@example.com', 102, 9000.00, '2019-03-20'),
    ('王五', 'wangwu@example.com', 101, 7500.00, '2021-06-10'),
    ('赵六', 'zhaoliu@example.com', 103, 8500.00, '2020-08-05');

-- 插入查询结果
INSERT INTO employees (emp_name, email, dept_id, salary, hire_date)
SELECT name, email, dept_id, salary, hire_date 
FROM temp_employees 
WHERE status = 1;

-- 插入默认值
INSERT INTO employees (emp_name, email, dept_id, hire_date)
VALUES ('孙七', 'sunqi@example.com', 101, '2022-01-01');

-- MySQL INSERT IGNORE（忽略错误）
INSERT IGNORE INTO employees (emp_id, emp_name, email)
VALUES (1, '张三', 'zhangsan@example.com');

-- MySQL ON DUPLICATE KEY UPDATE
INSERT INTO employees (emp_id, emp_name, email, salary)
VALUES (1, '张三', 'zhangsan@example.com', 9000)
ON DUPLICATE KEY UPDATE salary = salary + 1000;
```

### 4.2 更新数据

```sql
-- 基本更新
UPDATE employees 
SET salary = 8500 
WHERE emp_id = 1;

-- 更新多个字段
UPDATE employees 
SET 
    salary = 9000,
    dept_id = 102,
    status = 1
WHERE emp_id = 2;

-- 基于其他表更新
UPDATE employees e
INNER JOIN departments d ON e.dept_id = d.dept_id
SET e.salary = e.salary * 1.1
WHERE d.dept_name = '技术部';

-- 使用表达式更新
UPDATE employees
SET salary = salary * 1.05,
    updated_at = CURRENT_TIMESTAMP
WHERE hire_date < '2021-01-01';

-- 限制更新行数
UPDATE employees
SET status = 0
ORDER BY hire_date ASC
LIMIT 10;
```

### 4.3 删除数据

```sql
-- 删除指定行
DELETE FROM employees WHERE emp_id = 1;

-- 删除符合条件的数据
DELETE FROM employees 
WHERE dept_id = 101 AND status = 0;

-- 基于其他表删除
DELETE e FROM employees e
INNER JOIN departments d ON e.dept_id = d.dept_id
WHERE d.dept_name = '已解散部门';

-- 删除所有数据
DELETE FROM employees;

-- 删除前N行
DELETE FROM employees
ORDER BY hire_date ASC
LIMIT 5;
```

### 4.4 插入/更新/删除最佳实践

```sql
-- 使用事务确保数据一致性
START TRANSACTION;

INSERT INTO employees (emp_name, email, dept_id, salary, hire_date)
VALUES ('新员工', 'new@example.com', 101, 5000, '2024-01-01');

UPDATE employees SET salary = 5500 WHERE emp_name = '新员工';

-- 确认操作
COMMIT;
-- 或回滚
-- ROLLBACK;

-- 使用 DELETE vs TRUNCATE
-- DELETE: 支持条件删除，会触发触发器，记录在日志中，可回滚
-- TRUNCATE: 删除整表数据，不触发触发器，快速释放空间，不可回滚

-- 大数据量删除最佳实践
-- 分批删除，避免长时间锁表
DELETE FROM logs WHERE created_at < '2023-01-01' LIMIT 1000;
-- 循环执行直到删除完毕
```

---

## 第五章：查询详解

### 5.1 基本查询

```sql
-- 查询所有列
SELECT * FROM employees;

-- 查询指定列
SELECT emp_id, emp_name, salary FROM employees;

-- 列别名
SELECT 
    emp_id AS '员工编号',
    emp_name AS '姓名',
    salary AS '薪资'
FROM employees;

-- 去重查询
SELECT DISTINCT dept_id FROM employees;
SELECT DISTINCT dept_id, status FROM employees;

-- 限制结果数量
SELECT * FROM employees LIMIT 10;
SELECT * FROM employees LIMIT 5, 10;  -- 从第5行开始，取10行

-- 排序查询
SELECT * FROM employees ORDER BY salary;           -- 默认升序
SELECT * FROM employees ORDER BY salary ASC;       -- 升序
SELECT * FROM employees ORDER BY salary DESC;      -- 降序
SELECT * FROM employees ORDER BY dept_id ASC, salary DESC;  -- 多字段排序
```

### 5.2 条件查询

```sql
-- WHERE 子句基本使用
SELECT * FROM employees WHERE dept_id = 101;
SELECT * FROM employees WHERE salary > 8000;
SELECT * FROM employees WHERE emp_name = '张三';

-- 比较运算符
=           -- 等于
<> 或 !=    -- 不等于
>           -- 大于
<           -- 小于
>=          -- 大于等于
<=          -- 小于等于

-- 逻辑运算符
SELECT * FROM employees WHERE dept_id = 101 AND salary > 8000;
SELECT * FROM employees WHERE dept_id = 101 OR dept_id = 102;
SELECT * FROM employees WHERE NOT status = 0;

-- IN 操作符
SELECT * FROM employees WHERE dept_id IN (101, 102, 103);
SELECT * FROM employees WHERE emp_name IN ('张三', '李四', '王五');

-- BETWEEN 操作符
SELECT * FROM employees WHERE salary BETWEEN 5000 AND 10000;
SELECT * FROM employees WHERE hire_date BETWEEN '2020-01-01' AND '2023-12-31';

-- LIKE 模糊匹配
SELECT * FROM employees WHERE emp_name LIKE '张%';      -- 以张开头
SELECT * FROM employees WHERE emp_name LIKE '%张%';    -- 包含张
SELECT * FROM employees WHERE emp_name LIKE '张_';     -- 张后面一个字
SELECT * FROM employees WHERE email LIKE '%@example.com';

-- NULL 值处理
SELECT * FROM employees WHERE phone IS NULL;
SELECT * FROM employees WHERE phone IS NOT NULL;

-- 组合条件查询
SELECT * FROM employees 
WHERE (dept_id = 101 OR dept_id = 102) 
  AND salary >= 8000 
  AND status = 1;
```

### 5.3 分组查询

```sql
-- GROUP BY 基本使用
SELECT dept_id, COUNT(*) as emp_count 
FROM employees 
GROUP BY dept_id;

-- 多字段分组
SELECT dept_id, status, COUNT(*) as count
FROM employees 
GROUP BY dept_id, status;

-- 聚合函数
COUNT(*)        -- 统计行数
COUNT(column)   -- 统计非空值数量
SUM(column)     -- 求和
AVG(column)     -- 平均值
MAX(column)     -- 最大值
MIN(column)     -- 最小值
GROUP_CONCAT()  -- 字符串连接

-- 分组示例
SELECT 
    dept_id,
    COUNT(*) as emp_count,
    AVG(salary) as avg_salary,
    MAX(salary) as max_salary,
    MIN(salary) as min_salary,
    SUM(salary) as total_salary
FROM employees
GROUP BY dept_id;

-- HAVING 子句（过滤分组）
SELECT dept_id, AVG(salary) as avg_salary
FROM employees
GROUP BY dept_id
HAVING avg_salary > 8000;

-- 完整查询顺序
SELECT dept_id, AVG(salary) as avg_salary
FROM employees
WHERE status = 1
GROUP BY dept_id
HAVING avg_salary > 5000
ORDER BY avg_salary DESC
LIMIT 10;
```

### 5.4 常用函数

```sql
-- 字符串函数
SELECT CONCAT('Hello', ' ', 'World');                    -- 字符串连接
SELECT UPPER('hello');                                    -- 转大写
SELECT LOWER('HELLO');                                    -- 转小写
SELECT SUBSTRING('Hello World', 1, 5);                   -- 截取字符串
SELECT LENGTH('Hello');                                   -- 字符串长度
SELECT TRIM('  Hello  ');                                 -- 去除空格
SELECT REPLACE('Hello World', 'World', 'SQL');            -- 字符串替换

-- 数值函数
SELECT ABS(-10);                                          -- 绝对值
SELECT CEIL(3.14);                                        -- 向上取整
SELECT FLOOR(3.14);                                       -- 向下取整
SELECT ROUND(3.14159, 2);                                -- 四舍五入
SELECT MOD(10, 3);                                        -- 取模

-- 日期函数
SELECT NOW();                                             -- 当前日期时间
SELECT CURDATE();                                         -- 当前日期
SELECT CURTIME();                                         -- 当前时间
SELECT DATE('2024-01-15');                                -- 提取日期
SELECT YEAR('2024-01-15');                                -- 提取年份
SELECT MONTH('2024-01-15');                               -- 提取月份
SELECT DAY('2024-01-15');                                 -- 提取日期
SELECT DATEDIFF('2024-01-15', '2024-01-01');             -- 日期差
SELECT DATE_ADD('2024-01-01', INTERVAL 30 DAY);          -- 日期加法
SELECT DATE_FORMAT(NOW(), '%Y-%m-%d %H:%i:%s');           -- 日期格式化

-- 条件函数
SELECT IF(1 > 0, 'Yes', 'No');                           -- IF 条件
SELECT IFNULL(NULL, 'Default');                          -- NULL 替换
SELECT COALESCE(NULL, NULL, 'Default');                  -- 返回第一个非空值
SELECT CASE 
    WHEN salary > 10000 THEN '高'
    WHEN salary > 5000 THEN '中'
    ELSE '低'
END as salary_level
FROM employees;
```

### 5.5 查询执行顺序

```
SQL 查询执行顺序
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  1. FROM        - 确定数据源                                │
│  2. ON/JOIN     - 连接表                                   │
│  3. WHERE       - 过滤行                                   │
│  4. GROUP BY    - 分组                                     │
│  5. HAVING      - 过滤分组                                 │
│  6. SELECT      - 选择列                                   │
│  7. ORDER BY    - 排序                                     │
│  8. LIMIT       - 限制数量                                 │
│                                                             │
│  注意：SELECT 在 ORDER BY 之前执行，因此不能使用别名排序    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第六章：函数与表达式

### 6.1 聚合函数详解

```sql
-- COUNT 函数
SELECT COUNT(*) FROM employees;                    -- 所有行
SELECT COUNT(emp_id) FROM employees;                -- 非空行
SELECT COUNT(DISTINCT dept_id) FROM employees;      -- 去重计数

-- SUM/AVG 函数
SELECT 
    SUM(salary) as total_salary,
    AVG(salary) as avg_salary
FROM employees
WHERE dept_id = 101;

-- 多列聚合
SELECT 
    SUM(salary) as total_salary,
    SUM(bonus) as total_bonus,
    SUM(salary) + SUM(bonus) as total_compensation
FROM employees;

-- 聚合函数与 NULL
-- SUM/AVG 会忽略 NULL 值
-- 可使用 IFNULL 或 COALESCE 处理
SELECT 
    SUM(IFNULL(bonus, 0)) as total_bonus
FROM employees;
```

### 6.2 窗口函数

```sql
-- 窗口函数概述
-- 窗口函数在不改变结果集行数的情况下，对每一行计算相关值

-- 排名函数
SELECT 
    emp_name,
    salary,
    RANK() OVER (ORDER BY salary DESC) as rank,
    DENSE_RANK() OVER (ORDER BY salary DESC) as dense_rank,
    ROW_NUMBER() OVER (ORDER BY salary DESC) as row_num
FROM employees;

-- RANK vs DENSE_RANK vs ROW_NUMBER
-- 数据: 8000, 8000, 7000
-- RANK:       1, 1, 3
-- DENSE_RANK: 1, 1, 2
-- ROW_NUMBER: 1, 2, 3

-- 分区窗口函数
SELECT 
    dept_id,
    emp_name,
    salary,
    RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) as dept_rank,
    AVG(salary) OVER (PARTITION BY dept_id) as dept_avg_salary
FROM employees;

-- 累计计算
SELECT 
    emp_name,
    salary,
    SUM(salary) OVER (ORDER BY emp_id) as cumulative_salary,
    SUM(salary) OVER () as total_salary,
    SUM(salary) OVER (ORDER BY emp_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) as cumulative
FROM employees;

-- 移动平均
SELECT 
    emp_name,
    salary,
    AVG(salary) OVER (ORDER BY emp_id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) as moving_avg_3
FROM employees;

-- 前后数据
SELECT 
    emp_name,
    salary,
    LAG(salary, 1) OVER (ORDER BY emp_id) as prev_salary,
    LEAD(salary, 1) OVER (ORDER BY emp_id) as next_salary
FROM employees;

-- 首尾值
SELECT 
    emp_name,
    salary,
    FIRST_VALUE(salary) OVER (ORDER BY salary DESC) as highest_salary,
    LAST_VALUE(salary) OVER (ORDER BY salary ASC) as lowest_salary
FROM employees;
```

### 6.3 条件表达式

```sql
-- IF 函数
SELECT 
    emp_name,
    salary,
    IF(salary > 8000, '高', '低') as salary_level
FROM employees;

-- IFNULL / COALESCE
SELECT 
    emp_name,
    IFNULL(phone, '未填写') as phone,
    COALESCE(phone, email, '无联系方式') as contact
FROM employees;

-- CASE 表达式（搜索 CASE）
SELECT 
    emp_name,
    salary,
    CASE 
        WHEN salary >= 10000 THEN 'A'
        WHEN salary >= 8000 THEN 'B'
        WHEN salary >= 5000 THEN 'C'
        ELSE 'D'
    END as grade
FROM employees;

-- CASE 表达式（简单 CASE）
SELECT 
    dept_id,
    CASE dept_id
        WHEN 101 THEN '技术部'
        WHEN 102 THEN '运营部'
        WHEN 103 THEN '销售部'
        ELSE '其他部门'
    END as dept_name
FROM employees;
```

### 6.4 正则表达式

```sql
-- MySQL 正则表达式
SELECT * FROM employees WHERE emp_name REGEXP '^张';
SELECT * FROM employees WHERE email REGEXP '@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}';
SELECT * FROM employees WHERE phone REGEXP '^1[3-9][0-9]{9}$';

-- PostgreSQL 正则表达式
SELECT * FROM employees WHERE emp_name ~ '^张';
SELECT * FROM employees WHERE email ~* '@example\\.com';  -- ~* 不区分大小写

-- 提取匹配
SELECT REGEXP_SUBSTR('Hello World', '[A-Za-z]+');  -- MySQL 8.0+
SELECT regexp_replace('Hello World', 'World', 'SQL');  -- 替换
```

---

## 第七章：多表查询

### 7.1 连接类型

```
SQL 连接类型
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ┌─────────────┐                                           │
│  │   笛卡尔积   │  CROSS JOIN                               │
│  │  (所有组合)  │                                           │
│  └─────────────┘                                           │
│                                                             │
│  ┌─────────────┐    ┌─────────────┐                       │
│  │  内连接     │    │  左外连接    │                       │
│  │  INNER JOIN │    │  LEFT JOIN  │                       │
│  └─────────────┘    └─────────────┘                       │
│                                                             │
│  ┌─────────────┐    ┌─────────────┐                       │
│  │  右外连接    │    │  全外连接    │                       │
│  │  RIGHT JOIN │    │  FULL JOIN  │                       │
│  └─────────────┘    └─────────────┘                       │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │              自连接                                  │   │
│  │  (同一表与自身连接)                                  │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 7.2 内连接

```sql
-- 基本内连接
SELECT 
    e.emp_name,
    d.dept_name,
    e.salary
FROM employees e
INNER JOIN departments d ON e.dept_id = d.dept_id;

-- 使用 WHERE 的隐式内连接（不推荐）
SELECT 
    e.emp_name,
    d.dept_name
FROM employees e, departments d
WHERE e.dept_id = d.dept_id;

-- 多表连接
SELECT 
    e.emp_name,
    d.dept_name,
    p.project_name
FROM employees e
INNER JOIN departments d ON e.dept_id = d.dept_id
INNER JOIN project_assignments pa ON e.emp_id = pa.emp_id
INNER JOIN projects p ON pa.project_id = p.project_id;
```

### 7.3 外连接

```sql
-- 左外连接
SELECT 
    e.emp_name,
    d.dept_name
FROM employees e
LEFT JOIN departments d ON e.dept_id = d.dept_id;

-- 右外连接
SELECT 
    e.emp_name,
    d.dept_name
FROM employees e
RIGHT JOIN departments d ON e.dept_id = d.dept_id;

-- 全外连接（MySQL 不直接支持，可通过 UNION 实现）
SELECT 
    e.emp_name,
    d.dept_name
FROM employees e
LEFT JOIN departments d ON e.dept_id = d.dept_id
UNION
SELECT 
    e.emp_name,
    d.dept_name
FROM employees e
RIGHT JOIN departments d ON e.dept_id = d.dept_id
WHERE e.emp_id IS NULL;

-- 连接示例：包含没有部门的员工
SELECT 
    e.emp_name,
    COALESCE(d.dept_name, '未分配部门') as dept_name
FROM employees e
LEFT JOIN departments d ON e.dept_id = d.dept_id;
```

### 7.4 自连接

```sql
-- 自连接：员工与上级
SELECT 
    e.emp_name as employee,
    m.emp_name as manager
FROM employees e
LEFT JOIN employees m ON e.manager_id = m.emp_id;

-- 自连接：查找同部门同事
SELECT 
    e1.emp_name as employee1,
    e2.emp_name as employee2,
    e1.dept_id
FROM employees e1
INNER JOIN employees e2 ON e1.dept_id = e2.dept_id
WHERE e1.emp_id < e2.emp_id;

-- 自连接：层级结构
SELECT 
    e.emp_name,
    d.dept_name,
    m.emp_name as manager
FROM employees e
LEFT JOIN departments d ON e.dept_id = d.dept_id
LEFT JOIN employees m ON e.manager_id = m.emp_id;
```

### 7.5 复合连接与自然连接

```sql
-- 复合连接（多条件）
SELECT 
    e.emp_name,
    p.project_name
FROM employees e
INNER JOIN project_assignments pa ON e.emp_id = pa.emp_id
INNER JOIN projects p ON pa.project_id = p.project_id 
    AND pa.is_active = 1;

-- 自然连接（自动匹配同名列）
SELECT 
    e.emp_name,
    d.dept_name
FROM employees e
NATURAL JOIN departments d;

-- USING 子句
SELECT 
    e.emp_name,
    d.dept_name
FROM employees e
INNER JOIN departments d USING (dept_id);
```

---

## 第八章：子查询

### 8.1 子查询概念

```
子查询分类
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  按位置分类：                                                │
│  ├── WHERE 子句中的子查询                                   │
│  ├── FROM 子句中的子查询（派生表）                           │
│  ├── SELECT 子句中的子查询                                 │
│  └── HAVING 子句中的子查询                                 │
│                                                             │
│  按返回结果分类：                                            │
│  ├── 标量子查询（返回单个值）                               │
│  ├── 列子查询（返回单列多行）                               │
│  ├── 行子查询（返回单行多列）                               │
│  └── 表子查询（返回多行多列）                               │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 8.2 标量子查询

```sql
-- 子查询返回单个值
SELECT 
    emp_name,
    salary,
    (SELECT AVG(salary) FROM employees) as avg_salary
FROM employees;

-- 在 WHERE 中使用标量子查询
SELECT * FROM employees 
WHERE salary > (SELECT AVG(salary) FROM employees);

-- 与聚合函数结合
SELECT 
    emp_name,
    salary,
    (SELECT MAX(salary) FROM employees) as max_salary,
    salary / (SELECT MAX(salary) FROM employees) * 100 as pct_of_max
FROM employees;

-- 在 UPDATE 中使用
UPDATE employees
SET salary = salary * 1.1
WHERE salary < (SELECT AVG(salary) FROM employees);
```

### 8.3 IN / NOT IN 子查询

```sql
-- IN 子查询
SELECT * FROM employees 
WHERE dept_id IN (SELECT dept_id FROM departments WHERE dept_name LIKE '%部%');

-- NOT IN 子查询
SELECT * FROM employees 
WHERE dept_id NOT IN (SELECT dept_id FROM departments WHERE status = 0);

-- 使用 EXISTS / NOT EXISTS
SELECT * FROM employees e
WHERE EXISTS (
    SELECT 1 FROM departments d 
    WHERE d.dept_id = e.dept_id AND d.status = 1
);

-- 复杂示例：查询每个部门薪资最高的员工
SELECT * FROM employees e
WHERE salary = (
    SELECT MAX(salary) FROM employees e2 
    WHERE e2.dept_id = e.dept_id
);
```

### 8.4 FROM 子查询（派生表）

```sql
-- 派生表基本使用
SELECT 
    dept_avg.avg_salary,
    dept_avg.dept_id
FROM (
    SELECT 
        dept_id,
        AVG(salary) as avg_salary
    FROM employees
    GROUP BY dept_id
) dept_avg;

-- 复杂示例：统计各部门人数和平均薪资
SELECT 
    d.dept_name,
    stats.emp_count,
    stats.avg_salary,
    stats.total_salary
FROM departments d
INNER JOIN (
    SELECT 
        dept_id,
        COUNT(*) as emp_count,
        AVG(salary) as avg_salary,
        SUM(salary) as total_salary
    FROM employees
    WHERE status = 1
    GROUP BY dept_id
) stats ON d.dept_id = stats.dept_id;

-- 多层嵌套子查询
SELECT * FROM (
    SELECT 
        emp_name,
        salary,
        dept_id,
        (SELECT dept_name FROM departments d WHERE d.dept_id = e.dept_id) as dept_name
    FROM employees e
    WHERE salary > (
        SELECT AVG(salary) FROM employees WHERE dept_id = e.dept_id
    )
) high_earners
WHERE dept_id = 101;
```

### 8.5 关联子查询

```sql
-- 关联子查询：子查询引用外层表的列
SELECT 
    e.emp_name,
    e.salary,
    e.dept_id
FROM employees e
WHERE e.salary > (
    SELECT AVG(e2.salary) 
    FROM employees e2 
    WHERE e2.dept_id = e.dept_id
);

-- 使用窗口函数简化（推荐）
SELECT 
    emp_name,
    salary,
    dept_id
FROM (
    SELECT 
        emp_name,
        salary,
        dept_id,
        AVG(salary) OVER (PARTITION BY dept_id) as dept_avg
    FROM employees
) t
WHERE salary > dept_avg;

-- 排名查询
SELECT * FROM (
    SELECT 
        emp_name,
        salary,
        dept_id,
        RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) as dept_rank
    FROM employees
) t
WHERE dept_rank <= 3;

-- 相关子查询：更新操作
UPDATE employees e
SET salary = salary * 1.1
WHERE salary < (
    SELECT AVG(salary) 
    FROM employees e2 
    WHERE e2.dept_id = e.dept_id
);
```

---

## 第九章：索引与性能优化

### 9.1 索引原理

```
索引数据结构对比
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  B-Tree 索引（默认）                                         │
│  ┌─────────────────────────────────────────────────────┐    │
│  │           平衡树结构                                   │    │
│  │         ┌───┴───┐                                   │    │
│  │        10┘     └─┐30                                 │    │
│  │       ┌─┴─┐  ┌──┴──┐                                 │    │
│  │      5┐  9  20   40                                 │    │
│  │   └──┬┬─┘─┬┴┬──┬──┘                                │    │
│  │     1 7   15 25 35 50                               │    │
│  │                                                      │    │
│  │  特点：适合范围查询，有序                            │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  Hash 索引                                                  │
│  ┌─────────────────────────────────────────────────────┐    │
│  │   Key -> Hash Value -> Data Pointer                 │    │
│  │   'zhangsan' -> 0x7a2f -> 0x00123                   │    │
│  │                                                      │    │
│  │  特点：等值查询快，不支持范围查询                     │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
│  R-Tree（空间索引）                                         │
│  ┌─────────────────────────────────────────────────────┐    │
│  │   用于地理空间数据，矩形范围查询                      │    │
│  └─────────────────────────────────────────────────────┘    │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 9.2 索引类型

```sql
-- 主键索引
CREATE TABLE t1 (
    id INT PRIMARY KEY
);

-- 唯一索引
CREATE UNIQUE INDEX idx_email ON users(email);

-- 普通索引
CREATE INDEX idx_name ON employees(emp_name);

-- 复合索引
CREATE INDEX idx_dept_salary ON employees(dept_id, salary DESC);

-- 前缀索引（适用于长字符串）
CREATE INDEX idx_email_prefix ON users(email(10));

-- 全文索引
ALTER TABLE articles ADD FULLTEXT(title, content);
SELECT * FROM articles WHERE MATCH(title, content) AGAINST('database');

-- 空间索引
CREATE TABLE locations (
    id INT PRIMARY KEY,
    name VARCHAR(100),
    location GEOMETRY NOT NULL,
    SPATIAL INDEX(location)
);
```

### 9.3 索引设计原则

```
索引设计最佳实践
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  ✓ 应该创建索引的情况：                                      │
│    ├── WHERE 子句中经常使用的列                             │
│    ├── JOIN 操作中连接的列                                  │
│    ├── ORDER BY / GROUP BY 中的列                          │
│    ├── 区分度高的列（高基数）                               │
│    ├── 查询中返回少量行的列                                 │
│                                                             │
│  ✗ 不应该创建索引的情况：                                   │
│    ├── 区分度低的列（低基数，如性别、状态）                  │
│    ├── 很少在查询中使用的列                                 │
│    ├── 表数据量小                                           │
│    ├── 频繁更新的列                                          │
│    ├── 存储空间有限的列                                      │
│                                                             │
│  复合索引最佳顺序：                                          │
│    1. 等值查询的列（放在前面）                              │
│    2. 区分度高的列                                          │
│    3. 范围查询的列（放在后面）                              │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 9.4 SQL 性能优化

```sql
-- 避免 SELECT *，只查询需要的列
SELECT emp_id, emp_name FROM employees;  -- 推荐
SELECT * FROM employees;                   -- 不推荐

-- 使用 LIMIT 限制结果集
SELECT * FROM employees LIMIT 100;

-- 避免在索引列上使用函数
-- 不推荐
SELECT * FROM employees WHERE YEAR(hire_date) = 2023;
-- 推荐
SELECT * FROM employees WHERE hire_date >= '2023-01-01' AND hire_date < '2024-01-01';

-- 使用 EXPLAIN 分析查询
EXPLAIN SELECT * FROM employees WHERE dept_id = 101;
EXPLAIN ANALYZE SELECT * FROM employees WHERE dept_id = 101;  -- PostgreSQL

-- 避免隐式类型转换
-- 不推荐（索引失效）
SELECT * FROM employees WHERE emp_id = '1';
-- 推荐
SELECT * FROM employees WHERE emp_id = 1;

-- 使用 UNION ALL 代替 UNION（不需要去重）
SELECT emp_name FROM employees WHERE dept_id = 101
UNION ALL
SELECT emp_name FROM employees WHERE dept_id = 102;

-- 批量插入替代逐条插入
INSERT INTO logs (message, created_at) VALUES
('msg1', NOW()),
('msg2', NOW()),
('msg3', NOW());
```

### 9.5 慢查询分析

```sql
-- MySQL 慢查询日志配置
SHOW VARIABLES LIKE 'slow_query_log';
SHOW VARIABLES LIKE 'long_query_time';

-- 开启慢查询日志
SET GLOBAL slow_query_log = 'ON';
SET GLOBAL long_query_time = 1;

-- 查看慢查询
SELECT * FROM mysql.slow_log;

-- PostgreSQL 慢查询
ALTER SYSTEM SET log_min_duration_statement = 1000;
SELECT * FROM pg_stat_activity WHERE state != 'idle';

-- 使用性能视图
-- MySQL
SHOW PROCESSLIST;
SHOW STATUS LIKE 'Threads%';

-- PostgreSQL
SELECT * FROM pg_stat_activity;
```

---

## 第十章：事务与并发控制

### 10.1 事务概念

```
事务特性 (ACID)
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  Atomic（原子性）                                           │
│  ├── 事务是最小执行单位，不可再分                            │
│  └── 全部成功或全部失败回滚                                 │
│                                                             │
│  Consistency（一致性）                                       │
│  ├── 事务执行前后，数据库状态保持一致                       │
│  └── 满足所有约束和触发器                                   │
│                                                             │
│  Isolation（隔离性）                                        │
│  ├── 并发事务之间相互隔离，不互相干扰                       │
│  └── 通过隔离级别控制                                       │
│                                                             │
│  Durability（持久性）                                       │
│  ├── 事务提交后，结果永久保存                               │
│  └── 即使系统故障也不会丢失                                 │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 10.2 事务控制

```sql
-- 开始事务
START TRANSACTION;
-- 或
BEGIN;

-- 提交事务
COMMIT;

-- 回滚事务
ROLLBACK;

-- 设置保存点
START TRANSACTION;
INSERT INTO employees (emp_name) VALUES ('A');
SAVEPOINT sp1;
INSERT INTO employees (emp_name) VALUES ('B');
ROLLBACK TO SAVEPOINT sp1;
COMMIT;

-- 自动提交模式
SET autocommit = 0;  -- 关闭自动提交
SET autocommit = 1;  -- 开启自动提交（默认）

-- 事务隔离级别
SET TRANSACTION ISOLATION LEVEL 
    READ UNCOMMITTED 
    | READ COMMITTED 
    | REPEATABLE READ 
    | SERIALIZABLE;
```

### 10.3 隔离级别

```
数据库隔离级别
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  隔离级别              脏读    不可重复读   幻读            │
│  ─────────────────────────────────────────────────────     │
│  READ UNCOMMITTED   ✓可能   ✓可能       ✓可能             │
│  READ COMMITTED     ✗不可能 ✓可能       ✓可能             │
│  REPEATABLE READ    ✗不可能 ✗不可能     ✓可能*            │
│  SERIALIZABLE       ✗不可能 ✗不可能     ✗不可能           │
│                                                             │
│  * MySQL InnoDB 在 REPEATABLE READ 下通过 GAP 锁防止幻读   │
│                                                             │
│  脏读：读取到其他事务未提交的数据                            │
│  不可重复读：同一查询返回不同结果（其他事务修改并提交）      │
│  幻读：同一查询返回新行（其他事务插入并提交）                │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 10.4 并发问题与锁

```sql
-- 锁的基本使用
-- 共享锁（S 锁）
SELECT * FROM employees WHERE emp_id = 1 LOCK IN SHARE MODE;

-- 排他锁（X 锁）
SELECT * FROM employees WHERE emp_id = 1 FOR UPDATE;

-- 行锁与表锁
-- 行锁
SELECT * FROM employees WHERE emp_id = 1 FOR UPDATE;  -- 只锁定一行

-- 表锁
LOCK TABLES employees WRITE;

-- 解锁
UNLOCK TABLES;

-- 死锁检测与处理
-- MySQL
SHOW ENGINE INNODB STATUS;

-- 避免死锁
-- 1. 保持事务简短
-- 2. 固定顺序访问表
-- 3. 使用较低隔离级别
-- 4. 合理使用索引

-- PostgreSQL 锁
SELECT * FROM employees FOR UPDATE;
SELECT * FROM employees FOR SHARE;
```

### 10.5 MVCC 机制

```
MVCC 工作原理
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  每行数据包含两个隐藏列：                                    │
│  ├── DB_ROW_ID: 行ID                                       │
│  ├── DB_TRX_ID: 事务ID                                     │
│  └── DB_ROLL_PTR: 回滚指针                                 │
│                                                             │
│  版本链：                                                   │
│  ┌─────────┐     ┌─────────┐     ┌─────────┐             │
│  │ Version1│ ──► │ Version2│ ──► │ Version3│             │
│  │ TRX:1   │     │ TRX:2   │     │ TRX:3   │             │
│  └─────────┘     └─────────┘     └─────────┘             │
│                                                             │
│  Read View（快照）：                                        │
│  ├── m_ids: 活跃事务ID列表                                 │
│  ├── min_trx_id: 最小活跃事务ID                           │
│  ├── max_trx_id: 创建快照时的最大事务ID                    │
│  └── creator_trx_id: 当前事务ID                           │
│                                                             │
│  可见性判断：                                               │
│  1. 如果事务ID < min_trx_id → 可见                        │
│  2. 如果事务ID ∈ m_ids → 不可见                           │
│  3. 如果事务ID >= max_trx_id → 不可见                     │
│  4. 否则 → 可见                                            │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第十一章：视图与存储过程

### 11.1 视图

```sql
-- 创建视图
CREATE VIEW v_employee_details AS
SELECT 
    e.emp_id,
    e.emp_name,
    e.salary,
    d.dept_name
FROM employees e
INNER JOIN departments d ON e.dept_id = d.dept_id;

-- 使用视图
SELECT * FROM v_employee_details WHERE salary > 8000;

-- 创建可更新视图
CREATE VIEW v_active_employees AS
SELECT * FROM employees WHERE status = 1;

-- 通过视图更新数据
UPDATE v_active_employees SET salary = 9000 WHERE emp_id = 1;

-- 创建物化视图（PostgreSQL）
CREATE MATERIALIZED VIEW mv_dept_salary AS
SELECT 
    dept_id,
    AVG(salary) as avg_salary,
    COUNT(*) as emp_count
FROM employees
GROUP BY dept_id;

-- 刷新物化视图
REFRESH MATERIALIZED VIEW mv_dept_salary;

-- 删除视图
DROP VIEW v_employee_details;
```

### 11.2 存储过程

```sql
-- MySQL 存储过程
DELIMITER //

CREATE PROCEDURE get_employee_by_dept(
    IN p_dept_id INT,
    OUT p_count INT
)
BEGIN
    SELECT COUNT(*) INTO p_count 
    FROM employees 
    WHERE dept_id = p_dept_id;
    
    SELECT * 
    FROM employees 
    WHERE dept_id = p_dept_id;
END //

DELIMITER ;

-- 调用存储过程
CALL get_employee_by_dept(101, @count);
SELECT @count;

-- 带循环的存储过程
DELIMITER //

CREATE PROCEDURE increase_salary_by_dept(
    IN p_dept_id INT,
    IN p_percent DECIMAL(5,2)
)
BEGIN
    DECLARE done INT DEFAULT FALSE;
    DECLARE emp_id INT;
    DECLARE cur CURSOR FOR 
        SELECT emp_id FROM employees WHERE dept_id = p_dept_id;
    DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = TRUE;
    
    OPEN cur;
    
    emp_loop: LOOP
        FETCH cur INTO emp_id;
        IF done THEN
            LEAVE emp_loop;
        END IF;
        
        UPDATE employees 
        SET salary = salary * (1 + p_percent / 100)
        WHERE emp_id = emp_id;
    END LOOP;
    
    CLOSE cur;
END //

DELIMITER ;

-- 删除存储过程
DROP PROCEDURE IF EXISTS get_employee_by_dept;
```

### 11.3 存储函数

```sql
-- MySQL 存储函数
DELIMITER //

CREATE FUNCTION get_employee_count(p_dept_id INT)
RETURNS INT
DETERMINISTIC
BEGIN
    DECLARE count INT;
    SELECT COUNT(*) INTO count 
    FROM employees 
    WHERE dept_id = p_dept_id;
    RETURN count;
END //

DELIMITER ;

-- 使用存储函数
SELECT get_employee_count(101);
SELECT emp_name, get_employee_count(dept_id) as dept_count FROM employees;
```

### 11.4 触发器

```sql
-- MySQL 触发器
-- INSERT 触发器
CREATE TRIGGER trg_employee_insert
AFTER INSERT ON employees
FOR EACH ROW
BEGIN
    INSERT INTO employee_logs (emp_id, action, created_at)
    VALUES (NEW.emp_id, 'INSERT', NOW());
END;

-- UPDATE 触发器
CREATE TRIGGER trg_employee_update
AFTER UPDATE ON employees
FOR EACH ROW
BEGIN
    INSERT INTO employee_logs (emp_id, action, old_value, new_value, created_at)
    VALUES (NEW.emp_id, 'UPDATE', OLD.salary, NEW.salary, NOW());
END;

-- DELETE 触发器
CREATE TRIGGER trg_employee_delete
AFTER DELETE ON employees
FOR EACH ROW
BEGIN
    INSERT INTO employee_logs (emp_id, action, created_at)
    VALUES (OLD.emp_id, 'DELETE', NOW());
END;

-- 查看触发器
SHOW TRIGGERS;
SHOW CREATE TRIGGER trg_employee_insert;

-- 删除触发器
DROP TRIGGER IF EXISTS trg_employee_insert;
```

---

## 第十二章：SQL 最佳实践与工程化

### 12.1 SQL 编码规范

```sql
-- 命名规范
-- 表名：使用小写，单数形式，蛇形命名
CREATE TABLE user_account;           -- ✓
CREATE TABLE UserAccount;            -- ✗
CREATE TABLE t_user_account;         -- ✗ (除非有明确前缀规范)

-- 字段名：使用小写，蛇形命名
user_name, created_at, is_active

-- 索引命名
idx_table_column         -- 普通索引
uk_table_column          -- 唯一索引
fk_table_parent          -- 外键

-- 主键命名
-- 使用 id 或 table_name_id
id, user_id, order_id

-- SQL 编写规范
-- 1. 使用明确列名，避免 SELECT *
SELECT id, name, email FROM users;  -- ✓

-- 2. 关键字大写
SELECT * FROM users WHERE id = 1;  -- ✗
SELECT * FROM users WHERE id = 1;  -- ✓ (大小写不敏感)

-- 3. 适当缩进和换行
SELECT 
    u.id,
    u.name,
    u.email,
    o.order_id,
    o.total_amount
FROM users u
INNER JOIN orders o ON u.id = o.user_id
WHERE u.status = 1
ORDER BY o.created_at DESC;

-- 4. 使用有意义的别名
SELECT 
    e.emp_name AS employee_name,
    d.dept_name AS department_name
FROM employees e
INNER JOIN departments d ON e.dept_id = d.dept_id;
```

### 12.2 数据库设计规范

```sql
-- 表设计规范
-- 1. 主键设计
-- 使用自增ID或UUID
CREATE TABLE users (
    id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    -- 或使用 UUID
    id CHAR(36) PRIMARY KEY DEFAULT (UUID())
);

-- 2. 统一字段设计
created_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP,
updated_at TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
is_deleted TINYINT UNSIGNED DEFAULT 0 COMMENT '0-正常 1-删除'

-- 3. 适当冗余
-- 订单表冗余用户信息，避免频繁 JOIN
CREATE TABLE orders (
    id BIGINT PRIMARY KEY,
    user_id BIGINT,
    user_name VARCHAR(50),      -- 冗余字段
    user_phone VARCHAR(20),     -- 冗余字段
    total_amount DECIMAL(10,2),
    created_at TIMESTAMP
);

-- 4. 避免频繁更新
-- 将访问频繁的统计信息单独存储
CREATE TABLE user_stats (
    user_id BIGINT PRIMARY KEY,
    order_count INT DEFAULT 0,
    total_amount DECIMAL(15,2) DEFAULT 0,
    updated_at TIMESTAMP
);

-- 分库分表设计
-- 水平分表（按用户ID）
user_0, user_1, user_2, ... user_9

-- 垂直分表
-- 冷热分离
-- 活跃用户数据在 hot_user 表
-- 历史数据在 archive_user 表
```

### 12.3 安全最佳实践

```sql
-- 1. 防止 SQL 注入
-- 使用参数化查询（Prepared Statements）
-- Java 示例
PreparedStatement ps = conn.prepareStatement(
    "SELECT * FROM users WHERE name = ?"
);
ps.setString(1, userName);
ResultSet rs = ps.executeQuery();

-- 2. 权限控制
-- 创建只读用户
CREATE USER 'reader'@'%' IDENTIFIED BY 'password';
GRANT SELECT ON mydb.* TO 'reader'@'%';

-- 创建读写用户
CREATE USER 'writer'@'%' IDENTIFIED BY 'password';
GRANT SELECT, INSERT, UPDATE, DELETE ON mydb.* TO 'writer'@'%';

-- 创建管理员用户
CREATE USER 'admin'@'%' IDENTIFIED BY 'password';
GRANT ALL PRIVILEGES ON mydb.* TO 'admin'@'%';
FLUSH PRIVILEGES;

-- 3. 敏感数据加密
-- MySQL AES 加密
INSERT INTO users (name, password) 
VALUES ('张三', AES_ENCRYPT('password123', 'secret_key'));

SELECT name, AES_DECRYPT(password, 'secret_key') 
FROM users;

-- 4. 审计日志
CREATE TABLE audit_log (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    table_name VARCHAR(50),
    action VARCHAR(20),
    old_data JSON,
    new_data JSON,
    operator_id BIGINT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

### 12.4 性能优化最佳实践

```sql
-- 1. 分页优化
-- 低效：OFFSET 大时性能差
SELECT * FROM orders ORDER BY id LIMIT 1000000, 10;

-- 优化：使用上一页最后一条ID
SELECT * FROM orders 
WHERE id > 1000000 
ORDER BY id 
LIMIT 10;

-- 2. 大数据量查询优化
-- 分批处理
INSERT INTO temp_orders (id)
SELECT id FROM orders 
WHERE created_at < '2023-01-01' 
LIMIT 1000;

-- 3. 避免全表扫描
-- 使用覆盖索引
CREATE INDEX idx_emp_cover ON employees(dept_id, emp_name, salary);

-- 4. 预统计代替实时计算
-- 预先计算每日销量
CREATE TABLE daily_sales (
    sale_date DATE PRIMARY KEY,
    total_amount DECIMAL(15,2),
    order_count INT
);

-- 定时任务更新统计
INSERT INTO daily_sales (sale_date, total_amount, order_count)
SELECT 
    DATE(created_at) as sale_date,
    SUM(total_amount),
    COUNT(*)
FROM orders
WHERE DATE(created_at) = CURRENT_DATE
ON DUPLICATE KEY UPDATE 
    total_amount = VALUES(total_amount),
    order_count = VALUES(order_count);
```

### 12.5 SQL 学习路径

```
SQL 学习路径
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  初级 (1-2个月)                                              │
│  ├── 基础查询 SELECT, WHERE, ORDER BY                      │
│  ├── 数据操作 INSERT, UPDATE, DELETE                       │
│  ├── 数据定义 CREATE, ALTER, DROP                         │
│  ├── 聚合函数 COUNT, SUM, AVG, MAX, MIN                    │
│  └── 基本 JOIN 操作                                        │
├─────────────────────────────────────────────────────────────┤
│  中级 (2-3个月)                                              │
│  ├── 复杂查询 子查询、关联查询                              │
│  ├── 窗口函数 RANK, LEAD, LAG, SUM OVER                    │
│  ├── 事务与锁 COMMIT, ROLLBACK, LOCK                       │
│  ├── 视图与存储过程                                         │
│  └── 索引与查询优化                                         │
├─────────────────────────────────────────────────────────────┤
│  高级 (3-6个月)                                              │
│  ├── 数据库设计 范式、分库分表                              │
│  ├── 性能调优 执行计划分析、慢查询优化                      │
│  ├── 高并发控制 锁优化、连接池                              │
│  └── 安全防护 SQL注入、数据加密                            │
├─────────────────────────────────────────────────────────────┤
│  专家 (持续学习)                                             │
│  ├── 分布式数据库 TiDB, CockroachDB                        │
│  ├── NewSQL 与 HTAP                                         │
│  ├── 数据库内核开发                                         │
│  └── 行业解决方案设计                                       │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
