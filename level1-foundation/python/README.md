# Python 编程 - 从零基础到专家

## 目录

- [第一章：Python 概述](#第一章python-概述)
- [第二章：环境搭建与基础语法](#第二章环境搭建与基础语法)
- [第三章：数据类型与数据结构](#第三章数据类型与数据结构)
- [第四章：流程控制](#第四章流程控制)
- [第五章：函数与模块](#第五章函数与模块)
- [第六章：面向对象编程](#第六章面向对象编程)
- [第七章：文件操作与异常处理](#第七章文件操作与异常处理)
- [第八章：数据处理库](#第八章数据处理库)
- [第九章：并发编程](#第九章并发编程)
- [第十章：Python 内部原理](#第十章python-内部原理)
- [第十一章：性能优化](#第十一章性能优化)
- [第十二章：最佳实践与工程化](#第十二章最佳实践与工程化)

---

## 第一章：Python 概述

### 1.1 什么是 Python？

Python 是一种解释型、面向对象、动态类型的高级编程语言。由 Guido van Rossum 于 1991 年发布。

```
Python 特点
┌─────────────────────────────────────────────────────────────┐
│                      Python 核心特点                         │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  1. 简洁易读                                                 │
│     ├── 语法简洁，接近自然语言                               │
│     ├── 强制缩进，代码结构清晰                               │
│     └── "人生苦短，我用Python"                               │
│                                                             │
│  2. 解释型语言                                               │
│     ├── 无需编译，直接运行                                   │
│     ├── 跨平台兼容性好                                      │
│     └── 开发效率高                                          │
│                                                             │
│  3. 动态类型                                                 │
│     ├── 变量无需声明类型                                     │
│     ├── 运行时类型检查                                      │
│     └── 灵活性高                                            │
│                                                             │
│  4. 面向对象                                                 │
│     ├── 一切皆对象                                          │
│     ├── 支持类、继承、多态                                   │
│     └── 丰富的标准库                                        │
│                                                             │
│  5. 丰富的生态系统                                           │
│     ├── PyPI 拥有 40万+ 包                                   │
│     ├── 数据科学、AI、Web开发全覆盖                          │
│     └── 社区活跃，文档完善                                   │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 1.2 Python 解决什么问题？

| 领域 | 应用场景 | 主要库/框架 |
|------|----------|-------------|
| **数据科学** | 数据分析、可视化 | Pandas, NumPy, Matplotlib |
| **机器学习** | 模型训练、预测 | Scikit-learn, TensorFlow, PyTorch |
| **Web开发** | 后端服务 | Django, Flask, FastAPI |
| **自动化** | 脚本、爬虫 | Selenium, BeautifulSoup, Scrapy |
| **大数据** | ETL、数据处理 | PySpark, Dask, Airflow |
| **DevOps** | 运维自动化 | Ansible, Fabric |

### 1.3 Python 版本选择

```
Python 版本对比
┌─────────────────────────────────────────────────────────────┐
│  版本      │  状态        │  特点            │  推荐度      │
├─────────────────────────────────────────────────────────────┤
│  Python 2.7 │  已停止维护   │  历史遗留项目    │  不推荐     │
│  Python 3.8 │  安全维护     │  稳定版          │  推荐       │
│  Python 3.9 │  活跃维护     │  新特性          │  推荐       │
│  Python 3.10│  活跃维护     │  模式匹配        │  推荐       │
│  Python 3.11│  最新稳定     │  性能提升        │  强烈推荐   │
│  Python 3.12│  最新版本     │  更多优化        │  尝鲜       │
└─────────────────────────────────────────────────────────────┘
```

### 1.4 技术优缺点

**优点：**
- 语法简洁，学习曲线平缓
- 开发效率高，代码量少
- 生态系统丰富，库覆盖全面
- 跨平台，可移植性好
- 社区活跃，文档完善

**缺点：**
- 运行速度较慢（解释型语言通病）
- GIL 限制多线程性能
- 移动端开发支持较弱
- 内存占用相对较高

---

## 第二章：环境搭建与基础语法

### 2.1 环境搭建

```bash
# 方式1: 官方安装
# 下载: https://www.python.org/downloads/

# 方式2: Anaconda（推荐数据科学）
# 下载: https://www.anaconda.com/download/

# 方式3: pyenv（多版本管理）
curl https://pyenv.run | bash
pyenv install 3.11.0
pyenv global 3.11.0

# 虚拟环境
python -m venv myenv
source myenv/bin/activate  # Linux/Mac
myenv\Scripts\activate     # Windows

# pip 包管理
pip install package_name
pip install -r requirements.txt
pip freeze > requirements.txt
```

### 2.2 基础语法

```python
# 注释
# 单行注释
"""
多行注释
使用三引号
"""

# 变量命名规则
# 1. 只能包含字母、数字、下划线
# 2. 不能以数字开头
# 3. 区分大小写
# 4. 不能使用关键字

# 变量定义
name = "Python"              # 字符串
age = 30                     # 整数
pi = 3.14159                 # 浮点数
is_active = True             # 布尔值

# 多重赋值
a, b, c = 1, 2, 3

# 交换变量
a, b = b, a

# 输入输出
name = input("请输入姓名: ")
print(f"你好, {name}!")

# 格式化输出
print("姓名: {}, 年龄: {}".format(name, age))
print(f"姓名: {name}, 年龄: {age}")  # f-string (推荐)

# 运算符
+    # 加
-    # 减
*    # 乘
/    # 除（浮点）
//   # 整除
%    # 取余
**   # 幂运算

# 比较运算符
==   # 等于
!=   # 不等于
>    # 大于
<    # 小于
>=   # 大于等于
<=   # 小于等于

# 逻辑运算符
and  # 与
or   # 或
not  # 非

# 成员运算符
in      # 在...中
not in  # 不在...中

# 身份运算符
is      # 是同一个对象
is not  # 不是同一个对象
```

### 2.3 编码规范 (PEP 8)

```python
# 缩进：4个空格
def function():
    if True:
        print("Hello")

# 行长度：不超过79字符
# 长行换行
long_string = (
    "这是一个很长的字符串，"
    "需要换行处理"
)

# 空行
# 类之间：2个空行
# 方法之间：1个空行

# 导入
import os
import sys
from datetime import datetime

# 命名约定
# 变量/函数：小写+下划线
my_variable = 1
def my_function():
    pass

# 类：大驼峰
class MyClass:
    pass

# 常量：全大写+下划线
MAX_SIZE = 100

# 私有变量：单下划线前缀
_private_var = 1
```

---

## 第三章：数据类型与数据结构

### 3.1 基本数据类型

```python
# 数值类型
integer = 42                 # 整数
float_num = 3.14159          # 浮点数
complex_num = 3 + 4j         # 复数

# 类型转换
int("42")                    # 字符串转整数
float("3.14")                # 字符串转浮点
str(42)                      # 整数转字符串

# 数值运算
abs(-5)                      # 绝对值: 5
round(3.14159, 2)            # 四舍五入: 3.14
pow(2, 10)                   # 幂运算: 1024
divmod(10, 3)                # 商和余数: (3, 1)

# 字符串
s = "Hello, Python!"

# 字符串操作
s[0]                         # 索引: 'H'
s[0:5]                       # 切片: 'Hello'
s[-6:]                       # 负索引: 'Python'
len(s)                       # 长度: 14

# 字符串方法
s.lower()                    # 小写
s.upper()                    # 大写
s.strip()                    # 去除首尾空格
s.split(",")                 # 分割
",".join(['a', 'b'])         # 连接
s.replace("Python", "World") # 替换
s.find("Python")             # 查找位置
s.startswith("Hello")        # 开头判断
s.endswith("!")              # 结尾判断

# 字符串格式化
name, age = "Alice", 25
f"Name: {name}, Age: {age}"  # f-string (推荐)
"Name: {}, Age: {}".format(name, age)  # format
"Name: %s, Age: %d" % (name, age)      # 旧式格式化

# 布尔类型
True, False
bool(0)                      # False
bool("")                     # False
bool([])                     # False
bool(None)                   # False
```

### 3.2 列表 (List)

```python
# 列表定义
lst = [1, 2, 3, 4, 5]
lst = list(range(5))         # [0, 1, 2, 3, 4]

# 列表操作
lst.append(6)                # 追加元素
lst.extend([7, 8])           # 扩展列表
lst.insert(0, 0)             # 插入元素
lst.remove(3)                # 删除元素
lst.pop()                    # 弹出最后一个
lst.pop(0)                   # 弹出指定位置
lst.clear()                  # 清空列表

# 列表访问
lst[0]                       # 第一个元素
lst[-1]                      # 最后一个元素
lst[1:4]                     # 切片
lst[::2]                     # 步长切片

# 列表方法
lst.index(3)                 # 查找索引
lst.count(2)                 # 统计次数
lst.sort()                   # 排序（原地）
lst.reverse()                # 反转（原地）
sorted(lst)                  # 排序（新列表）

# 列表推导式
squares = [x**2 for x in range(10)]
evens = [x for x in range(10) if x % 2 == 0]
matrix = [[i+j for j in range(3)] for i in range(3)]
```

### 3.3 元组 (Tuple)

```python
# 元组定义（不可变）
t = (1, 2, 3)
t = 1, 2, 3                  # 可省略括号
single = (1,)                # 单元素元组需要逗号

# 元组操作
t[0]                         # 索引访问
t[1:3]                       # 切片
len(t)                       # 长度

# 元组解包
a, b, c = t
a, *rest = t                 # 扩展解包

# 命名元组
from collections import namedtuple
Point = namedtuple('Point', ['x', 'y'])
p = Point(1, 2)
p.x, p.y                     # 通过名称访问
```

### 3.4 字典 (Dict)

```python
# 字典定义
d = {'name': 'Alice', 'age': 25}
d = dict(name='Alice', age=25)

# 字典操作
d['name']                    # 访问值
d.get('name')                # 安全访问
d.get('gender', 'unknown')   # 默认值
d['city'] = 'Beijing'        # 添加/修改
del d['city']                # 删除
d.pop('age')                 # 弹出
d.popitem()                  # 弹出最后一个

# 字典方法
d.keys()                     # 所有键
d.values()                   # 所有值
d.items()                    # 所有键值对
d.update({'gender': 'F'})    # 更新
d.setdefault('name', 'Bob')  # 设置默认值

# 字典推导式
squares = {x: x**2 for x in range(5)}
# {0: 0, 1: 1, 2: 4, 3: 9, 4: 16}

# 遍历字典
for key, value in d.items():
    print(f"{key}: {value}")
```

### 3.5 集合 (Set)

```python
# 集合定义（无序、唯一）
s = {1, 2, 3}
s = set([1, 2, 2, 3])        # {1, 2, 3}

# 集合操作
s.add(4)                     # 添加元素
s.remove(3)                  # 删除元素（不存在报错）
s.discard(3)                 # 删除元素（不存在不报错）
s.pop()                      # 弹出随机元素

# 集合运算
a = {1, 2, 3}
b = {2, 3, 4}
a | b                        # 并集
a & b                        # 交集
a - b                        # 差集
a ^ b                        # 对称差集

# 集合推导式
evens = {x for x in range(10) if x % 2 == 0}
```

### 3.6 数据结构对比

```
Python 数据结构对比
┌─────────────────────────────────────────────────────────────┐
│  类型   │  可变  │  有序  │  索引  │  允许重复  │  用途      │
├─────────────────────────────────────────────────────────────┤
│  list   │  是    │  是    │  是    │  是       │  序列数据  │
│  tuple  │  否    │  是    │  是    │  是       │  不可变序列│
│  dict   │  是    │  3.7+  │  键    │  键唯一   │  键值映射  │
│  set    │  是    │  否    │  否    │  否       │  去重集合  │
└─────────────────────────────────────────────────────────────┘
```

---

## 第四章：流程控制

### 4.1 条件语句

```python
# if 语句
if condition:
    pass

# if-else
if condition:
    pass
else:
    pass

# if-elif-else
if condition1:
    pass
elif condition2:
    pass
else:
    pass

# 条件表达式（三元运算符）
value = true_value if condition else false_value

# 示例
score = 85
if score >= 90:
    grade = 'A'
elif score >= 80:
    grade = 'B'
elif score >= 70:
    grade = 'C'
else:
    grade = 'D'

# 逻辑运算
if age >= 18 and age < 65:
    print("成年人")

if role in ['admin', 'manager']:
    print("有权限")

# 短路求值
result = a and b    # a为False时，不计算b
result = a or b     # a为True时，不计算b
```

### 4.2 循环语句

```python
# for 循环
for i in range(5):
    print(i)

# 遍历列表
for item in my_list:
    print(item)

# 遍历字典
for key, value in my_dict.items():
    print(f"{key}: {value}")

# 遍历字符串
for char in "Python":
    print(char)

# enumerate
for index, item in enumerate(my_list):
    print(f"{index}: {item}")

# zip 并行遍历
for name, age in zip(names, ages):
    print(f"{name}: {age}")

# while 循环
while condition:
    pass

# 循环控制
break      # 跳出循环
continue   # 跳过本次迭代
pass       # 占位符

# 循环 else
for i in range(5):
    if i == 10:
        break
else:
    print("循环正常结束")

# 示例：查找元素
for item in my_list:
    if item == target:
        print("找到了")
        break
else:
    print("没找到")
```

### 4.3 异常处理

```python
# try-except
try:
    result = 10 / 0
except ZeroDivisionError:
    print("除零错误")

# 捕获多种异常
try:
    # 可能出错的代码
    pass
except (TypeError, ValueError) as e:
    print(f"错误: {e}")

# try-except-else-finally
try:
    result = risky_operation()
except SomeError as e:
    handle_error(e)
else:
    # 无异常时执行
    process_result(result)
finally:
    # 始终执行
    cleanup()

# 抛出异常
raise ValueError("无效的值")

# 自定义异常
class MyError(Exception):
    def __init__(self, message):
        self.message = message
        super().__init__(self.message)

# 上下文管理器
with open('file.txt', 'r') as f:
    content = f.read()
```

---

## 第五章：函数与模块

### 5.1 函数定义

```python
# 基本函数
def greet(name):
    """问候函数"""  # 文档字符串
    return f"Hello, {name}!"

# 调用函数
message = greet("Alice")

# 无返回值函数
def log(message):
    print(message)
    # 隐式返回 None

# 多返回值
def get_stats(numbers):
    return min(numbers), max(numbers), sum(numbers)

min_val, max_val, total = get_stats([1, 2, 3, 4, 5])
```

### 5.2 参数类型

```python
# 位置参数
def add(a, b):
    return a + b

# 默认参数
def greet(name, greeting="Hello"):
    return f"{greeting}, {name}!"

# 关键字参数
greet(name="Alice", greeting="Hi")

# 可变位置参数
def sum_all(*args):
    return sum(args)

sum_all(1, 2, 3, 4, 5)        # 15

# 可变关键字参数
def print_info(**kwargs):
    for key, value in kwargs.items():
        print(f"{key}: {value}")

print_info(name="Alice", age=25)

# 混合参数（顺序：位置 -> 默认 -> *args -> **kwargs）
def func(a, b, c=3, *args, **kwargs):
    pass

# 仅位置参数 (Python 3.8+)
def greet(name, /, greeting="Hello"):
    return f"{greeting}, {name}!"

greet("Alice")                # 正确
greet("Alice", greeting="Hi") # 正确
greet(name="Alice")           # 错误

# 仅关键字参数
def func(a, *, b):
    pass

func(1, b=2)                  # 正确
func(1, 2)                    # 错误
```

### 5.3 高级函数特性

```python
# 匿名函数 (Lambda)
square = lambda x: x ** 2
add = lambda a, b: a + b

# 高阶函数
numbers = [1, 2, 3, 4, 5]

# map
squares = list(map(lambda x: x**2, numbers))

# filter
evens = list(filter(lambda x: x % 2 == 0, numbers))

# reduce
from functools import reduce
total = reduce(lambda a, b: a + b, numbers)

# 闭包
def outer(x):
    def inner(y):
        return x + y
    return inner

add_five = outer(5)
add_five(3)                   # 8

# 装饰器
def timer(func):
    import time
    def wrapper(*args, **kwargs):
        start = time.time()
        result = func(*args, **kwargs)
        end = time.time()
        print(f"耗时: {end - start:.2f}秒")
        return result
    return wrapper

@timer
def slow_function():
    import time
    time.sleep(1)

# 生成器
def countdown(n):
    while n > 0:
        yield n
        n -= 1

for i in countdown(5):
    print(i)

# 生成器表达式
squares = (x**2 for x in range(10))
```

### 5.4 模块与包

```python
# 导入模块
import math
math.sqrt(16)

# 导入特定函数
from math import sqrt, pi

# 别名
import numpy as np
from pandas import DataFrame as DF

# 导入所有（不推荐）
from math import *

# 模块搜索路径
import sys
sys.path

# 创建模块
# my_module.py
def my_function():
    return "Hello from my module"

# 使用模块
import my_module
my_module.my_function()

# 创建包
# my_package/
# ├── __init__.py
# ├── module1.py
# └── module2.py

from my_package import module1
from my_package.module1 import my_function

# __init__.py
# 包初始化文件，可以为空或包含初始化代码
```

---

## 第六章：面向对象编程

### 6.1 类与对象

```python
# 定义类
class Person:
    """人员类"""
    
    # 类属性
    species = "Human"
    
    # 构造方法
    def __init__(self, name, age):
        # 实例属性
        self.name = name
        self.age = age
    
    # 实例方法
    def greet(self):
        return f"Hello, I'm {self.name}"
    
    # 类方法
    @classmethod
    def from_birth_year(cls, name, birth_year):
        age = 2024 - birth_year
        return cls(name, age)
    
    # 静态方法
    @staticmethod
    def is_adult(age):
        return age >= 18

# 创建对象
person = Person("Alice", 25)

# 访问属性和方法
print(person.name)
print(person.greet())

# 类方法创建对象
person2 = Person.from_birth_year("Bob", 1990)

# 静态方法
Person.is_adult(20)           # True
```

### 6.2 继承

```python
# 父类
class Animal:
    def __init__(self, name):
        self.name = name
    
    def speak(self):
        raise NotImplementedError

# 子类
class Dog(Animal):
    def speak(self):
        return f"{self.name} says Woof!"

class Cat(Animal):
    def speak(self):
        return f"{self.name} says Meow!"

# 多重继承
class A:
    def method(self):
        return "A"

class B:
    def method(self):
        return "B"

class C(A, B):  # MRO: C -> A -> B
    pass

# super() 调用父类方法
class Child(Parent):
    def __init__(self, name, grade):
        super().__init__(name)
        self.grade = grade
```

### 6.3 封装与多态

```python
class BankAccount:
    def __init__(self, balance):
        self.__balance = balance  # 私有属性
    
    def deposit(self, amount):
        if amount > 0:
            self.__balance += amount
    
    def withdraw(self, amount):
        if 0 < amount <= self.__balance:
            self.__balance -= amount
            return amount
        return 0
    
    def get_balance(self):
        return self.__balance

# 属性装饰器
class Circle:
    def __init__(self, radius):
        self._radius = radius
    
    @property
    def radius(self):
        return self._radius
    
    @radius.setter
    def radius(self, value):
        if value > 0:
            self._radius = value
        else:
            raise ValueError("半径必须为正数")
    
    @property
    def area(self):
        return 3.14159 * self._radius ** 2

circle = Circle(5)
print(circle.radius)          # 5
print(circle.area)            # 78.54
circle.radius = 10
```

### 6.4 魔术方法

```python
class Vector:
    def __init__(self, x, y):
        self.x = x
        self.y = y
    
    # 字符串表示
    def __str__(self):
        return f"Vector({self.x}, {self.y})"
    
    def __repr__(self):
        return f"Vector({self.x}, {self.y})"
    
    # 运算符重载
    def __add__(self, other):
        return Vector(self.x + other.x, self.y + other.y)
    
    def __sub__(self, other):
        return Vector(self.x - other.x, self.y - other.y)
    
    def __mul__(self, scalar):
        return Vector(self.x * scalar, self.y * scalar)
    
    # 比较运算符
    def __eq__(self, other):
        return self.x == other.x and self.y == other.y
    
    def __lt__(self, other):
        return self.magnitude() < other.magnitude()
    
    # 长度
    def __len__(self):
        return 2
    
    # 索引访问
    def __getitem__(self, index):
        if index == 0:
            return self.x
        elif index == 1:
            return self.y
        raise IndexError("Index out of range")
    
    # 可迭代
    def __iter__(self):
        yield self.x
        yield self.y
    
    # 上下文管理器
    def __enter__(self):
        print("进入上下文")
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        print("退出上下文")
        return False

v1 = Vector(1, 2)
v2 = Vector(3, 4)
v3 = v1 + v2                  # Vector(4, 6)
```

---

## 第七章：文件操作与异常处理

### 7.1 文件读写

```python
# 读取文件
# 方式1: 手动关闭
f = open('file.txt', 'r')
content = f.read()
f.close()

# 方式2: with 语句（推荐）
with open('file.txt', 'r') as f:
    content = f.read()

# 逐行读取
with open('file.txt', 'r') as f:
    for line in f:
        print(line.strip())

# 读取所有行
with open('file.txt', 'r') as f:
    lines = f.readlines()

# 写入文件
with open('output.txt', 'w') as f:
    f.write("Hello, World!\n")
    f.writelines(["Line 1\n", "Line 2\n"])

# 追加写入
with open('output.txt', 'a') as f:
    f.write("Appended line\n")

# 文件模式
# 'r'  - 只读
# 'w'  - 写入（覆盖）
# 'a'  - 追加
# 'x'  - 创建（文件存在则报错）
# 'b'  - 二进制模式
# '+'  - 读写模式
```

### 7.2 文件路径操作

```python
import os
from pathlib import Path

# os.path 模块
os.path.exists('file.txt')           # 是否存在
os.path.isfile('file.txt')           # 是否是文件
os.path.isdir('dir')                 # 是否是目录
os.path.join('dir', 'file.txt')      # 路径拼接
os.path.basename('/path/to/file.txt') # 文件名
os.path.dirname('/path/to/file.txt')  # 目录名
os.path.splitext('file.txt')         # 分割扩展名

# pathlib 模块（推荐）
path = Path('dir/subdir/file.txt')
path.exists()
path.is_file()
path.name                           # 文件名
path.stem                           # 文件名（无扩展名）
path.suffix                         # 扩展名
path.parent                         # 父目录
path.mkdir(parents=True, exist_ok=True)  # 创建目录
path.unlink()                       # 删除文件

# 遍历目录
for file in Path('.').glob('*.py'):
    print(file)

for file in Path('.').rglob('*.py'):  # 递归
    print(file)
```

### 7.3 JSON 与序列化

```python
import json

# JSON 操作
data = {
    'name': 'Alice',
    'age': 25,
    'skills': ['Python', 'SQL']
}

# 序列化
json_str = json.dumps(data, indent=2, ensure_ascii=False)

# 反序列化
data = json.loads(json_str)

# 文件操作
with open('data.json', 'w') as f:
    json.dump(data, f, indent=2)

with open('data.json', 'r') as f:
    data = json.load(f)

# pickle 序列化（Python 对象）
import pickle

with open('data.pkl', 'wb') as f:
    pickle.dump(data, f)

with open('data.pkl', 'rb') as f:
    data = pickle.load(f)
```

---

## 第八章：数据处理库

### 8.1 NumPy 基础

```python
import numpy as np

# 创建数组
arr = np.array([1, 2, 3, 4, 5])
arr2d = np.array([[1, 2, 3], [4, 5, 6]])

# 特殊数组
np.zeros((3, 3))              # 全零
np.ones((3, 3))               # 全一
np.eye(3)                     # 单位矩阵
np.arange(0, 10, 2)           # 等差数列
np.linspace(0, 1, 5)          # 等分数列
np.random.randn(3, 3)         # 正态分布随机

# 数组属性
arr.shape                     # 形状
arr.ndim                      # 维度
arr.dtype                     # 数据类型
arr.size                      # 元素个数

# 数组操作
arr.reshape(3, 2)             # 改变形状
arr.flatten()                 # 展平
arr.T                         # 转置

# 索引和切片
arr[0]                        # 第一个元素
arr[1:4]                      # 切片
arr2d[0, 1]                   # 二维索引
arr2d[:, 0]                   # 第一列
arr[arr > 2]                  # 布尔索引

# 数学运算
arr + 1
arr * 2
arr ** 2
np.sqrt(arr)
np.exp(arr)
np.log(arr)
np.sum(arr)
np.mean(arr)
np.std(arr)
np.max(arr)
np.min(arr)

# 矩阵运算
np.dot(arr1, arr2)            # 矩阵乘法
arr1 @ arr2                   # 矩阵乘法（Python 3.5+）
np.linalg.inv(arr)            # 逆矩阵
np.linalg.det(arr)            # 行列式
```

### 8.2 Pandas 基础

```python
import pandas as pd

# 创建 Series
s = pd.Series([1, 2, 3, 4, 5], index=['a', 'b', 'c', 'd', 'e'])

# 创建 DataFrame
df = pd.DataFrame({
    'name': ['Alice', 'Bob', 'Charlie'],
    'age': [25, 30, 35],
    'city': ['Beijing', 'Shanghai', 'Guangzhou']
})

# 读取数据
df = pd.read_csv('data.csv')
df = pd.read_excel('data.xlsx')
df = pd.read_json('data.json')
df = pd.read_sql('SELECT * FROM table', connection)

# 查看数据
df.head()                     # 前5行
df.tail()                     # 后5行
df.info()                     # 数据信息
df.describe()                 # 统计描述
df.shape                      # 形状
df.columns                    # 列名
df.dtypes                     # 数据类型

# 选择数据
df['name']                    # 选择列
df[['name', 'age']]           # 选择多列
df.loc[0]                     # 按标签选择行
df.loc[0, 'name']             # 按标签选择单元格
df.iloc[0]                    # 按位置选择行
df.iloc[0, 0]                 # 按位置选择单元格

# 过滤数据
df[df['age'] > 25]
df[(df['age'] > 25) & (df['city'] == 'Beijing')]
df[df['name'].str.contains('A')]
df[df['city'].isin(['Beijing', 'Shanghai'])]

# 数据处理
df['new_column'] = df['age'] * 2
df.drop('new_column', axis=1, inplace=True)
df.rename(columns={'name': '姓名'}, inplace=True)
df.sort_values('age', ascending=False)
df.drop_duplicates()
df.fillna(0)
df.dropna()

# 分组聚合
df.groupby('city')['age'].mean()
df.groupby('city').agg({
    'age': ['mean', 'max', 'min'],
    'name': 'count'
})

# 合并数据
pd.concat([df1, df2])
pd.merge(df1, df2, on='key')
df1.join(df2, on='key')

# 写入数据
df.to_csv('output.csv', index=False)
df.to_excel('output.xlsx', index=False)
```

---

## 第九章：并发编程

### 9.1 多线程

```python
import threading
import time

# 创建线程
def task(name):
    print(f"开始任务: {name}")
    time.sleep(1)
    print(f"完成任务: {name}")

# 方式1: 函数
thread = threading.Thread(target=task, args=("Task1",))
thread.start()
thread.join()

# 方式2: 类
class MyThread(threading.Thread):
    def __init__(self, name):
        super().__init__()
        self.name = name
    
    def run(self):
        print(f"执行: {self.name}")

thread = MyThread("Task1")
thread.start()

# 线程同步
lock = threading.Lock()

def safe_increment(counter):
    with lock:
        counter['value'] += 1

# 线程池
from concurrent.futures import ThreadPoolExecutor

with ThreadPoolExecutor(max_workers=5) as executor:
    futures = [executor.submit(task, f"Task{i}") for i in range(10)]
    for future in futures:
        result = future.result()
```

### 9.2 多进程

```python
import multiprocessing
from concurrent.futures import ProcessPoolExecutor

def cpu_intensive_task(n):
    return sum(i * i for i in range(n))

# 创建进程
process = multiprocessing.Process(target=cpu_intensive_task, args=(1000000,))
process.start()
process.join()

# 进程池
with ProcessPoolExecutor(max_workers=4) as executor:
    results = list(executor.map(cpu_intensive_task, range(1000000, 1000010)))

# 共享内存
value = multiprocessing.Value('i', 0)
array = multiprocessing.Array('i', [0] * 10)

# 进程间通信
queue = multiprocessing.Queue()
queue.put("message")
msg = queue.get()
```

### 9.3 异步编程

```python
import asyncio

# 协程
async def fetch_data(url):
    print(f"获取: {url}")
    await asyncio.sleep(1)  # 模拟IO
    return f"数据来自 {url}"

# 运行协程
async def main():
    result = await fetch_data("https://example.com")
    print(result)

asyncio.run(main())

# 并发执行多个协程
async def main():
    tasks = [
        fetch_data(f"https://api{i}.example.com")
        for i in range(5)
    ]
    results = await asyncio.gather(*tasks)
    print(results)

asyncio.run(main())

# 异步上下文管理器
class AsyncContextManager:
    async def __aenter__(self):
        print("进入")
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        print("退出")

async def main():
    async with AsyncContextManager() as manager:
        print("处理中")

# 异步迭代器
async def async_range(n):
    for i in range(n):
        await asyncio.sleep(0.1)
        yield i

async def main():
    async for i in async_range(5):
        print(i)
```

### 9.4 并发模型对比

```
Python 并发模型对比
┌─────────────────────────────────────────────────────────────┐
│  模型      │  适用场景          │  优点          │  缺点    │
├─────────────────────────────────────────────────────────────┤
│  多线程    │  IO密集型任务      │  轻量级        │  GIL限制 │
│  多进程    │  CPU密集型任务     │  真正并行      │  开销大  │
│  协程      │  高并发IO任务      │  高效、轻量    │  需要异步│
└─────────────────────────────────────────────────────────────┘
```

---

## 第十章：Python 内部原理

### 10.1 Python 解释器

```
Python 执行流程
┌─────────────────────────────────────────────────────────────┐
│  源代码 (.py)                                                │
│       │                                                     │
│       ▼                                                     │
│  词法分析 (Lexer)                                            │
│       │                                                     │
│       ▼                                                     │
│  语法分析 (Parser)                                           │
│       │                                                     │
│       ▼                                                     │
│  抽象语法树 (AST)                                            │
│       │                                                     │
│       ▼                                                     │
│  字节码编译 (Compiler)                                       │
│       │                                                     │
│       ▼                                                     │
│  字节码 (.pyc)                                               │
│       │                                                     │
│       ▼                                                     │
│  Python 虚拟机 (PVM)                                         │
│       │                                                     │
│       ▼                                                     │
│  机器码执行                                                  │
└─────────────────────────────────────────────────────────────┘
```

### 10.2 内存管理

```
Python 内存管理
┌─────────────────────────────────────────────────────────────┐
│                      内存管理架构                            │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  1. 引用计数                                                 │
│     ├── 每个对象都有引用计数                                 │
│     ├── 引用为0时回收                                       │
│     └── 实时回收，效率高                                    │
│                                                             │
│  2. 垃圾回收 (GC)                                            │
│     ├── 解决循环引用问题                                    │
│     ├── 分代回收策略                                        │
│     │   ├── 第0代: 新对象                                   │
│     │   ├── 第1代: 存活一次GC                               │
│     │   └── 第2代: 长期存活对象                             │
│     └── 阈值触发回收                                        │
│                                                             │
│  3. 内存池                                                   │
│     ├── pymalloc: 小对象内存池                              │
│     ├── 大对象直接使用系统内存                              │
│     └── 减少内存碎片                                        │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

```python
import sys
import gc

# 查看引用计数
a = [1, 2, 3]
sys.getrefcount(a)            # 2 (变量a + getrefcount参数)

# 手动垃圾回收
gc.collect()

# 查看垃圾回收状态
gc.get_stats()

# 禁用/启用垃圾回收
gc.disable()
gc.enable()
```

### 10.3 GIL (全局解释器锁)

```
GIL 影响
┌─────────────────────────────────────────────────────────────┐
│  GIL (Global Interpreter Lock)                               │
│                                                             │
│  作用:                                                       │
│  ├── 保证同一时刻只有一个线程执行Python字节码                │
│  └── 简化内存管理，避免竞态条件                              │
│                                                             │
│  影响:                                                       │
│  ├── 多线程无法利用多核CPU                                  │
│  ├── CPU密集型任务性能受限                                  │
│  └── IO密集型任务影响较小                                   │
│                                                             │
│  解决方案:                                                   │
│  ├── 使用多进程替代多线程                                   │
│  ├── 使用C扩展释放GIL                                       │
│  ├── 使用协程处理IO密集型任务                               │
│  └── 使用其他解释器 (PyPy, Jython)                          │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

---

## 第十一章：性能优化

### 11.1 性能分析

```python
import time
import timeit
import cProfile
import pstats

# time 模块
start = time.time()
# 代码块
end = time.time()
print(f"耗时: {end - start}秒")

# timeit 模块
timeit.timeit('sum(range(1000))', number=10000)

# cProfile 性能分析
cProfile.run('my_function()')

# 详细分析
profiler = cProfile.Profile()
profiler.enable()
# 代码块
profiler.disable()
stats = pstats.Stats(profiler)
stats.sort_stats('cumulative')
stats.print_stats(10)
```

### 11.2 优化技巧

```python
# 1. 使用内置函数和库
# 慢
result = []
for i in range(1000):
    result.append(i * 2)

# 快
result = [i * 2 for i in range(1000)]
result = list(map(lambda x: x * 2, range(1000)))

# 2. 使用生成器
# 慢（内存占用大）
result = [i * 2 for i in range(1000000)]

# 快（内存占用小）
result = (i * 2 for i in range(1000000))

# 3. 避免全局变量
# 慢
global_var = 10
def func():
    return global_var * 2

# 快
def func(local_var):
    return local_var * 2

# 4. 使用集合代替列表进行成员检查
# 慢
my_list = list(range(10000))
if 5000 in my_list:  # O(n)
    pass

# 快
my_set = set(range(10000))
if 5000 in my_set:  # O(1)
    pass

# 5. 字符串拼接
# 慢
result = ""
for s in strings:
    result += s

# 快
result = "".join(strings)

# 6. 使用缓存
from functools import lru_cache

@lru_cache(maxsize=128)
def fibonacci(n):
    if n < 2:
        return n
    return fibonacci(n-1) + fibonacci(n-2)

# 7. 使用 NumPy 进行数值计算
import numpy as np

# 慢
result = [x * 2 for x in range(1000000)]

# 快
result = np.arange(1000000) * 2
```

### 11.3 Cython 加速

```python
# example.pyx
def sum_squares(int n):
    cdef int i
    cdef long result = 0
    for i in range(n):
        result += i * i
    return result

# setup.py
from setuptools import setup
from Cython.Build import cythonize

setup(
    ext_modules=cythonize("example.pyx")
)

# 编译
# python setup.py build_ext --inplace

# 使用
from example import sum_squares
result = sum_squares(1000000)
```

---

## 第十二章：最佳实践与工程化

### 12.1 代码风格

```python
# 使用类型提示 (Python 3.5+)
def greet(name: str) -> str:
    return f"Hello, {name}"

def add(a: int, b: int) -> int:
    return a + b

from typing import List, Dict, Optional

def process(items: List[int]) -> Dict[str, int]:
    return {"sum": sum(items)}

def find_item(items: List[str], target: str) -> Optional[int]:
    try:
        return items.index(target)
    except ValueError:
        return None

# 使用 dataclass (Python 3.7+)
from dataclasses import dataclass
from typing import List

@dataclass
class Person:
    name: str
    age: int
    skills: List[str] = None
    
    def __post_init__(self):
        if self.skills is None:
            self.skills = []

# 使用 Enum
from enum import Enum, auto

class Status(Enum):
    PENDING = auto()
    APPROVED = auto()
    REJECTED = auto()
```

### 12.2 测试

```python
# unittest
import unittest

class TestMathOperations(unittest.TestCase):
    def setUp(self):
        self.data = [1, 2, 3, 4, 5]
    
    def test_sum(self):
        self.assertEqual(sum(self.data), 15)
    
    def test_max(self):
        self.assertEqual(max(self.data), 5)
    
    def tearDown(self):
        pass

if __name__ == '__main__':
    unittest.main()

# pytest
import pytest

def test_sum():
    assert sum([1, 2, 3]) == 6

def test_max():
    assert max([1, 2, 3]) == 3

@pytest.fixture
def sample_data():
    return [1, 2, 3, 4, 5]

def test_with_fixture(sample_data):
    assert len(sample_data) == 5

# 参数化测试
@pytest.mark.parametrize("input,expected", [
    (1, 1),
    (2, 4),
    (3, 9),
])
def test_square(input, expected):
    assert input ** 2 == expected
```

### 12.3 项目结构

```
project/
├── src/
│   ├── __init__.py
│   ├── module1.py
│   ├── module2.py
│   └── subpackage/
│       ├── __init__.py
│       └── module3.py
├── tests/
│   ├── __init__.py
│   ├── test_module1.py
│   └── test_module2.py
├── docs/
│   └── index.md
├── requirements.txt
├── setup.py
├── pyproject.toml
├── README.md
└── .gitignore
```

### 12.4 虚拟环境与依赖管理

```bash
# venv
python -m venv venv
source venv/bin/activate

# pip
pip install package
pip freeze > requirements.txt
pip install -r requirements.txt

# poetry (推荐)
poetry init
poetry add package
poetry install

# pipenv
pipenv install package
pipenv install --dev pytest
pipenv shell
```

---

## 学习路径总结

```
Python 学习路径
┌─────────────────────────────────────────────────────────────┐
│  初级 (1-2个月)                                              │
│  ├── 基础语法与数据类型                                      │
│  ├── 流程控制与函数                                          │
│  ├── 文件操作                                                │
│  └── 模块使用                                                │
├─────────────────────────────────────────────────────────────┤
│  中级 (2-3个月)                                              │
│  ├── 面向对象编程                                            │
│  ├── 异常处理                                                │
│  ├── 常用标准库                                              │
│  └── 第三方库使用                                            │
├─────────────────────────────────────────────────────────────┤
│  高级 (3-6个月)                                              │
│  ├── 并发编程                                                │
│  ├── 性能优化                                                │
│  ├── 设计模式                                                │
│  └── 测试与调试                                              │
├─────────────────────────────────────────────────────────────┤
│  专家 (持续学习)                                             │
│  ├── Python 内部原理                                         │
│  ├── C扩展开发                                               │
│  ├── 大型项目架构                                            │
│  └── 领域专精（数据科学/Web/AI）                             │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
