# Linux 基础 - 从零基础到专家

## 目录

- [第一章：Linux 概述](#第一章linux-概述)
- [第二章：Linux 安装与环境配置](#第二章linux-安装与环境配置)
- [第三章：文件系统与目录结构](#第三章文件系统与目录结构)
- [第四章：基础命令详解](#第四章基础命令详解)
- [第五章：用户与权限管理](#第五章用户与权限管理)
- [第六章：进程管理](#第六章进程管理)
- [第七章：Shell 脚本编程](#第七章shell-脚本编程)
- [第八章：网络配置与管理](#第八章网络配置与管理)
- [第九章：系统管理与监控](#第九章系统管理与监控)
- [第十章：Linux 内核原理](#第十章linux-内核原理)
- [第十一章：性能调优](#第十一章性能调优)
- [第十二章：最佳实践与生产环境](#第十二章最佳实践与生产环境)

---

## 第一章：Linux 概述

### 1.1 什么是 Linux？

Linux 是一种自由和开放源代码的类 UNIX 操作系统。该操作系统的内核由林纳斯·托瓦兹（Linus Torvalds）在 1991 年首次发布。

```
Linux 系统架构
┌─────────────────────────────────────────────────────────────┐
│                      用户空间 (User Space)                   │
│  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐           │
│  │  应用程序   │ │  系统库     │ │  Shell      │           │
│  │  (Apps)     │ │  (Libs)     │ │  (bash/zsh) │           │
│  └─────────────┘ └─────────────┘ └─────────────┘           │
├─────────────────────────────────────────────────────────────┤
│                    系统调用接口 (System Calls)               │
├─────────────────────────────────────────────────────────────┤
│                      内核空间 (Kernel Space)                 │
│  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐           │
│  │  进程管理   │ │  内存管理   │ │  文件系统   │           │
│  │  (Process)  │ │  (Memory)   │ │  (VFS)      │           │
│  └─────────────┘ └─────────────┘ └─────────────┘           │
│  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐           │
│  │  设备驱动   │ │  网络协议栈 │ │  IPC        │           │
│  │  (Drivers)  │ │  (Network)  │ │  (Pipe/SHM) │           │
│  └─────────────┘ └─────────────┘ └─────────────┘           │
├─────────────────────────────────────────────────────────────┤
│                      硬件层 (Hardware)                       │
│  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐           │
│  │     CPU     │ │    内存     │ │    磁盘     │           │
│  └─────────────┘ └─────────────┘ └─────────────┘           │
└─────────────────────────────────────────────────────────────┘
```

### 1.2 Linux 解决什么问题？

| 问题领域 | Linux 解决方案 | 实际应用 |
|----------|----------------|----------|
| **服务器操作系统** | 稳定、高效、安全的操作系统 | Web服务器、数据库服务器 |
| **大数据平台基础** | 支持大规模分布式计算 | Hadoop、Spark 集群 |
| **云计算基础设施** | 轻量级、可定制、容器友好 | Docker、Kubernetes |
| **嵌入式系统** | 内核可裁剪、资源占用低 | 路由器、IoT设备 |
| **开发环境** | 丰富的开发工具链 | 编译、调试、版本控制 |

### 1.3 Linux 发行版对比

| 发行版 | 特点 | 适用场景 | 包管理器 |
|--------|------|----------|----------|
| **CentOS/RHEL** | 企业级稳定、长期支持 | 生产服务器、大数据集群 | yum/dnf |
| **Ubuntu** | 用户友好、社区活跃 | 开发环境、云平台 | apt |
| **Debian** | 稳定性极高、自由软件 | 服务器、嵌入式 | apt |
| **Arch Linux** | 滚动更新、高度可定制 | 高级用户、学习 | pacman |
| **Alpine Linux** | 轻量级、安全 | 容器镜像、Docker | apk |

### 1.4 技术优缺点

**优点：** 开源免费、稳定可靠、安全性高、性能优秀、可定制性强

**缺点：** 学习曲线陡峭、桌面应用生态较弱、部分硬件驱动缺失

---

## 第二章：Linux 安装与环境配置

### 2.1 虚拟机安装步骤

```
安装步骤
┌─────────────────────────────────────────────────────────────┐
│  Step 1: 下载镜像                                            │
│  ├── CentOS: https://www.centos.org/download/               │
│  └── Ubuntu: https://ubuntu.com/download/server             │
├─────────────────────────────────────────────────────────────┤
│  Step 2: 创建虚拟机                                          │
│  ├── 内存: 建议 4GB+                                         │
│  ├── CPU: 建议 2 核+                                         │
│  ├── 磁盘: 建议 50GB+                                        │
│  └── 网络: NAT 或 桥接模式                                   │
├─────────────────────────────────────────────────────────────┤
│  Step 3: 安装系统                                            │
│  ├── 选择语言和时区                                          │
│  ├── 配置分区                                                │
│  ├── 设置 root 密码                                          │
│  └── 创建普通用户                                            │
└─────────────────────────────────────────────────────────────┘
```

### 2.2 磁盘分区方案

```
大数据集群分区方案
┌─────────────────────────────────────────────────────────────┐
│  挂载点      │  大小        │  文件系统  │  说明            │
├─────────────────────────────────────────────────────────────┤
│  /boot      │  1GB         │  ext4     │  引导分区         │
│  /          │  100GB       │  xfs      │  系统分区         │
│  /data      │  剩余空间     │  xfs      │  数据分区         │
│  swap       │  8GB         │  swap     │  交换分区         │
└─────────────────────────────────────────────────────────────┘
```

### 2.3 网络配置

```bash
# CentOS 7+ 网络配置 /etc/sysconfig/network-scripts/ifcfg-ens33
TYPE=Ethernet
BOOTPROTO=static
NAME=ens33
DEVICE=ens33
ONBOOT=yes
IPADDR=192.168.1.100
NETMASK=255.255.255.0
GATEWAY=192.168.1.1
DNS1=8.8.8.8

# Ubuntu 网络配置 /etc/netplan/00-installer-config.yaml
network:
  ethernets:
    ens33:
      addresses:
        - 192.168.1.100/24
      gateway4: 192.168.1.1
      nameservers:
        addresses:
          - 8.8.8.8
  version: 2
```

### 2.4 SSH 免密登录配置

```bash
# 生成密钥对
ssh-keygen -t rsa -b 4096

# 复制公钥到远程主机
ssh-copy-id user@remote_host

# 测试免密登录
ssh user@remote_host
```

---

## 第三章：文件系统与目录结构

### 3.1 Linux 目录结构

```
Linux 标准目录结构 (FHS)
/
├── bin/          # 基本命令二进制文件
├── sbin/         # 系统管理命令
├── boot/         # 启动加载器文件
├── dev/          # 设备文件
├── etc/          # 系统配置文件
├── home/         # 用户主目录
├── lib/          # 共享库文件
├── lib64/        # 64位共享库
├── media/        # 可移动设备挂载点
├── mnt/          # 临时挂载点
├── opt/          # 可选应用软件包
├── proc/         # 内核与进程信息（虚拟文件系统）
├── root/         # root 用户主目录
├── run/          # 运行时数据
├── srv/          # 服务数据
├── sys/          # 系统设备信息
├── tmp/          # 临时文件
├── usr/          # 用户程序
└── var/          # 可变数据（日志等）
```

### 3.2 文件权限详解

```
文件权限结构
┌─────────────────────────────────────────────────────────────┐
│  -rwxr-xr--  1  root  root  1234  Jan 1 12:00  file.txt    │
│  │└──┬──┘│                                                      │
│  │   │   └── 其他用户权限 (r--)                                │
│  │   └────── 组用户权限 (r-x)                                  │
│  └────────── 所有者权限 (rwx)                                  │
│  └─────────── 文件类型 (- 普通文件)                            │
└─────────────────────────────────────────────────────────────┘

权限数字表示法
rwx = 4+2+1 = 7
r-x = 4+0+1 = 5
r-- = 4+0+0 = 4
```

---

## 第四章：基础命令详解

### 4.1 文件操作命令

```bash
# 目录操作
pwd                    # 显示当前工作目录
cd /path/to/dir        # 切换目录
ls -la                 # 列出目录内容（包括隐藏文件）
mkdir -p dir1/dir2     # 创建多级目录
rm -rf dir1            # 递归强制删除目录

# 文件操作
touch file1            # 创建空文件
cp -r dir1 dir2        # 递归复制目录
mv file1 file2         # 重命名/移动
ln -s file1 link1      # 创建软链接

# 文件查看
cat file1              # 显示文件内容
less file1             # 分页显示
head -n 20 file1       # 显示前20行
tail -f file1          # 实时追踪文件末尾
```

### 4.2 文件查找与文本处理

```bash
# 查找
find /path -name "*.txt"           # 按名称查找
find /path -size +100M             # 按大小查找
find /path -mtime -7               # 7天内修改过
grep -r "pattern" /path            # 递归搜索文本

# 文本处理
sort file1                         # 排序
uniq -c file1                      # 去重并统计
awk '{print $1}' file1             # 打印第1列
sed 's/old/new/g' file1            # 替换文本
```

### 4.3 压缩与解压

```bash
# tar 压缩
tar -zcvf archive.tar.gz dir1      # 创建 gzip 压缩
tar -zxvf archive.tar.gz           # 解压 gzip 归档

# zip 压缩
zip -r archive.zip dir1            # 创建 zip 压缩包
unzip archive.zip                  # 解压 zip
```

---

## 第五章：用户与权限管理

### 5.1 用户管理

```bash
# 用户操作
useradd -m -s /bin/bash user1      # 创建用户
usermod -aG docker user1           # 添加附加组
userdel -r user1                   # 删除用户及主目录
passwd user1                       # 设置密码

# 查看用户信息
id user1                           # 显示用户ID信息
whoami                             # 显示当前用户
```

### 5.2 权限管理

```bash
# 修改权限
chmod 755 file1                    # 数字方式
chmod u+x file1                    # 符号方式
chown user1:group1 file1           # 修改所有者和组

# sudo 配置
# /etc/sudoers
user1    ALL=(ALL)       ALL       # user1 可以执行所有命令
```

---

## 第六章：进程管理

### 6.1 进程查看

```bash
ps aux                    # 显示所有进程
top                       # 动态监控进程
htop                      # 增强版 top
pgrep nginx               # 查找进程 PID
pstree                    # 树形显示进程
```

### 6.2 进程控制

```bash
# 后台运行
command &                 # 后台运行
nohup command &           # 忽略 HUP 信号后台运行

# 进程终止
kill PID                  # 正常终止
kill -9 PID               # 强制终止
killall nginx             # 按名称终止
```

### 6.3 进程监控

```bash
uptime                    # 系统负载
free -h                   # 内存使用
vmstat 1                  # 内存、CPU、IO 统计
iostat -x 1               # IO 统计
sar 1 5                   # 系统活动报告
```

---

## 第七章：Shell 脚本编程

### 7.1 基础语法

```bash
#!/bin/bash

# 变量
name="Linux"
echo $name

# 特殊变量
$0          # 脚本名称
$1-$n       # 第1到第n个参数
$#          # 参数个数
$@          # 所有参数
$?          # 上个命令退出状态
$$          # 当前进程 PID
```

### 7.2 流程控制

```bash
# if 条件
if [ $a -gt $b ]; then
    echo "a > b"
fi

# for 循环
for i in {1..5}; do
    echo $i
done

# while 循环
while [ $i -le 5 ]; do
    echo $i
    i=$((i + 1))
done

# case 语句
case $1 in
    start) echo "Starting..." ;;
    stop)  echo "Stopping..." ;;
    *)     echo "Usage: $0 {start|stop}" ;;
esac
```

### 7.3 函数

```bash
# 定义函数
func() {
    echo "Hello, $1"
    return 0
}

# 调用函数
func "World"
```

---

## 第八章：网络配置与管理

### 8.1 网络配置

```bash
# 查看网络接口
ip addr                    # 显示所有接口
ip route                   # 显示路由表

# 主机名配置
hostnamectl set-hostname node1

# hosts 文件 /etc/hosts
192.168.1.100 node1
192.168.1.101 node2
```

### 8.2 网络诊断

```bash
ping -c 4 8.8.8.8          # 测试连通性
traceroute 8.8.8.8         # 路由追踪
netstat -tuln              # 监听端口
ss -tuln                   # socket 统计
curl -I http://example.com # HTTP 请求
dig google.com             # DNS 查询
```

### 8.3 防火墙配置

```bash
# firewalld (CentOS 7+)
firewall-cmd --add-port=80/tcp --permanent
firewall-cmd --reload

# ufw (Ubuntu)
ufw allow 80
ufw enable
```

---

## 第九章：系统管理与监控

### 9.1 服务管理

```bash
# systemctl 命令
systemctl start nginx      # 启动服务
systemctl stop nginx       # 停止服务
systemctl restart nginx    # 重启服务
systemctl status nginx     # 查看状态
systemctl enable nginx     # 开机启动
```

### 9.2 日志管理

```bash
# journalctl 命令
journalctl -u nginx        # 指定服务日志
journalctl -f              # 实时日志
journalctl --since "1 hour ago"  # 最近1小时

# 日志文件位置
/var/log/messages          # 系统主日志
/var/log/secure            # 安全日志
```

### 9.3 定时任务

```bash
# crontab 命令
crontab -l                 # 查看任务
crontab -e                 # 编辑任务

# 时间格式
# *    *    *    *    *    command
# 分   时   日   月   周

# 示例
0 2 * * * /scripts/backup.sh    # 每天凌晨2点备份
*/10 * * * * /scripts/check.sh  # 每10分钟检查
```

### 9.4 软件包管理

```bash
# yum/dnf (CentOS/RHEL)
yum install package        # 安装
yum update                 # 更新所有
yum remove package         # 卸载

# apt (Ubuntu/Debian)
apt update                 # 更新索引
apt install package        # 安装
apt upgrade                # 升级所有
```

---

## 第十章：Linux 内核原理

### 10.1 进程管理原理

```
进程控制块 (PCB - task_struct)
┌─────────────────────────────────────────────────────────────┐
│  进程标识: PID, PPID, 用户/组ID                             │
│  进程状态: RUNNING, INTERRUPTIBLE, STOPPED, ZOMBIE          │
│  调度信息: 优先级, 调度策略, 时间片                          │
│  内存管理: 虚拟地址空间, 页表                                │
│  文件系统: 打开的文件描述符                                  │
│  信号处理: 待处理信号, 信号处理函数                          │
└─────────────────────────────────────────────────────────────┘
```

### 10.2 内存管理原理

```
虚拟内存布局（64位系统）
┌─────────────────────────────────────────────────────────────┐
│  内核空间 (高地址)                    128TB                  │
├─────────────────────────────────────────────────────────────┤
│  用户空间                             128TB                  │
│  ├── 栈 (向下增长)                                          │
│  ├── 内存映射区 (mmap)                                      │
│  ├── 堆 (向上增长)                                          │
│  ├── BSS段 (未初始化全局变量)                               │
│  ├── 数据段 (已初始化全局变量)                              │
│  └── 代码段 (只读)                                          │
└─────────────────────────────────────────────────────────────┘
```

### 10.3 I/O 模型

```
Linux I/O 模型
┌─────────────────────────────────────────────────────────────┐
│  1. 阻塞 I/O (Blocking I/O)                                  │
│  2. 非阻塞 I/O (Non-blocking I/O)                            │
│  3. I/O 多路复用 (select/poll/epoll)                         │
│  4. 信号驱动 I/O (Signal-driven I/O)                         │
│  5. 异步 I/O (Asynchronous I/O)                              │
└─────────────────────────────────────────────────────────────┘
```

---

## 第十一章：性能调优

### 11.1 CPU 调优

```bash
# 查看 CPU 信息
lscpu
cat /proc/cpuinfo

# CPU 性能分析
mpstat 1
pidstat 1
perf top

# CPU 亲和性
taskset -c 0-3 command
```

### 11.2 内存调优

```bash
# 内存调优参数 /etc/sysctl.conf
vm.swappiness = 10               # 交换分区使用倾向
vm.dirty_ratio = 20              # 脏页比例
vm.nr_hugepages = 1024           # 大页内存

# 透明大页
echo never > /sys/kernel/mm/transparent_hugepage/enabled
```

### 11.3 磁盘 I/O 调优

```bash
# I/O 调度器
cat /sys/block/sda/queue/scheduler
echo deadline > /sys/block/sda/queue/scheduler

# 调度器类型
# cfq: 完全公平队列，适合桌面
# deadline: 截止时间调度，适合数据库
# noop: 简单队列，适合SSD
```

### 11.4 网络调优

```bash
# 网络调优参数 /etc/sysctl.conf
net.core.rmem_max = 16777216
net.core.wmem_max = 16777216
net.ipv4.tcp_rmem = 4096 87380 16777216
net.ipv4.tcp_wmem = 4096 65536 16777216
net.ipv4.tcp_congestion_control = bbr
net.core.somaxconn = 65535
net.ipv4.tcp_max_syn_backlog = 65535

# 应用配置
sysctl -p
```

---

## 第十二章：最佳实践与生产环境

### 12.1 安全加固

```bash
# 1. 禁用 root SSH 登录
# /etc/ssh/sshd_config
PermitRootLogin no

# 2. 配置防火墙
firewall-cmd --add-port=22/tcp --permanent
firewall-cmd --reload

# 3. 安装安全工具
yum install -y fail2ban

# 4. 定期更新
yum update -y
```

### 12.2 大数据集群配置

```bash
# 1. 关闭防火墙（内网环境）
systemctl stop firewalld
systemctl disable firewalld

# 2. 关闭 SELinux
setenforce 0
sed -i 's/SELINUX=enforcing/SELINUX=disabled/' /etc/selinux/config

# 3. 配置时间同步
yum install -y chrony
systemctl start chronyd
systemctl enable chronyd

# 4. 配置文件描述符限制
# /etc/security/limits.conf
* soft nofile 65536
* hard nofile 65536

# 5. 关闭透明大页
echo never > /sys/kernel/mm/transparent_hugepage/enabled
echo never > /sys/kernel/mm/transparent_hugepage/defrag

# 6. 配置 swap
sysctl vm.swappiness=10
echo "vm.swappiness=10" >> /etc/sysctl.conf
```

### 12.3 常用运维脚本

```bash
#!/bin/bash
# 系统巡检脚本

echo "=== System Health Check ==="
echo ""

# CPU 使用率
echo "CPU Usage:"
top -bn1 | grep "Cpu(s)" | awk '{print $2}' | awk -F '%' '{print $1"%"}'

# 内存使用
echo ""
echo "Memory Usage:"
free -h | grep Mem

# 磁盘使用
echo ""
echo "Disk Usage:"
df -h | grep -E "^/dev"

# 系统负载
echo ""
echo "System Load:"
uptime | awk -F 'load average:' '{print $2}'

# 网络连接数
echo ""
echo "Network Connections:"
netstat -an | grep ESTABLISHED | wc -l

# 检查关键服务
echo ""
echo "Service Status:"
for service in nginx mysql redis; do
    systemctl is-active $service &>/dev/null && echo "$service: Running" || echo "$service: Stopped"
done
```

---

## 学习路径总结

```
Linux 学习路径
┌─────────────────────────────────────────────────────────────┐
│  初级 (1-2个月)                                              │
│  ├── 基本命令操作                                            │
│  ├── 文件系统导航                                            │
│  ├── 用户权限管理                                            │
│  └── 软件包安装                                              │
├─────────────────────────────────────────────────────────────┤
│  中级 (2-3个月)                                              │
│  ├── Shell 脚本编程                                          │
│  ├── 进程管理                                                │
│  ├── 网络配置                                                │
│  └── 服务管理                                                │
├─────────────────────────────────────────────────────────────┤
│  高级 (3-6个月)                                              │
│  ├── 性能调优                                                │
│  ├── 内核原理                                                │
│  ├── 安全加固                                                │
│  └── 故障排查                                                │
├─────────────────────────────────────────────────────────────┤
│  专家 (持续学习)                                             │
│  ├── 内核开发                                                │
│  ├── 系统架构设计                                            │
│  ├── 自动化运维                                              │
│  └── 云原生技术                                              │
└─────────────────────────────────────────────────────────────┘
```

---

> 本文档持续更新中，欢迎提出建议和补充！
