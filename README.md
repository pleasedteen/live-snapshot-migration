# snaprepo

本地目录快照库。把内容已固定的目录存成**去重、内容寻址、可校验**的版本，
持久化在本地 SQLite + 普通文件里，不需要任何独立服务。

* 纯 Python 标准库，无第三方运行时依赖
* 固定 64 KiB 分块 + SHA-256 内容寻址，跨版本共享载荷
* 载荷先落盘并校验、再提交单个 SQLite 事务 —— 进程随时被 `kill -9` 也不会
  出现“数据库引用了没写完的载荷”
* 保存 / 列表 / 恢复 / 删除 / 回收，以及整库换盘搬迁
* 搬迁期间所有操作照常；最终切换对载荷的读写为 **0 字节**
* 恢复逐块校验，损坏时列出受影响文件且**目标目录原样不动**

## 目录布局

```
<repo>/                       # 用户使用的稳定路径，是一个软链
└── -> <data-dir>/           # 真正的数据目录（可位于另一块盘）
    ├── snaprepo.json         # 仓库格式与对象库 id
    ├── stores.json           # 对象库元数据
    ├── db.sqlite3            # 版本、清单索引、引用计数、搬迁状态
    ├── objects/ab/cdef...    # 内容寻址对象（ab 为摘要首字节分片）
    ├── locks/repo.lock       # 共享/排他咨询锁
    └── tmp/
```

软链是换盘能力的关键：搬迁只改这一个软链的指向，用户始终从原路径打开仓库。

## 快速开始

入口脚本（在隔离模式 `-I` 下运行，不受当前目录下任何同名模块影响）：

```bash
SR="python3 -I bin/snaprepo"

$SR init repo --data-dir /mnt/disk1/repo-data     # 建库
$SR save repo ./dir-A --label v1                  # 存新版本
$SR save repo ./dir-A --label v2
$SR list repo                                     # 列版本
$SR restore repo v1 ./restore-v1                  # 恢复（也可用 latest）
$SR delete repo v1                                # 逻辑删除版本
$SR gc                                            # 回收无引用载荷
$SR fsck repo                                     # 校验全部被引用载荷
```

Python API：

```python
from snaprepo import create, open_repo

repo = create("repo", data_dir="/mnt/disk1/repo-data")
repo.save("./dir-A", label="v1")
print(repo.list_versions())
repo.restore("latest", "./restore-latest")
repo.gc()
```

## 换盘搬迁

运维换盘时，新旧两块盘可以并存任意久，搬迁可暂停、可重启续搬。**旧盘快满时
不必等整版迁完**：载荷在新盘校验通过后即可按容量预算从旧盘驱逐腾空间。

```bash
$SR migrate-begin repo /mnt/disk2/repo-data   # 在新盘初始化对象库
$SR migrate-run   repo                        # 增量复制+逐块校验，可反复跑
# 旧盘紧张：把旧盘对象占用压到预算（字节）以内，已校验对象才会被删
$SR migrate-evict repo --budget 67108864      # 一次性驱逐到 64 MiB 预算
# 或让每波复制后自动驱逐，边搬边腾：
$SR migrate-run   repo --evict-budget 67108864
$SR migrate-status repo                       # 查看进度、驱逐量与受影响版本
#   ……这期间 save / restore / delete / gc 全部照常……
$SR migrate-switch repo                       # 最终切换：零载荷读写
# 成功后即可卸下旧盘；原路径 repo 仍能打开并照常操作
```

要点：

* **边搬边腾**：`migrate-evict` 只删除“新盘上长度一致且重新完整校验通过”的
  对象；删除逐对象落库（先删旧盘文件，再提交 `evicted` 标记），旧盘占用立刻
  下降。新盘缺副本或校验不过的对象会跳过，旧盘副本原样保留。
* **保存复用新盘载荷**：搬迁期间再次保存相同内容时，若新盘已有健康副本就直接
  复用，旧盘 **0 写入**——旧盘已满（写入报 ENOSPC）也能保存；全新块则照常写
  旧盘并同步镜像一份到新盘，下一波/驱逐即可回收。
* **续搬复用**：每个对象复制后立即校验并在数据库登记。重启后只检查新盘上
  已校验对象是否仍在、长度是否一致，命中就直接复用，不重新复制、不全量重读。
  驱逐中途被 `kill -9` 也一样：重开仓库后 `sync_once`/`evict` 会把“文件已删、
  标记未提交”的对象对账补齐，然后继续。
* **回收照常**：搬迁暂停时 `gc` 同时扫描两块盘，无引用载荷在两盘一起回收，
  对应的搬迁登记行也一并清理；保留版本和正在进行的恢复所需载荷始终受保护
  （驱逐与 GC 都取排他锁，恢复全程持共享锁，锁会让驱逐等恢复读完）。
* **零载荷切换**：`switch` 只做最后一次增量追赶、SQLite 数据库复制和一次原子
  `rename(2)` 换软链；返回值里 `payload_bytes_moved_during_switch` 恒为 0。
* **健康门控**：切换前逐个保留版本检查“旧盘或新盘上是否存在完整可读副本”。
  若某版本在两盘都没有健康副本，`switch` 抛出 `MigrationBlockedError` 并列出
  受影响版本；修复或删除这些版本后才能切换，期间其余健康版本照常恢复。
* **崩溃安全**：切换在换软链之前就把“已切换”状态写进新盘数据库。换链前后被
  强制终止，重启后都能接着完成；版本集合始终完整。已确认的保存/删除因“载荷
  先持久化、事务后提交”的顺序，在重启后必然继续生效。

## 损坏处理

* **恢复时校验**：每个 64 KiB 块读出后都核对 SHA-256 与长度。先在目标旁的
  暂存目录里构建完整树，全部成功才用一次原子改名发布；任何块损坏都会丢弃暂存
  目录、把已存在的目标原样还原，并通过 `CorruptionError.affected` 给出受影响
  文件路径。
* **搬迁中的透明回退**：旧盘上的块损坏而新盘有健康副本时，恢复自动读新盘，
  用户无感知。
* **fsck**：`fsck` 输出 `healthy_versions` / `damaged_versions` / 具体问题清单，
  可据此修复（用正确字节重写对象）或删除受影响版本。

## 去重与读取量（实测）

固定 64 KiB 分块，块内容寻址并在所有版本间共享：

| 场景 | 结果 |
| --- | --- |
| 16 MiB 不可压缩文件，连续改动 4 KiB 后存新版 | 新增持久化载荷 **≈ 87 KiB**（2 个块 + 清单），上限 1 MiB 内 |
| 完全相同内容再次保存 | 新增载荷 **0 字节** |
| 恢复任一版本读取量 | ≈ 该版本自身大小，与历史版本数量无关 |

## 崩溃安全模型

* 所有对象写入都走“临时文件 → fsync → 回读校验 → 原子 rename”，崩溃只可能
  留下临时文件，绝不会在最终名下留下坏对象。
* 变更顺序恒为 **载荷持久化在先，SQLite 事务提交在后**；因此已确认的保存/
  删除在重启后必然生效，未提交的不会留下悬空引用。
* 恢复在数据库里登记会话并持有独立文件锁；重开仓库时用非阻塞 `flock` 区分
  “仍在运行”和“已死会话”，只清理后者的暂存目录。
* 回收（GC）取排他锁，保存/恢复取共享锁；恢复全程持锁，GC 不可能删掉正在
  读取的载荷。

## 测试

一条命令跑完全部自动化测试（无服务、纯本地）：

```bash
python3 -I run_tests.py
```

覆盖正常操作、去重预算、多进程/多线程并发、载荷损坏、搬迁健康门控、以及多轮
`SIGKILL` 后重启恢复，约 5–6 秒输出可读结果。

端到端 CLI 演示（含旧盘卸载模拟）：

```bash
bash fixtures/demo.sh
```

## 命令一览

| 命令 | 作用 |
| --- | --- |
| `init <repo> [--data-dir DIR]` | 创建仓库 |
| `save <repo> <dir> [--label L]` | 保存新版本 |
| `list <repo> [--all] [--json]` | 列版本（`--all` 含已删除） |
| `restore <repo> <ver|latest> <target>` | 校验后恢复，原子替换目标 |
| `delete <repo> <ver>` | 逻辑删除并解除块引用 |
| `gc <repo>` | 回收无引用对象，返回释放字节数 |
| `fsck <repo>` | 校验全部引用载荷并出报告 |
| `info <repo>` | 存储与版本信息 |
| `migrate-begin <repo> <new-data-dir>` | 开始换盘 |
| `migrate-sync` / `migrate-run <repo> [--evict-budget B]` | 单波 / 持续增量复制，可选每波后按预算驱逐旧盘 |
| `migrate-evict <repo> [--budget B]` | 释放已在新盘校验通过的旧盘载荷 |
| `migrate-status <repo>` | 搬迁进度、驱逐量与受影响版本 |
| `migrate-switch <repo>` | 健康门控 + 零载荷切换 |

## 适用范围与限制

* 面向 POSIX/Linux（依赖 `fcntl` 咨询锁、`os.replace` 原子语义、软链）。
* 快照常规文件、目录和符号链接；套接字、设备文件等跳过。
* 分块大小固定 64 KiB（`snaprepo.objectstore.CHUNK_SIZE`），在“小改动成本”与
  “对象数量/清单规模”之间取平衡。
