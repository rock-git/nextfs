# nextfs 命名空间内核：详细设计

依据 `juicefs-doc/`（JuiceFS 企业版 5.4.4）。原则是**默认照搬 JuiceFS**：数据结构、检查顺序、状态码、日志行、快照记录都按它来。只有两类地方不同，全部列在第 2 节：C++ 环境造成的，和 JuiceFS 文档自己承认的缺陷。

正文里的“见 5.5”指 `juicefs-doc` 的小节号。

目录：[1 范围](#1-范围) · [2 与 JuiceFS 的差异](#2-与-juicefs-的差异) · [3 执行模型](#3-执行模型) · [4 数据结构](#4-数据结构) · [5 索引](#5-索引) · [6 inode 号](#6-inode-号) · [7 原语](#7-原语) · [8 公共检查](#8-公共检查) · [9 各操作](#9-各操作) · [10 日志与回放](#10-日志与回放) · [11 快照](#11-快照) · [12 校验和](#12-子树校验和) · [13 代码组织](#13-代码组织) · [14 测试](#14-测试) · [15 与现有代码的差距](#15-与现有-m0-代码的差距) · [16 待确认](#16-待确认)

## 1. 范围

命名空间内核是一个 zone 的内存元数据：目录树、索引、号分配、命名空间操作、属性、日志记录和快照编码。它不碰网络、磁盘、线程和 raft。

| 本设计包含 | JuiceFS 章节 |
|---|---|
| 节点、边、三个原语、卷号、递归统计 | 3.1、11.1、12.3 |
| 主索引、名字哈希表 | 3.2 |
| inode 号分配与延迟复用 | 4.2 |
| lookup、readdir、readlink、access、getattr、setattr | 5.2、6.1 |
| create、mkdir、mknod、symlink、link、unlink、rmdir、rename、rmr | 5.3–5.5 |
| 日志行、回放 | 9.1、8.2 |
| 快照的文件头和 NODE、EDGE、FREE 节 | 9.3、9.4 |
| 子树校验和 | 3.1、12.4 |

**不包含但留了位置的**：JuiceFS 在同一批函数里还处理下表这些功能。本期不写对应代码，只保证以后加在同一个位置，不用改结构。

| 功能 | 以后插在哪里 | 里程碑 |
|---|---|---|
| 会话、去重登记 `addRequest` | 操作尾部，`gen` 之后 | M2 |
| 回收站项（type 8）、sustained（type 9） | `unlink0` 的去向判断（9.5） | M4 |
| 配额预检 `test_quota` | 预检里“同名检查”之后（8.1 第 9 步） | M4 |
| ACL、xattr | `accessmode` 开头；`iflags` 0x04、0x08、0x10 | M4 |
| 文件长度、truncate | `FileNode.length` 已有字段，恒为 0 | M4 |
| 目录缓存推送 | 操作尾部，去重登记之后 | M5 |
| 忙标记 `check_busy` | 预检第 2 步 | M6 |
| 跨区引用节点（type 10）、`.backup`、寄存名 | `check_parent`、`unlink0`、`add_stats` | M6 |
| 拆分目录（vdir） | `check_parent` 换父目录；`fsnodes_move_edge` | M6 之后 |
| 冷目录归档、打包 | 查找未命中之后 | 按需 |
| chunk/slice | `FileNode` 尾部 | 数据侧 |

**不做**：导入与冻结、Hadoop 会话、大小写不敏感会话、Mirror、OID。

## 2. 与 JuiceFS 的差异

### 2.1 C++ 环境造成的，没有语义差别

| # | JuiceFS | nextfs | 理由 |
|---|---|---|---|
| E1 | 自研堆外分配器（4.1） | 一对函数 `alloc(size)`、`release(ptr, size)`，先用 malloc 实现 | 它是为了躲开 Go 的 GC。实测 glibc 下文件节点和目录节点占用与 JuiceFS 相同（80 B、144 B），16 字节名字的边多 16 B（96 对 80）。释放时照样带大小，以后换成分配器只改这一处 |
| E2 | 小表和溢出区用 Go map | `std::unordered_map` | 等价替换 |
| E3 | 全局变量 | 全部放进一个 `MetaCore` 对象 | 测试要在一个进程里跑 leader 和 follower |
| E4 | 日志行外层是 `版本-term: ` 前缀和 `#校验和` | 行体照搬；外层用 `nextfs-raft` 日志记录自带的 index、term、CRC32 | raft 库已有这三样，不重复存 |
| E5 | 时间、身份从会话复制 | 调用方填好 `Context` 传入 | 内核不依赖会话 |

### 2.2 修正 JuiceFS 文档列出的缺陷

标准：文档明确说它是缺陷或风险，修正不改变正常情况下的结果，并且改动很小。

| # | JuiceFS 的行为 | 问题（出处） | nextfs |
|---|---|---|---|
| F1 | 变更途中 panic 时只比较两个计数，没变就继续服务 | rename 中途 panic 会留下“一个目录两个父” 且没有日志（2.3、5.5） | 任何断言失败、内存不足都直接终止进程 |
| F2 | 非 root 在 setgid 目录建文件时，CREATE 之后再写一条 ATTR 钉住 mode | 只提交前一条时，新文件留下本该清掉的 setgid（5.3） | 写 CREATE 时直接把 mode 里的 setgid 去掉，不再写 ATTR。回放结果相同 |
| F3 | 回放 CREATE 遇到同名，一律替换 | 掩盖副本分叉（5.3） | 按回放失败处理。type 10 实现后，只对它保留替换 |
| F4 | 回放 UNLINK、RMR，结果与日志不符只告警 | 副本已分叉仍继续服务（5.4） | 返回 EMISMATCH，按回放失败处理 |
| F5 | rename 的未知标志位不校验 | 0x22 会按交换校验、按覆盖执行（5.5） | 未知位回 EINVAL |
| F6 | EXCHANGE 不检查目的侧的 sticky 和只读、只追加属性 | 不经内核的入口能绕过（5.5） | 两侧都查 |
| F7 | 号耗尽时 panic，客户端收到 EINVAL | 在 F1 之下会让进程退出 | 预检里先看有没有空号，没有就回 ENOSPACE |
| F8 | 回放 RMR 时子树内照查权限，但不知道会话带 ignoregid | leader 和 follower 可能删出不同结果（5.4） | RMR 的 mode 字段多记 ignoregid 位（0x4） |

### 2.3 与 POSIX 或常见文件系统不同，仍照搬

这些是 JuiceFS 有意的取舍，列出来避免当成 bug：

- 时间戳只有秒，没有纳秒
- 文件链接数最多显示 32（`NLINK_LIMIT`，0 表示不限），实际个数不限
- 目录的 nlink 是“子树 inode 数 + 2”，size 是“子树空间 + 4096”（`SHOW_DIR_STATS`=1）
- setattr 没有改变任何值时不更新 ctime、不写日志
- unlink 目录回 EPERM，不是 EISDIR
- readdir 一次返回整个目录，新建的在前，没有游标
- 普通用户可以创建设备文件，服务端不拦
- `..` 不查权限；readlink 不查权限
- 日志时间取 leader 本机时钟，切主后可能比上一条早

## 3. 执行模型

先修改、再复制。写请求在唯一的线程里一次做完（见 2.3）：

```mermaid
flowchart LR
  A["填 Context"] --> B["预检：所有错误出口"]
  B -->|"失败"| E["回状态码：内存没动，没有日志"]
  B --> C["变更：只调用不会失败的原语"]
  C --> D["gen：版本号 +1，产出一行日志"]
  D --> F["尾部"]
  F --> G["外层：交给 raft；回包等提交"]
```

规则：

1. 会返回错误的检查全部排在第一次写内存之前。
2. 变更阶段没有错误返回；`gen` 在变更全部完成之后调用。
3. leader 执行和 follower 回放走**同一个函数**，靠 `ctx.flags` 的回放位（0x800）区分：回放时跳过只读、权限、sticky、winattr、配额；结构检查照做。
4. 回放位置位时，`gen` 只把版本号加 1，不产出日志行。每回放一行，版本号必须恰好加 1。
5. 查找会推进哈希表迁移，所以读操作也不是 const，只能在这个线程里调用。

**请求上下文**（对应 5.1 的 `context`）

| 字段 | 在线 | 回放 |
|---|---|---|
| `ts` | 收到请求的秒。本请求写的所有时间都用它 | 日志行首 |
| `uid`、`gids` | 调用者，`gids[0]` 是主组 | 0、`{0}`；CREATE、SYMLINK、RMR 换成日志里的值 |
| `rootInode` | 会话根，通常是卷根 | 0，不做映射 |
| `sessionId`、`msgid` | 会话号、请求号；没有会话时为 0 | 行尾的值，没有则为 0 |
| `flags` | 见下表 | 只有 0x800，外加日志里记的位 |

| 位 | 名字 | 作用 |
|---|---|---|
| 0x1 | 只读会话 | 写操作回 EROFS |
| 0x4 | ignoregid | 非属主按“组位和其他位的并集”判权限；chgrp 不查组 |
| 0x10 | mapall | 非 root 不许改属主属组 |
| 0x40 | 只追加会话 | unlink、rmdir、rmr、rename 覆盖回 EPERM |
| 0x800 | 回放 | 见上 |
| 0x8000 | 跳过回收站 | 本期只记进日志，M4 生效 |
| 0x80000 | 按本 zone 统计 | 目录 nlink = 本 zone 节点数 + 2 |
| 0x100000 | nodirstat | 目录不显示递归统计 |

**与 raft 的边界**（细节在 `docs/meta-plan.md` 2.1，属于 M1、M2）：

- 版本号就是 raft 的日志序号。raft 自己写的空日志和成员变更日志也占一个序号，外层对它们调用 `skip()`，只把版本号加 1。
- 内核只产出日志行，由外层取走并按顺序提议。

## 4. 数据结构

### 4.1 节点

所有节点以 48 B 公共头开始，字段和顺序与 3.1 相同：

```cpp
struct Node {              // 48 B
  uint32_t inode;
  uint32_t ctime, mtime, atime;
  uint32_t uid, gid;
  uint8_t  type;           // 1–10
  uint8_t  iflags;
  uint8_t  eattr;
  uint8_t  winattr;
  uint16_t mode;           // 低 12 位
  uint16_t trashtime;      // 小时
  uint32_t vid;            // 卷号
  uint32_t checksum;       // 0 = 失效
  Edge*    parents;        // 父边链头
};
struct StatsRecord { uint64_t inodes, size, length; uint32_t dirs, lnodes; };  // 32 B
struct FileNode    : Node { uint64_t length; };
struct DirNode     : Node { Edge* children; uint32_t nlink, elements; Quota* quota; StatsRecord stats; };
struct SymlinkNode : Node { char* target; uint32_t length; };
struct DeviceNode  : Node { uint32_t rdev; };
```

节点不存父 inode 号、名字和文件链接数。

| type | 含义 | 结构 | JuiceFS 大小 | 本期大小 |
|---:|---|---|---:|---:|
| 1 | 普通文件 | `FileNode` | 72 | 56（没有槽表） |
| 2 | 目录 | `DirNode` | 136 | 104（没有归档页和 key 前缀） |
| 3 | 符号链接 | `SymlinkNode` | 64 | 64 |
| 4、7 | FIFO、socket | `Node` | 48 | 48 |
| 5、6 | 块设备、字符设备 | `DeviceNode` | 56 | 56 |
| 8、9 | 回收站项、sustained | `FileNode` | 72 | M4 |
| 10 | 跨区引用节点 | — | 104 | M6 |

少的字段都在尾部，以后加上不影响前面的偏移。`quota` 本期恒为空。

**标志位**（全表见 3.1）

| 字段 | 本期用到 | 本期保留 |
|---|---|---|
| `iflags` | 无 | 0x01 冻结、0x02 导入、0x04 默认 ACL、0x08 访问 ACL、0x10 xattr、0x20 拆分、0x40 迁入、0x80 归档或打包 |
| `eattr` | 0x01 NOOWNER、0x02 NOACACHE、0x04 NOECACHE、0x08 NODATACACHE | 0x10 SNAPSHOT |
| `winattr` | 0x01 只读、0x02 只追加、0x04 跳过回收站 | — |

本期没有设置 `eattr` 的入口（6.8 的 seteattr 在 M4），但继承和判断规则现在就写全。`winattr` 可以由 setattr 修改。

### 4.2 边

```cpp
struct Edge {              // 64 B，名字从偏移 62 开始内联
  Node*    child;
  DirNode* parent;         // 分离边为空
  Edge*    nextchild;      // 同一父目录的下一条
  Edge*    nextparent;     // 同一子节点的下一条
  Edge**   prevchild;      // 指向“指着我的那个指针”
  Edge**   prevparent;
  Edge*    next;           // 名字哈希表冲突链
  uint32_t hashval;        // 不落盘
  uint16_t nleng;
  char     name[2];        // 实际分配 62 + max(nleng, 2) 字节
};
```

- 一条边同时挂在三条链上：父目录的子边链、子节点的父边链、名字哈希表的冲突链。前两条头插，靠 `prev*` 指针 O(1) 摘除。
- 硬链接就是多条边指向同一个节点。
- 名字从不在原来的边上改：改名是建一条新边、摘一条旧边。
- 因为存的都是裸指针，节点和边分配后不能移动。

### 4.3 卷

规则见 11.1。inode 1 是全局根，它下面只能建目录，每个顶层目录是一个**卷根**，一个卷就是一个文件系统。

- `vid` 规则只有一条：`child.vid = parent.vid == 1 ? parent.inode : parent.vid`。所以全局根和卷根的 `vid` 是 1，卷里节点的 `vid` 是卷根的号。
- 卷根层 `isRoot(n)`：普通号的目录且 `vid == 1`（`.backup` 和拆分目录的情形以后再加）。
- 客户端看到的根总是 1：请求里的 1 换成 `ctx.rootInode`，输出里会话根的号写成 1（见 8.2）。

### 4.4 递归统计

每个目录存子树之和，**不含自己**（见 12.3）。节点对父目录的贡献 `getStats(n)` 现算：

| 类型 | inodes | size | length | dirs | lnodes |
|---|---|---|---|---|---|
| 目录 | 子树 + 1 | 子树 + 4096 | 子树 | 子树 + 1 | 子树 + 1 |
| 文件 | 1 | 长度向上取整到 4 KiB，0 按 4096 | 长度 | 0 | 1 |
| 其他 | 1 | 4096 | 0 | 0 | 1 |

`addStats(p, d)` 和 `subStats(p, d)` 从 `p` 沿父边一直加减到全局根，代价 O(深度)。硬链接的每条边各计一次。统计不写日志、不进快照。

### 4.5 全局计数

`nodes`、`usedspace`、`filenodes`、`dirnodes`、`symnodes`、`hardlinks`，口径见 3.1。节点进出时由 `addNodeStat`、`removeNodeStat` 成对维护，加载快照时重算。

## 5. 索引

两张表都不能一次性搬完：单线程下那会让所有请求一起等。

### 5.1 主索引（inode 号 → 节点）

布谷鸟哈希，照搬 3.2，模板 `Cuckoo<K, V>`：

| 项 | 值 |
|---|---|
| 桶 | 88 B：`count` u32、7 个 u32 键、7 个 u64 值 |
| 小表 | 不超过 28,672 项时就是一个 `unordered_map` |
| 候选桶 1 | `key & mask` |
| 候选桶 2 | `((uint64_t(key) * 0xa7) >> 8) & mask` |
| 桶号 ≥ `active` | 还没分裂，折回：`&= mask >> 1` |
| 分片 | 8192 桶（704 KiB）一片，按需分配 |

- **查找**：桶 1 → 桶 2 → 溢出区。
- **插入**：先推进一步扩容；两个桶有空位就放；都满就踢一层（把桶里某个键挪到它的另一个桶）；还不行放进溢出区。
- **扩容**：负载超过 90% 时容量翻倍，之后每次插入分裂一个桶。下一个桶落在没分配的分片上时，等负载回到 80% 再分配。分裂完把溢出区搬回桶里，每次最多处理 999 项，净搬出不超过 100 项就停。
- **收缩**：负载低于 70% 且去掉一片后仍低于 90% 时，每次删除并回一个桶；并空一片就释放。
- **遍历**：`visit` 期间冻结扩容、踢出和收缩。
- **预分配**：加载快照时 `resize(n)` 按 90% 负载一次建好。

### 5.2 名字哈希表（父目录 + 名字 → 边）

全局一张链式哈希，照搬 3.2（源自 MooseFS）：

```cpp
uint32_t h = parent->inode * 0x5F2318BD + nleng;
for (uint8_t c : name) h = h * 33 + c;
```

| 项 | 值 |
|---|---|
| 桶头 | 8 B，每页 2^18 个（2 MiB），最多 4096 页 |
| 初始桶数 | 第一次插入时，大于当前 inode 数的最小 2 的幂，限制在 [2^18, 2^30] |
| 翻倍 | 边数超过桶数，且没有迁移在进行 |
| 迁移 | 每次查找、插入、删除先处理几个旧桶：整条链处理完再看，检查满 5 条边就停 |
| 迁移中定位 | 新桶号 ≥ 迁移游标时，折回 `idx - size/2` |
| 缩容 | 无 |

比较顺序：父目录指针、哈希值、长度、名字字节。摘除用缓存的 `hashval` 定位。

## 6. inode 号

照搬 4.2。号段：0 无效；1 是全局根；2 到 `0xEFFFFFFF` 是普通号，由位图分配；`0xF0000000` 以上留给内部节点。

| 状态 | 含义 | 进快照 |
|---|---|---|
| `bitmap` | 1 表示占用，每次扩 128 个 u32（4096 个号） | 否，加载时重建 |
| `maxnodeid` | 见过的最大号 | 是 |
| `searchNext` | 分配游标，按位 | 是 |
| `searchStart` | 最低空闲位置，按 32 位字 | 否 |
| `freelist` | 待复用队列 `{inode, ftime}`，先进先出 | 是 |
| `freedInodes`、`firstFreedAt` | 上次回扫后清位的个数、第一次清位的时刻 | 是 |

- **取号**：在线从 `searchNext` 往后找第一个空位。回放时用日志里的号；号已被占用是分叉。
- **游标**：在线取号后移到新号之后。回放时只有号落在游标之后 1024 以内才跟进。所以各副本的游标可能不同，这不影响正确性，因为号写在日志里。
- **入队**：`removeNode` 把号放到队尾，`ftime` 是日志时间，位图里仍是占用。
- **回收**：只有 leader 做，外层每 10 ms 调一次 `freeInodes(now)`：
  - 从队头取满 `INODE_REUSE_DELAY`（7 天）的号，一轮最多 2048 个
  - 仍被打开的刷新时间、挪到队尾（M4 之前没有打开关系，延后列表恒为空）
  - 清位，写 `FREEINODES(释放列表;延后列表):n1,n2`
- **压力**：队列超过 1 GiB，或待复用的号比剩余可用的号还多时，延迟缩短为 `max(7 天 / 倍数, 12 小时)`，再连跑 20 轮，每轮最多 10240 个。
- **回扫**：第一次清位满 90 天，或位图到上限时，游标回到最低空闲位置。
- **回放 FREEINODES**：按列表在队列里找，有一个找不到就是 EMISMATCH。

## 7. 原语

原语不查权限、名字、同名，不写日志，没有错误返回，断言失败即终止进程（F1）。步骤照搬 3.1，去掉本期没有的寄存名、导入、归档。

**`link(ctx, parent, child, name)`**

1. `child` 已有父边：`hardlinks++`
2. 分配边、拷名字，头插两条链，插入名字哈希表
3. 按卷号规则重算 `child.vid`，不同就改写并 `fixVid` 修正整棵子树
4. `parent.elements++`；`child` 是目录时 `parent.nlink++`
5. 失效父目录校验和；沿祖先加统计
6. `ctx` 非空且 `ts > 0`：`parent.mtime = parent.ctime = ts`，`child.ctime = ts`
7. 失效 `child` 校验和

**`removeEdge(ctx, edge)`**：只删边，不删节点

1. 沿祖先减统计；`parent` 的时间置为 `ts`；`elements--`；子项是目录时 `nlink--`；失效校验和
2. `child.ctime = ts`，失效校验和
3. 从两条链和名字哈希表摘下
4. `child` 还有别的父边：`hardlinks--`
5. 按旧名字长度释放边

**`createNode(ctx, parent, name, type, mode, cumask, copysgid, ino)`**：取号 → 分配节点、填属性 → 进主索引 → `link`。先 inode 后边。

| 新节点的属性 | 规则 |
|---|---|
| 三个时间 | `ts` |
| uid | `ctx.uid` |
| gid | 父目录有 setgid：父目录的 gid；否则 `gids[0]` |
| mode | `mode & ~cumask & 07777` |
| setgid | 只在取了父目录 gid 且 `copysgid != 0` 时处理：目录加上；非目录在“带 setgid 和组执行位、非 root、不在该组”时去掉 |
| eattr | 目录照抄父目录；其他去掉 0x04 |
| winattr | 只继承 0x04 |
| trashtime | 只有新建卷根时继承全局根 |
| nlink | 目录为 2 |

**`unlink0(ctx, edge, force)`**：摘边；还有别的父边就返回；否则决定节点去向。本期只有“立即释放”一种，去向判断的位置见 9.5。

**`removeNode(ctx, node)`**：出主索引 → 减计数 → 释放符号链接目标 → 号进待复用队列 → 释放节点。

**`fixVid(node)`**：沿子边链递归，卷号不对就改写。只在跨卷移动目录时发生，代价与子树大小成正比，期间其他请求等待。

## 8. 公共检查

### 8.1 顺序

照搬 5.1。顺序决定先报哪个错，不能调换：

| 步 | 检查 | 失败 | 回放 |
|---:|---|---|---|
| 1 | 全局只读或只读会话 | EROFS | 跳过 |
| 2 | （忙标记，M6） | — | 跳过 |
| 3 | 只追加会话（只有删除类） | EPERM | 跳过 |
| 4 | 找父目录，含会话根映射 | ENOENT | 照做 |
| 5 | 父目录类型和名字 `checkParent` | 见下 | 照做 |
| 6 | 父目录权限 w+x | EACCES | 跳过 |
| 7 | 父目录 winattr：只读不能增删，只追加不能删 | EPERM | 跳过 |
| 8 | 查同名；对已有项查 sticky 和它自己的 winattr | 各操作不同 | 查找照做，其余跳过 |
| 9 | （配额，M4） | — | 跳过 |

`checkParent` 依次是：不是目录 → ENOTDIR；名字为空 → EINVAL；超过 255 字节 → ENAMETOOLONG；`.`、`..`、含 NUL 或 `/` → EINVAL。

### 8.2 找节点与会话根

```cpp
Node* findNode(const Context& ctx, uint32_t& ino, bool opened = false) {
  if (ctx.replay() || ctx.rootInode == 1) return index.find(ino);
  if (ctx.rootInode == 0) return nullptr;            // 没有会话
  Node* root = index.find(ctx.rootInode);
  if (!root || root->type != kDir) return nullptr;
  if (ino == 1) { ino = root->inode; return root; }  // 日志里记真实号
  Node* n = index.find(ino);
  if (!n || (!opened && !isAncestor(root, n))) return nullptr;  // 会话根之外视为不存在
  return n;
}
```

`isAncestor(f, p)`：`p == f`，或 `f.inode == p.vid`（整卷挂载时 O(1)），否则从 `p` 的每条父边往上走。途中遇到有两条父边的目录，断言失败。

### 8.3 权限

```cpp
constexpr uint8_t kAccTab[8] = {0x01, 0x03, 0x05, 0x0f, 0x11, 0x33, 0x55, 0xff};

uint8_t accessMode(const Context& ctx, const Node& n) {
  if (ctx.uid == 0) return 0xff;
  uint16_t m;
  if (ctx.uid == n.uid || (n.eattr & kNoOwner)) m = n.mode >> 6;
  else if (ctx.flags & kIgnoreGid)              m = (n.mode >> 3) | n.mode;
  else if (ctx.inGroup(n.gid))                  m = n.mode >> 3;
  else                                          m = n.mode;
  return kAccTab[m & 7];
}
```

结果的第 k 位为 1 表示拥有 k 的全部权限：0x02 是 x，0x08 是 w+x，0x10 是 r，0x20 是 r+x。

**sticky**：非 root、目录有 sticky 位、目录和子项的属主都不是调用者、两者都不带 NOOWNER → EPERM。

## 9. 各操作

返回值用 JuiceFS 的单字节状态码（附录“协议状态码”），客户端再翻译成 errno。

### 9.1 lookup

见 5.2。顺序：

1. 找父目录，没有 → ENOENT_NOCACHE（48）
2. 名字为空 → EINVAL
3. `.`：返回父目录自己；`..`：返回首父边的父目录，已在会话根则返回 1。这两个不查类型和权限
4. 不是目录 → ENOTDIR；没有 x → EACCES
5. 超长 → ENAMETOOLONG；含 NUL 或 `/` → EINVAL
6. 没找到：父目录带 NOECACHE → ENOENT_NOCACHE，否则 ENOENT
7. 命中：返回 inode、属性，以及调用者对子项的权限掩码

### 9.2 readdir、readlink、access

- **readdir**：ENOENT → ENOTDIR → 权限（带属性要 r+x，不带只要 r）→ 返回 `.`、`..` 和全部子项，按子边链顺序，也就是新建的在前。会话根的号写成 1。
- **readlink**：ENOENT；不是符号链接 → EINVAL。
- **access**：要写而只读 → EROFS；ENOENT；`accessMode & (1 << want)` 为 0 → EACCES。
- atime：`ATIME_MODE` 默认 4，读操作都不更新。本期只实现这一种，ACCESS 日志不写。

### 9.3 getattr、setattr

**属性合成**（`fillAttr`，见 6.1）。字段与 JuiceFS 的 36 B 记录一致：缓存提示、类型和 mode、uid、gid、三个时间、nlink、长度、winattr。

- 文件 nlink：现数父边，最多数到 `NLINK_LIMIT`
- 目录 nlink 和 size，先满足的生效：

| 条件 | nlink | size |
|---|---|---|
| flags 带 0x80000 | `stats.lnodes + 2` | `stats.size + 4096` |
| `SHOW_DIR_STATS`=1 且会话不带 nodirstat | `min(stats.inodes + 2, 2^32 - 1)` | `stats.size + 4096` |
| 其他 | `elements + 2` | 4096 |

- 节点带 NOOWNER 且调用者不是 root：uid、gid 显示成调用者的，组位和其他位换成属主位
- 缓存提示：NOOWNER 或 NOACACHE → 0x01；父目录带 NOECACHE → 0x02；不带 NODATACACHE → 0x04，否则 0x10；没有 xattr 和 ACL → 0x08

**setattr 预检**，按顺序：

1. 只读 → EROFS；ENOENT
2. 节点只读或只追加，且要改的不只是 winattr → EPERM
3. 非 root，且只是把 mode 去掉 suid/sgid（内核写文件时发的）：直接放行，跳过 4–7
4. 非 root、mapall 会话、要改 uid 或 gid → EPERM
5. 非 root、非属主、不带 NOOWNER：改 mode、uid、gid 或指定时间 → EPERM；设成当前时间而没有写权限 → EACCES
6. 非 root 改 uid 且新 uid 不是自己 → EPERM
7. 非 root 改 gid、不带 ignoregid、新 gid 与原来不同且不在自己的组里 → EPERM

**变更**：chown 和 chmod 同时出现时新 mode 并上原 suid/sgid → chown 按 `sugidclearmode` 清 suid/sgid（6 种取值，默认 1 总是清，全表见 6.1）→ 写 uid、gid、mode（非 root 设 sgid 而不在文件组里则去掉）→ 写时间和 winattr。改前改后公共头完全相同就直接返回，不改 ctime、不写日志；否则 `ctime = ts`，写 ATTR。

setmask 的位：0x01 winattr、0x02 mode、0x04 uid、0x08 gid、0x10 mtime 取当前、0x20 mtime、0x40 atime、0x80 atime 取当前。

### 9.4 create、mkdir、mknod、symlink、link

**`univCreate`**（create、mkdir、mknod 共用，见 5.3）：

1. EROFS
2. 类型只接受 1、2、4、5、6、7 → 否则 EINVAL
3. 找父目录；父目录是全局根而类型不是目录 → EPERM（回放跳过）
4. `checkParent` → 权限 → 父目录只读 → EPERM。例外：0 号 zone 里 root 在卷根下建 `.backup`、`.minio.sys`、`.sys` 不受只读限制
5. 同名 → EEXIST，并带回已有的 inode 号；回放时按 F3
6. 没有空号 → ENOSPACE（F7）
7. `createNode`，设备文件写 rdev
8. 写 CREATE。要去掉 setgid 时，日志里的 mode 直接不带这一位（F2）

**`symlink`**：EROFS 之后、找父目录之前先查目标：长度 0 或超过 4096、含 NUL → EINVAL。没有第 4 步的例外。mode 固定 0777。写 SYMLINK。

**`link`**：EROFS → 找源和目的父目录，任一没有 → ENOENT → 源是目录 → EPERM → `checkParent`、权限、父目录只读 → 同名 EEXIST → `link` 原语 → 写 LINK。

### 9.5 unlink、rmdir

共用 `univUnlink`，见 5.4：

1. 8.1 的 1、3–7 步
2. 没有这个名字 → ENOENT
3. sticky、目标只读或只追加 → EPERM
4. unlink：目标是目录 → EPERM。rmdir：不是目录 → ENOTDIR；非空 → ENOTEMPTY
5. `unlink0`，写 UNLINK

回放不区分 unlink 和 rmdir：目标是目录就查是否为空。删掉的 inode 与日志不符 → EMISMATCH（F4）。

最后一条边摘掉之后的去向，JuiceFS 的完整判断如下。本期保留时间恒为 0、没有打开关系，所以只会走到“释放”，另外两支在 M4 与 PURGE 一起实现：

```mermaid
flowchart TD
  A{"普通文件？"} -->|"否"| R["立即释放"]
  A -->|"是"| B{"保留时间 > 0，且不跳过回收站？"}
  B -->|"是"| T["回收站项 type 8（M4）"]
  B -->|"否"| C{"仍被打开？"}
  C -->|"是"| S["sustained type 9（M4）"]
  C -->|"否"| R
```

### 9.6 rename

见 5.5。`flags`：低 3 位同 `renameat2`（1 NOREPLACE、2 EXCHANGE）；0x10 只预检；0x40 比对源 inode。0x08（在目的名后追加版本号）在外层处理。其他位回 EINVAL（F5）。

预检，按顺序：

| 步 | 检查 | 失败 | 回放 |
|---:|---|---|---|
| 1 | 只读 | EROFS | 跳过 |
| 2 | 找两个父目录 | ENOENT | 照做 |
| 3 | 源父目录 `checkParent` | 见 8.1 | 照做 |
| 4 | 源父目录权限；源父目录只读或只追加；目的父目录只读 | EACCES；EPERM；EPERM | 跳过 |
| 5 | 找源 | ENOENT | 照做 |
| 6 | 带 0x40 且源 inode 不是期望值 | EAGAIN | 跳过 |
| 7 | 源侧 sticky；源只读或只追加 | EPERM | 跳过 |
| 8 | 目的父目录 `checkParent`；权限 | 见 8.1；EACCES | 权限跳过 |
| 9 | 源是目录且是目的父目录的祖先（或自己） | EINVAL | 照做 |
| 10 | 模式：NOREPLACE 而目的存在；EXCHANGE 而目的不存在；EXCHANGE 反向成环；4、5；3、6、7 | EEXIST；ENOENT；EINVAL；ENOTSUP；EINVAL | 照做 |
| 11 | 源和目的是同一条边或同一个 inode | 直接成功，不写日志 | 跳过 |
| 12 | （配额，M4） | — | 跳过 |
| 13 | 覆盖：目的目录非空；只追加会话；文件盖目录；目录盖文件 | ENOTEMPTY；EPERM；EISDIR；ENOTDIR | 结构项照做 |
| 14 | 覆盖或交换：目的侧 sticky；目的父目录只追加；目的只读或只追加（交换也查，F6） | EPERM | 跳过 |

带 0x10 时到此返回，不改内存。

变更顺序固定，先建后拆：

```cpp
if (dst && !exchange) unlink0(ctx, dstEdge, false);      // 先摘被覆盖的目的边
if (exchange) { link(ctx, srcDir, dst, srcName); removeEdge(ctx, dstEdge); }
link(ctx, dstDir, src, dstName);                         // 再建新边，此刻源有两条父边
removeEdge(ctx, srcEdge);                                // 最后拆旧边
gen("MOVE(...)");
```

这样源节点始终有父边，`unlink0` 用“没有父边”判断孤儿就不会误触发。中间状态里同一目录下可能有两条同名的边，名字哈希表是链表，允许这种情况；两条旧边都在变更之前就取好指针，不再按名字查。

### 9.7 rmr

见 5.4 阶段五。一次请求删一棵子树，只写一条 RMR。

1. 与 unlink 相同的门禁、父目录、权限、sticky、winattr 检查
2. 规模：`limit > 0` 时，每进一个目录从余额里减去它的子项数，余额 ≤ 0 → ERANGE，由客户端拆小
3. 后序删除。删不了的跳过，不报错：只读或只追加的项；没有读权限的非空目录；没有 w+x 权限的非空目录；受 sticky 保护的项
4. 写 `RMR(父,名字,uid,gid[,mode]):删除数,号列表`，列表最多 10001 个
5. 返回删除数，以及剩下的大致 inode 数，删光为 0

回放时顶层检查跳过，子树内的权限检查照做，身份和 ignoregid 取自日志（F8）。删除数不符 → EMISMATCH（F4）。

## 10. 日志与回放

> M2 把行尾改为 `|(会话号,请求号,确认水位)`，并新增 `SESADD`、`SESDEL`、`CLUSTER` 三种日志，见 [meta-server-design.md](meta-server-design.md) 第 5、6 节。

行体照搬 9.1：`<ts>|<命令>(<参数>)[:<结果>][|(<会话号>,<msgid>)]`。

| 命令 | 格式 | 回放后核对 |
|---|---|---|
| CREATE | `CREATE(父,名字,type,mode,cumask,uid,gid,rdev,copysgid):ino` | 号必须空闲 |
| SYMLINK | `SYMLINK(父,名字,目标,uid,gid):ino` | 同上 |
| LINK | `LINK(源,目的父,名字)` | — |
| UNLINK | `UNLINK(父,名字[,mode[,路径]]):ino` | ino |
| RMR | `RMR(父,名字,uid,gid[,mode[,路径]]):删除数,号列表` | 删除数 |
| MOVE | `MOVE(源父,源名,目的父,目的名[,模式]):ino`，模式 ≤ 1 时省略 | ino |
| ATTR | `ATTR(ino,mode,uid,gid,atime,mtime,winattr,aclmode)` | — |
| FREEINODES | `FREEINODES(释放列表;延后列表):n1,n2` | 号都在队列里 |
| CHECKSUM | `CHECKSUM(2,1,校验和)` | 见 12 |

- 父目录号是会话根映射之后的真实号。CREATE 的 gid 是最终属组。
- 名字转义：小于 0x20 或不小于 0x7f 的字节，以及 `,` `%` `(` `)` `"` `\`，写成 `%` 加两位大写十六进制。
- 行体超过 199,900 B 是断言失败。RMR 的号列表最多 10001 个，每个最多 11 个字符，不会超过。
- UNLINK 的路径字段在 M4 回收站用到；本期能解析，但不写。

**回放一行**：

```cpp
Status replay(uint64_t version, std::string_view line) {
  if (version != version_ + 1) return kMismatch;
  Context ctx = parseHeader(line);          // ts、会话后缀；flags = 0x800
  Status st = dispatch(ctx, line);          // 解析参数，调用与 leader 相同的函数
  if (st != kOk) return st;                 // 副本已分叉
  return version_ == version ? kOk : kMismatch;
}
```

ATTR 例外，和 JuiceFS 一样不走 `setattr`，直接写日志里的值，`ctime` 取行首时间。

回放返回非 0 就是副本分叉，处理由外层负责：停止这个副本，从快照重建（8.4）。结构检查在变更之前，但 inode 号、删除数这类比对在变更之后，所以回放失败时内存可能已经改过，外层**一律**丢弃它，不能继续使用。

## 11. 快照

> M2 在最前面加 `SESS` 节，见 [meta-server-design.md](meta-server-design.md) 第 11 节。

照搬 9.3 的布局，整数大端：

```text
"MFSM 2.1"                                                      8 B
版本号+1 u64 | metaid u64 | zone u32 | term u32 | 保留 u64       32 B
节：名字 4 B | " M.m" 4 B | 长度 u64 | payload | CRC32C 4 B       重复
"[JFS EOF MARKER]"                                              16 B
```

本期只有三个节，顺序固定 NODE、EDGE、FREE。`metaid` 和 term 由外层提供，内核原样写入和读出。

- **NODE**（2.0）：`maxnodeid` u32、节点数 u32；每个节点 42 B 公共头加按类型的尾部；1 字节 0 结束。公共头字段见 9.3：`iflags` 换成持久位，`trashtime` 存秒。文件尾部写长度 u64 和槽数 u32（恒为 0）；符号链接写长度和目标；设备写 rdev；目录没有尾部。
- **EDGE**（1.2）：父 u32、子 u32、保留 u64、名字长度 u16、名字；18 B 全零结束。从根开始，每个目录先写完自己的子边，再按同样顺序进子目录，保证父目录先出现。
- **FREE**（1.1）：条数 u32；每条号 u32、时刻 u32，按队列顺序；最后是 `searchNext`、`freedInodes`、`firstFreedAt`。

加载：

1. 认文件头，逐节读；未知节、节版本过新、边界不对、CRC 不符都失败
2. NODE：按节点数预分配主索引，逐个装入；号重复则失败（JuiceFS 只跳过）
3. EDGE：**尾插**子边链，readdir 顺序因此不变；子项数、nlink、递归统计在这里累加
4. 检查：根在；除根以外每个节点都有父边
5. 任一步失败就丢弃整个对象，不返回半份状态

写出时用流式接口，构造之后不再分配内存，这样 fork 出的子进程可以安全调用。触发时机、fork、落盘文件属于 M1。

格式按 JuiceFS 的文档来写，但没有真实的 JuiceFS 快照可供验证，**不承诺互通**。

## 12. 子树校验和

节点的 `checksum` 缓存“自己和整棵子树内容”的 32 位值，0 表示失效（3.1、12.4）。

- **失效**：改动节点后沿所有父边置 0，遇到已经是 0 的祖先就停。不变式：节点失效时，它的祖先一定都失效。
- **补算**：`updateChecksum(budget)` 从根递归，只重算失效的节点，预算用完就停，下次接着算。外层每 100 ms 调一次，预算 1000。
- **发布**：leader 每 600 s 最多写一条 `CHECKSUM(2,1,值)`。follower 回放时算自己的根校验和来比对。
- **不一致**：默认只告警；开了 `strict` 返回 EMISMATCH。

JuiceFS 文档只说“djb2，种子 5381，混入属性和子项”，没有给出字段顺序。这里自己定：

- 文件和其他非目录：依次混入 inode、type、mode、uid、gid、三个时间、trashtime、eattr、winattr，再加长度、目标或 rdev
- 目录：先混入同样的公共字段，再按子边链顺序混入每个子项的名字和校验和
- 结果为 0 时改成 1

## 13. 代码组织

| 文件（`src/meta/core/`） | 内容 | 对应 JuiceFS |
|---|---|---|
| `Types.h` | 状态码、类型、标志位、`Context`、`Attr` | 附录 |
| `Node.h` | `Node`、`Edge`、`StatsRecord`、`alloc`/`release` | `fsnode`、`fsedge`、`arena` |
| `Cuckoo.h` | 主索引 | `cuckoo` 包 |
| `EdgeTable.{h,cc}` | 名字哈希表 | `fsnodes_edge_find`、`_add`、`_delete` |
| `InodeAllocator.{h,cc}` | 号分配 | `fsnodes_get_next_id0`、`fsnodes_freeinodes` |
| `MetaCore.h` | 唯一的对外类 | — |
| `Tree.cc` | 原语、统计、卷号、校验和 | `fsnodes_link`、`_remove_edge`、`_unlink0`、`_remove_node` |
| `Read.cc` | 找节点、权限、lookup、readdir、readlink、access、getattr | `fs_lookup`、`fs_readdir`、`fs_getattr0` |
| `Write.cc` | 所有写操作 | `fs_univ_create0`、`fs_univ_unlink`、`fs_rename`、`fs_setattr`、`fs_rmr` |
| `Changelog.{h,cc}` | `gen`、转义、解析、回放分派 | `changelog.gen`、`restore_line`、`re_*` |
| `Snapshot.cc` | 快照读写 | `store`、`loadfile` |

对外接口的形状：

```cpp
class MetaCore {
 public:
  explicit MetaCore(Config config);      // 建空的全局根
  Status lookup(Context&, uint32_t parent, std::string_view name, Entry& out);
  Status create(Context&, uint32_t parent, std::string_view name, uint8_t type,
                uint16_t mode, uint16_t cumask, uint32_t rdev, uint8_t copysgid, Entry& out);
  Status rename(Context&, ...);          // 其余操作同一形状
  void   freeInodes(uint32_t now);       // leader 定时调用
  void   updateChecksum(uint32_t now, bool leader);

  std::vector<std::string> takeLog();    // 取走本次产出的日志行，按版本连续
  uint64_t version() const;
  void     skip();                       // raft 自己的日志：只推进版本号
  Status   replay(uint64_t version, std::string_view line);

  void save(SnapshotSink&, uint64_t metaid, uint32_t term) const;
  static std::unique_ptr<MetaCore> load(std::string_view image, Config);
};
```

`Config` 只放本期读取的项，名字和默认值照搬：`FS_READONLY`=0、`NLINK_LIMIT`=32、`SHOW_DIR_STATS`=1、`INODE_REUSE_DELAY`=604800、`KEEP_FREE_INODE_DAYS`=90，以及 `strict`、`zone`。

内核只依赖标准库，不依赖 folly。

## 14. 测试

| 测什么 | 怎么测 |
|---|---|
| 语义 | 随机操作与独立写的朴素模型逐步比对返回码、目录树、属性、统计 |
| 复制 | 每条日志行交给第二个 `MetaCore` 回放；比较逻辑内容（根校验和重算、目录树遍历）。不比较快照字节，因为游标和校验和缓存允许不同 |
| 日志格式 | 固定样例，包括 9.1 给出的行，如 `CREATE(1000,a%2Cb%E4%B8%AD.txt,1,420,18,1000,1000,0,1):5021\|(311,90215)` |
| 错误优先级 | 8.1 和 9.6 的表，构造同时违反两项的请求，验证先报哪个 |
| 预检无副作用 | 每个失败的请求前后，逻辑内容和版本号不变 |
| 主索引 | 与 `unordered_map` 随机比对，跨过翻倍、分裂中、收缩、溢出区 |
| 名字哈希表 | 迁移进行到任意位置时查找都正确；交换产生的同名边 |
| 号分配 | 延迟、压力、回扫、耗尽；follower 游标落后时仍不重号 |
| 不变量 | 每隔若干步从头重算统计、计数、`vid`、校验和，与缓存比对 |
| 快照 | 存后再加载，逻辑内容和 readdir 顺序不变；截断和改坏任意字节都不崩溃，CRC 覆盖的部分必须拒绝 |
| 内存 | 每个小文件不超过 200 B（JuiceFS 不含对象表项为 186 B） |

ASan、UBSan、gcc 13、clang 都要通过。

## 15. 与现有 M0 代码的差距

> `src/meta/core/` 已按本设计重写（按第 16 节各项的现有写法实现），下表只记录重写前的差距。

现有代码（`src/meta/core/`）能用、有测试，但按“更简单”的思路写，和本设计有这些不同：

| 方面 | 现有 M0 | 本设计 | 改动 |
|---|---|---|---|
| 目录索引 | 每目录一棵有序树 | 全局名字哈希 + 子边链 | 重写 |
| 主索引 | 分页数组 | 布谷鸟哈希 | 重写 |
| readdir | 按名字排序、可续读 | 整目录、新建在前 | 改 |
| 执行 | 先定结果填成记录，再由记录改内存 | 同一个函数靠回放位区分 | 重写 |
| 日志 | 二进制 | JuiceFS 文本行 | 重写 |
| 快照 | 自定格式 | `MFSM 2.1` 分节、带 CRC | 重写 |
| 返回值 | errno | 协议状态码 | 改 |
| 时间 | 纳秒，不倒退 | 秒，不限制 | 改 |
| 链接数 | 存计数，准确 | 现数，显示到 32 | 改 |
| 目录 nlink、size | 子目录数 + 2、0 | 递归统计 | 新增 |
| 卷、会话根、winattr、eattr、mapall、rmr、校验和 | 无 | 有 | 新增 |
| 号分配 | 位图、延迟、压力、回扫都有；游标由日志推进 | 游标各副本自己维护，日志带延后列表 | 小改 |

所以实现基本是重写，可以沿用的是号分配器的主体、随机比对测试的框架和参考模型。

## 16. 待确认

1. **2.2 的 F1–F8 是否都接受？** 不接受的项我改回 JuiceFS 的原样。
2. **2.3 是否全部照搬？** 影响最大的是秒级时间戳：`utimensat` 的纳秒会丢，pjdfstest 里检查纳秒的用例会失败，而且以后改要动日志和快照格式。
3. **先用 malloc（E1）是否可以？** 代价是名字长 11–18 字节时每个文件多 16 B，3–10 字节时不多。
