# OSS → COS 数据库备份跨云同步

从发布系统数据库中筛出**生产环境、正常状态**的项目，按数据库服务器白名单过滤，将阿里云 OSS 上的数据库备份文件同步到腾讯云 COS，实现跨地域 / 跨云备份。

## 一、工作流程



```
项目列表（project_code / project_name / db_server_code / db_server_ip / db_name）
   │  优先读本地缓存 project_cache.json（cache_days 内直接复用，不连库）
   │  仅缓存缺失 / 过期 / 加 --refresh-projects 时查发布库：
   │    发布系统库（pub_project），deploy_type=0（生产）、invalid_status=0（正常）、db_name 非空
   ▼
用 db_server_ip 匹配配置文件中的线上白名单
   ▼
命中白名单的项目 → 按配置模板组装 OSS 路径（默认精确名优先，找不到按当天前缀兜底取最新）
   │  并发数由配置 backup.concurrency 或 -j 指定
   ▼
下载 OSS 文件到本地可配置目录 → 上传腾讯云 COS（key 与 OSS 完全一致）→ 大小校验（OSS / 本地 / COS 三方比对）
   ▼
清理本地下载文件 → 写日志（控制台 + 可选日志文件）
   ▼
结果汇总（成功 / 跳过 / 失败 / 熔断跳过）；连续失败达阈值即熔断，钉钉告警并退出码 2
```

## 二、目录结构



```
new-chat/
├── backup_sync.py            # 主脚本
├── backup_sync.yaml.example  # 配置模板（复制为 backup_sync.yaml 后填真实信息）
├── requirements.txt          # Python 依赖
├── downloads/                # 默认本地下载目录（同步完成后自动清理，可配置到其他路径）
└── README.md
```

## 三、环境要求



* Python 3.7 及以上

* 能访问：发布系统 MySQL、阿里云 OSS、腾讯云 COS、（可选）钉钉机器人 webhook

## 四、安装依赖



```
pip install -r requirements.txt
```

依赖说明：



| 包                 | 用途               |
| ----------------- | ---------------- |
| PyMySQL           | 连接发布系统 MySQL（只读） |
| oss2              | 读取阿里云 OSS 备份文件   |
| cos-python-sdk-v5 | 写入腾讯云 COS        |
| PyYAML            | 解析 YAML 配置       |

## 五、配置



```
cp backup_sync.yaml.example backup_sync.yaml
```

编辑 `backup_sync.yaml`，各配置段说明如下。

### 1. release\_db —— 发布系统数据库



| 字段              | 说明                                         |
| --------------- | ------------------------------------------ |
| host / port     | 发布库地址、端口                                   |
| user / password | **只读账号**，不要用高权限账号                          |
| database        | 发布库名                                       |
| cache\_file     | 项目列表本地缓存文件，默认 `project_cache.json`（相对运行目录） |
| cache\_days     | 缓存有效期（天），默认 `7`；`0` 表示每次都查库                |

项目列表的取值顺序：**缓存未过期 → 直接读缓存（不连库）**；缓存缺失 / 过期 / 加 `--refresh-projects` 时才查发布库，并把结果写回缓存。

### 2. aliyun\_oss —— 源端 OSS（只读）



| 字段                                    | 说明                                               |
| ------------------------------------- | ------------------------------------------------ |
| access\_key\_id / access\_key\_secret | 阿里云密钥，子账号仅授 GetObject / ListBucket               |
| endpoint                              | OSS 地域 endpoint，如 `oss-cn-hangzhou.aliyuncs.com` |
| bucket                                | 源 bucket 名                                       |
| prefix\_pattern                       | OSS 前缀生成规则，默认 `{db_server_ip}-{db_server_code}` |
| download\_threads                     | 单文件分片下载线程数，默认 `4`；`1` 为单流下载                   |
| multiget\_threshold\_mb               | 超过该大小（MB）才走分片下载，默认 `64`                        |
| download\_part\_size\_mb              | 分片大小（MB），默认 `16`                                 |

### 3. tencent\_cos —— 目标端 COS（只写）



| 字段                       | 说明                                 |
| ------------------------ | ---------------------------------- |
| secret\_id / secret\_key | 腾讯云密钥，子账号仅授 PutObject / HeadObject |
| region                   | COS 地域，如 `ap-guangzhou`            |
| bucket                   | 目标 bucket（含 APPID 后缀）              |
| upload\_threads          | 单文件分片上传线程数，默认 `4`；`1` 为单流上传             |
| part\_size\_mb           | 分片大小（MB），文件超过该值才分片，默认 `16`，几十 GB 建议 `16~32` |

COS 落点 **key 与 OSS 源 key 完全一致，只有 bucket 不同**，例如：



```
OSS: oss://source-bucket/{oss_prefix}/{db}/{filename}
COS: cos://target-bucket/{oss_prefix}/{db}/{filename}
```

因为路径保持一致，COS 的 bucket 需要能容纳 OSS 里 `oss_prefix` 那一层目录（无需预先建目录，对象存储按 key 自动成层）。

### 4. db\_servers —— 线上库服务器白名单

只有发布表 `db_server_ip` 命中下列任一项的项目才参与同步：



| 字段               | 说明                                            |
| ---------------- | --------------------------------------------- |
| db\_server\_ip   | 线上库服务器地址，即 PolarDB 实例域名（脚本自动去端口、去空格）         |
| db\_server\_code | 库服务器编号，参与 OSS 前缀拼接                            |
| oss\_prefix      | 可选；个别服务器前缀不按 `prefix_pattern` 规则时才需要显式指定      |

OSS 前缀默认由 `aliyun_oss.prefix_pattern` 生成，例如：



```
{db_server_ip}-{db_server_code}
→ pc-xxx.rwlb.rds.aliyuncs.com-polardb-03
```


OSS 源文件 key 拼接规则（可用 `backup.oss_key_pattern` 改）：



```
{oss_prefix}/{db_name}/{filename}
```

其中 `filename` 由 `backup.filename_pattern` 生成，默认 `{db}_{YYYY-MM-DD[-HH]}{suffix}`。

### 5. backup —— 备份文件时间、命名与并发



| 字段                | 说明                                                        |
| ----------------- | --------------------------------------------------------- |
| fixed\_date       | 固定备份日期，留空取运行当天；格式 `YYYY-MM-DD`                            |
| offset\_days      | 日期偏移，`0` 当天、`1` 昨天（备份隔日落地时用）                              |
| hour              | 文件名中的小时；一天多份备份时留空，走 “取当天最新” 兜底                            |
| file\_suffix      | 备份文件后缀，默认 `.sql.gz`                                       |
| filename\_pattern | 备份文件名模板，默认 `{db}_{date}{hour}{suffix}`                     |
| oss\_key\_pattern | OSS 源文件 key 模板，默认 `{oss_prefix}/{db}/{filename}`           |
| concurrency       | 并发同步任务数，默认 `4`；命令行 `-j` 可临时覆盖                             |
| max\_consecutive\_failures | 连续失败熔断阈值，默认 `5`；`0` 关闭熔断                            |

熔断规则：**连续**失败（中间有成功会清零）达到阈值时判定为全局故障，剩余**白名单内**项目不再访问 OSS/COS，
立即停止后续同步、钉钉发送熔断告警，并以退出码 `2` 结束；并发场景下已在执行的任务会跑完当前文件。
白名单外的项目不计入熔断，仍按“跳过”记录日志。熔断日志会附带最近 3 条失败原因，便于直接定位。

**吞吐调优**：总吞吐 ≈ 单文件速率 × 并发；出口带宽允许时直接加大 `concurrency`（如 `8`/`16`）。
若加大并发后总耗时不再线性下降，说明瓶颈是单连接限速，改用分片并发：
大文件走 `aliyun_oss.download_threads` 多线程分片下载 + `tencent_cos.upload_threads` 分片并发上传
（片大小分别由 `download_part_size_mb` / `part_size_mb` 控制）。几十 GB 的文件建议
`part_size_mb: 16~32`、上传线程 `4~8`，同时把 `concurrency` 降到 `2~4`，避免磁盘与内存叠加占用。

**内存控制**：峰值内存 ≈ `并发 × 分片大小 × 分片线程`（下载、上传两阶段不叠加，取较大者）。
例：`concurrency=8`、`part_size_mb=16`、`upload_threads=4` → 8 × 16 × 4 ≈ 512MB，再叠加 Python 基础开销与页缓存。
内存吃紧时按此公式逐项下调，优先降 `concurrency`，其次降 `part_size_mb`（16 → 8），最后降线程数。
程序每个任务结束会执行 `gc` 与 `malloc_trim`，把空闲内存归还系统；启动日志会打印
「分片缓冲估算」一行，可直接对照机器可用内存。

`filename_pattern` 占位符：



| 占位符       | 含义                                  |
| --------- | ----------------------------------- |
| `{db}`    | 数据库名                                |
| `{date}`  | 日期 `YYYY-MM-DD`                     |
| `{hour}`  | 小时，已含前导横线（如 `-23`）；`hour` 未配置时为空字符串 |
| `{suffix}` | 文件后缀，取自 `file_suffix`               |

示例：`filename_pattern: "{db}_{date}{hour}{suffix}"` → `shop_2025-03-05-23.sql.gz`；
改成 `"{db}/{date}{hour}{suffix}"` 则按日期分子目录存放（需与 OSS 实际结构一致）。

精确文件名找不到时，脚本仍按 `{oss_prefix}/{db}/{db}_{date}` 前缀兜底，取当天最新一份。

### 6. local —— 本地下载目录、清理与日志



| 字段                | 说明                                                    |
| ----------------- | ----------------------------------------------------- |
| download\_dir     | OSS 文件下载到本机的目录（绝对路径推荐），需可写且空间足够；默认 `./downloads`      |
| filename\_pattern | 下载到本地的相对路径模板，默认 `{oss_prefix}/{db}/{filename}`（与 OSS 目录一致）；占位符 `{oss_prefix}` `{db}` `{filename}` `{date}` |
| keep\_files       | `false`（默认）同步完成后删除本地文件；`true` 保留下载文件便于排查               |
| log\_file         | 日志文件路径，按天切割、保留 30 天；留空只输出到控制台                         |
| log\_level        | 日志级别，默认 `INFO`，可设 `DEBUG` / `WARNING` / `ERROR`         |

本地落盘结构与 OSS 一致，方便对照排查：



```
download_dir/{oss_prefix}/{db}/{filename}
例：/data/oss-sync-tmp/pc-xxx.rwlb.rds.aliyuncs.com-polardb-03/shop/shop_2026-12-29-23.sql.gz
```

上传并校验通过后立即删除该文件（`keep_files: true` 时保留）。

同步流程：**OSS 下载到本地 → 上传 COS → 大小校验（OSS / 本地 / COS）→ 清理本地文件**。
日志会打印每个库的 **OSS 源路径 `oss://bucket/key`** 与 **COS 目标路径 `cos://bucket/key`**，
以及本地下载路径、字节数和清理结果。

日志中的三类结果分开记录：

| 级别    | 内容                                      | 是否告警 |
| ----- | --------------------------------------- | ---- |
| INFO  | 成功项                                      | 否    |
| INFO  | 跳过项（不在白名单 / COS 已存在），仅记录日志              | 否    |
| ERROR | 白名单内传输失败：失败发生即记录（含 OSS/COS 路径、异常类型与堆栈），汇总后再告警 | 是    |

### 7. dingtalk —— 告警（可选）



| 字段      | 说明                      |
| ------- | ----------------------- |
| webhook | 钉钉机器人 webhook 地址，留空不发告警 |
| secret  | 机器人加签密钥                 |

告警范围：**只有白名单内项目的传输失败才会触发**（含列举 OSS 失败、文件未找到、下载/上传/校验失败）；
不在白名单的跳过项、COS 已存在导致的跳过，只写入日志，不告警。

## 六、使用方法



```
# 1. 同步当天备份（默认）
python3 backup_sync.py --config backup_sync.yaml

# 2. 指定日期补同步
python3 backup_sync.py --date 2025-03-05

# 3. 覆盖 COS 上已存在的同名文件（默认已存在则跳过）
python3 backup_sync.py --force

# 4. 临时指定并发数（覆盖配置里的 backup.concurrency）
python3 backup_sync.py -j 8

# 5. 强制刷新项目列表缓存（新增/下线项目后立刻生效）
python3 backup_sync.py --refresh-projects
```

### 命令行参数



| 参数         | 说明                                      |
| ---------- | --------------------------------------- |
| `--config` | 配置文件路径，默认 `backup_sync.yaml`            |
| `--date`   | 指定备份日期 `YYYY-MM-DD`，覆盖配置里的 `fixed_date` |
| `--force`  | COS 目标已存在也覆盖；默认跳过                       |
| `-j`, `--concurrency` | 并发同步数，覆盖配置里的 `backup.concurrency`    |
| `--refresh-projects` | 忽略本地项目缓存，强制重新查询发布库                |

## 七、定时任务（crontab）

每三天晚上 11 点执行：



```
crontab -e
```



```
0 23 */3 * * cd /opt/backup-sync && /usr/bin/python3 backup_sync.py --config backup_sync.yaml >> /var/log/oss2cos.log 2>&1
```

> 注意：
> cron 环境变量不全，脚本内命令和路径尽量用绝对路径；
> `*/3`
>
>  按日号触发，跨月时间隔可能不均匀；如需严格满 72 小时，在脚本内按上次执行时间戳判断；
> 首次上线建议先手动跑通，再挂定时任务。
> 日志已由脚本写入 `local.log_file`，上面的 `>>` 仅保留标准输出兜底，可省略。

## 八、数据库查询规则

脚本对发布表 `pub_project` 的过滤条件：



```
SELECT project_code, project_name, db_server_code, db_server_ip, db_name
FROM pub_project
WHERE deploy_type = 0          -- 0：生产项目
  AND invalid_status = 0       -- 0：正常（10：已作废）
  AND db_name IS NOT NULL
  AND db_name <> '';
```



* 表中的 `status` 字段未参与过滤；如需按状态再筛，在脚本 SQL 中追加条件即可。

* `db_server_ip` 匹配白名单前会做归一化（去空格、去端口）。

* 查询结果会缓存到 `release_db.cache_file`（默认 `project_cache.json`），`cache_days` 天内重复运行不再连库；
  需要立刻感知新增 / 下线项目时，运行一次 `python3 backup_sync.py --refresh-projects` 即可刷新缓存。

## 九、安全建议



1. `backup_sync.yaml` 含密钥，服务器上执行 `chmod 600 backup_sync.yaml`，并将其加入 `.gitignore`，不要提交到代码仓库。

2. 云上账号使用**最小权限子账号**：OSS 只读、COS 只写、发布库只读。

3. 备份传输与存储按需要开启加密；异地 bucket 开启版本控制与访问审计。

4. 本地下载目录 `local.download_dir` 存放的是明文备份，建议 `chmod 700` 并放在非系统盘 / 独立数据盘。

## 十、常见问题

**Q：某个库提示 “未找到当天备份文件”？**



* 先核对备份文件名日期、小时、后缀是否与配置 `backup` 一致；

* 一天多份备份时把 `hour` 留空，让脚本按前缀取当天最新一份；

* 确认该库服务器的 `db_server_ip`（PolarDB 实例域名）已正确加入 `db_servers` 白名单。

**Q：OSS 前缀和数据库域名对不上怎么办？**



* 前缀默认按 `aliyun_oss.prefix_pattern`（`{db_server_ip}-{db_server_code}`）生成，规则不符时先改这一行即可，不用逐条维护；

* 个别服务器前缀完全不规则时，再在该条 `db_servers` 项里单独写 `oss_prefix` 覆盖。

**Q：报 `CosServiceError` 但没有状态码 / 错误码？**



* 日志已输出 `status=` 与 `code=`，例如 `CosServiceError(status=403, code=AccessDenied)`，按状态码定位；
* 若 `status=403` 出现在 HEAD 上（判断 COS 是否已存在、上传后校验大小），说明子账号缺少
  `cos:HeadObject` / `GetObject` 权限；脚本会降级为“无法判断则继续上传覆盖”，但会失去“已存在跳过”和大小校验能力；
* 建议给子账号补齐读取权限后重跑，恢复完整的跳过与校验逻辑。

**Q：备份文件是 GB 级，本地下载目录会不会被占满？**



* 默认每个文件同步完成后立即删除，只会短时占用“并发数 × 单文件大小”的磁盘空间；

* 并发调大时相应预留更多空间，或把 `local.download_dir` 指向大盘目录；

* 若设置 `keep_files: true` 需自行定期清理该目录。

**Q：下载到一半进程被 kill，本地残留文件怎么办？**



* 残留文件不会自动删除，可直接清空 `download_dir`（脚本只删除本次任务的下载路径，不会清理目录内其他文件）。

**Q：怎么确认备份真的可恢复？**



* 脚本目前做了源 / 目标**大小校验**；建议定期在异地拉起实例做恢复演练，必要时补充行数或解压后完整性校验。

## 十一、退出码



| 退出码 | 含义            |
| --- | ------------- |
| 0   | 全部成功（含跳过项）    |
| 1   | 存在失败项，已触发钉钉告警 |
| 2   | 连续失败达到熔断阈值，已停止后续同步并告警 |