#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
发布系统活跃项目备份：阿里云 OSS -> 腾讯云 COS 同步

流程：
  1. 取项目列表：优先本地缓存（release_db.cache_days 内有效），必要时查发布库
     （deploy_type=0 生产、invalid_status=0 正常、db_name 非空）；
  2. 用 db_server_ip 匹配配置文件里的线上白名单，命中才参与同步；
  3. 按 prefix_pattern 生成 OSS 前缀（如 {db_server_ip}-{db_server_code}），再拼 db_name 与文件名；
  4. 下载到本地可配置目录（local.download_dir），再上传腾讯云 COS 并做大小校验；
  5. 同步完成后清理本地文件，过程写入日志（可选文件日志）；失败汇总后钉钉告警；
  6. 连续失败达到 backup.max_consecutive_failures 即熔断，停止后续同步并告警退出。
"""
import os
import sys
import yaml
import hmac
import base64
import hashlib
import json
import time
import logging
import logging.handlers
import ctypes
import gc
import glob
import threading
import urllib.parse
import urllib.request
import argparse
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor
from itertools import repeat

import pymysql
import oss2
from qcloud_cos import CosConfig, CosS3Client
from qcloud_cos.cos_exception import CosServiceError


# ---------- 工具 ----------
def load_config(path):
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def setup_logging(cfg):
    """控制台 + 可选日志文件输出；日志文件按天切割，保留 30 天"""
    local = cfg.get("local") or {}
    log = logging.getLogger("oss_sync")
    if log.handlers:
        return log
    level = str(local.get("log_level", "INFO")).upper()
    log.setLevel(getattr(logging, level, logging.INFO))

    fmt = logging.Formatter("%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s")
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    log.addHandler(sh)

    log_file = local.get("log_file")
    if log_file:
        log_path = os.path.abspath(log_file)
        log_dir = os.path.dirname(log_path)
        if log_dir:
            os.makedirs(log_dir, exist_ok=True)
        fh = logging.handlers.TimedRotatingFileHandler(
            log_path, when="midnight", backupCount=30, encoding="utf-8")
        fh.setFormatter(fmt)
        log.addHandler(fh)
    return log


def prepare_download_dir(cfg):
    """创建并返回本地下载目录（绝对路径）"""
    d = (cfg.get("local") or {}).get("download_dir") or "downloads"
    path = os.path.abspath(d)
    os.makedirs(path, exist_ok=True)
    return path


def build_local_path(cfg, download_dir, oss_prefix, db, filename, date_str):
    """本地落盘路径：默认与 OSS 目录结构一致 {oss_prefix}/{db}/{filename}"""
    pattern = (cfg.get("local") or {}).get("filename_pattern") or \
        "{oss_prefix}/{db}/{filename}"
    rel = pattern.format(oss_prefix=oss_prefix, db=db, filename=filename, date=date_str)
    path = os.path.abspath(os.path.join(download_dir, rel))
    # 模板写错时避免把文件写到下载目录之外
    if os.path.normcase(os.path.commonpath([download_dir, path])) != os.path.normcase(download_dir):
        raise ValueError(f"本地路径超出下载目录: {path}")
    return path


def normalize_ip(ip):
    """归一化：去空格、去掉端口，兼容 '10.0.0.11:3306' 这种写法"""
    if not ip:
        return ""
    return str(ip).strip().split(":")[0]


def send_dingtalk(webhook, secret, title, text):
    if not webhook:
        return
    timestamp = str(round(time.time() * 1000))
    string_to_sign = f"{timestamp}\n{secret}"
    sign = base64.b64encode(
        hmac.new(secret.encode(), string_to_sign.encode(), hashlib.sha256).digest()
    ).decode()
    url = f"{webhook}&timestamp={timestamp}&sign={urllib.parse.quote(sign)}"
    payload = {"msgtype": "markdown",
               "markdown": {"title": title, "text": f"### {title}\n{text}"}}
    urllib.request.urlopen(urllib.request.Request(
        url, data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"}), timeout=10)


def resolve_date(cfg, args):
    if args.date:
        return datetime.strptime(args.date, "%Y-%m-%d")
    if cfg["backup"].get("fixed_date"):
        return datetime.strptime(cfg["backup"]["fixed_date"], "%Y-%m-%d")
    offset = cfg["backup"].get("offset_days", 0)
    return datetime.now() - timedelta(days=offset)


def query_projects(rd):
    """查发布库：生产 + 正常 + 库名非空，只查一次"""
    conn = pymysql.connect(host=rd["host"], port=rd["port"], user=rd["user"],
                          password=rd["password"], database=rd["database"],
                          charset="utf8mb4", cursorclass=pymysql.cursors.DictCursor)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT project_code, project_name, db_server_code, db_server_ip, db_name
                FROM pub_project
                WHERE deploy_type = 0
                  AND invalid_status = 0
                  AND db_name IS NOT NULL
                  AND db_name <> ''
                """
            )
            return cur.fetchall()
    finally:
        conn.close()


def load_projects(cfg, args, log):
    """取项目列表：缓存未过期直接用，缓存缺失/过期/强制刷新时才查发布库"""
    rd = cfg["release_db"]
    cache_file = rd.get("cache_file") or "project_cache.json"
    cache_days = float(rd.get("cache_days", 7) or 0)
    cache_path = os.path.abspath(cache_file)

    if not args.refresh_projects and cache_days > 0:
        try:
            with open(cache_path, encoding="utf-8") as f:
                cached = json.load(f)
            age_days = (time.time() - float(cached["fetched_at"])) / 86400
            if age_days <= cache_days:
                log.info("使用项目缓存 %s：%d 个项目，%.1f 天前查询（有效期 %g 天）",
                         cache_path, len(cached["projects"]), age_days, cache_days)
                return cached["projects"]
            log.info("项目缓存已过期（%.1f 天 > %g 天），重新查询发布库",
                     age_days, cache_days)
        except FileNotFoundError:
            pass
        except (OSError, ValueError, KeyError, TypeError) as e:
            log.warning("读取项目缓存失败，重新查询发布库: %s", e)

    projects = query_projects(rd)
    try:
        with open(cache_path, "w", encoding="utf-8") as f:
            json.dump({"fetched_at": time.time(),
                       "fetched_at_str": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                       "projects": projects},
                      f, ensure_ascii=False, indent=2)
        log.info("已查询发布库 %d 个项目，缓存到 %s", len(projects), cache_path)
    except OSError as e:
        log.warning("写入项目缓存失败（本次仍使用查询结果）: %s", e)
    return projects


def resolve_workers(cfg, args):
    """并发数：命令行优先，其次配置 backup.concurrency，默认 4"""
    n = args.concurrency or (cfg.get("backup") or {}).get("concurrency", 4)
    try:
        return max(1, int(n))
    except (TypeError, ValueError):
        return 1


def resolve_max_failures(cfg):
    """连续失败熔断阈值：backup.max_consecutive_failures，默认 5；0 表示关闭熔断"""
    n = (cfg.get("backup") or {}).get("max_consecutive_failures", 5)
    try:
        return max(0, int(n))
    except (TypeError, ValueError):
        return 5


class RunState:
    """全局熔断状态：连续失败达到阈值即熔断，后续项目直接跳过，不再访问云存储"""

    def __init__(self, max_failures):
        self.max_failures = max_failures
        self.lock = threading.Lock()
        self.consecutive = 0
        self.tripped = False
        self.tripped_at = 0

    def record(self, status):
        if status == "fail":
            with self.lock:
                if self.tripped:
                    return
                self.consecutive += 1
                if self.max_failures > 0 and self.consecutive >= self.max_failures:
                    self.tripped = True
                    self.tripped_at = self.consecutive
        elif status == "success":
            with self.lock:
                self.consecutive = 0


def build_filename(cfg, db, date_str):
    """按 backup.filename_pattern 生成 OSS 上的备份文件名
    支持占位符：{db} 库名、{date} 日期、{hour} 已含前导横线（如 -23，未配置时为空）、{suffix} 后缀
    """
    b = cfg.get("backup") or {}
    hour = b.get("hour")
    hour_str = f"-{hour:02d}" if hour is not None else ""
    suffix = b.get("file_suffix", ".sql.gz")
    pattern = b.get("filename_pattern") or "{db}_{date}{hour}{suffix}"
    return pattern.format(db=db, date=date_str, hour=hour_str, suffix=suffix)


def build_oss_key(cfg, oss_prefix, db, filename):
    """按 backup.oss_key_pattern 生成 OSS 源文件 key，默认 {oss_prefix}/{db}/{filename}"""
    pattern = (cfg.get("backup") or {}).get("oss_key_pattern") or "{oss_prefix}/{db}/{filename}"
    return pattern.format(oss_prefix=oss_prefix, db=db, filename=filename).strip("/")


def resolve_oss_prefix(cfg, s):
    """OSS 前缀：db_servers[].oss_prefix 配了就优先用，否则按 aliyun_oss.prefix_pattern 生成
    默认规则：{db_server_ip}-{db_server_code}，如 pc-xxx.rwlb.rds.aliyuncs.com-polardb-03
    """
    explicit = (s.get("oss_prefix") or "").strip("/")
    if explicit:
        return explicit
    ip = normalize_ip(s.get("db_server_ip"))
    code = str(s.get("db_server_code") or "").strip()
    if not code:
        return ip
    pattern = (cfg.get("aliyun_oss") or {}).get("prefix_pattern") or \
        "{db_server_ip}-{db_server_code}"
    return pattern.format(db_server_ip=ip, db_server_code=code).strip("/")


def cos_error_text(e):
    """COS 异常转可读文案：CosServiceError 的字符串只有响应头，需补状态码与错误码"""
    if isinstance(e, CosServiceError):
        return (f"CosServiceError(status={e.get_status_code()}, "
                f"code={e.get_error_code()}): {e.get_error_msg()}")
    return f"{type(e).__name__}: {e}"


def cos_object_exists(cos_client, cos_bucket, cos_key, tag, log):
    """判断 COS 对象是否存在；HEAD 被拒绝（401/403）时返回 None，表示无法判断"""
    try:
        return cos_client.object_exists(Bucket=cos_bucket, Key=cos_key)
    except CosServiceError as e:
        if e.get_status_code() in (401, 403):
            log.warning("%s 无法判断 COS 对象是否存在（HEAD 被拒绝，%s），继续上传覆盖",
                        tag, cos_error_text(e))
            return None
        raise


_thread_clients = threading.local()


def estimate_buffer_mb(cfg):
    """估算单任务分片缓冲峰值（MB）：取下载/上传两阶段中较大者"""
    oc = cfg.get("aliyun_oss") or {}
    tc = cfg.get("tencent_cos") or {}
    dl = int(oc.get("download_part_size_mb") or 16) * max(1, int(oc.get("download_threads") or 1))
    ul = int(tc.get("part_size_mb") or 16) * max(1, int(tc.get("upload_threads") or 1))
    return max(dl, ul)


def get_clients(cfg):
    """线程内复用 OSS/COS 客户端，避免每个任务重复创建连接池与 SSL 上下文导致内存累积"""
    cached = getattr(_thread_clients, "value", None)
    if cached is not None and cached[0] is cfg:
        return cached[1], cached[2]
    oss_cfg = cfg["aliyun_oss"]
    oss_bucket = oss2.Bucket(
        oss2.Auth(oss_cfg["access_key_id"], oss_cfg["access_key_secret"]),
        oss_cfg["endpoint"], oss_cfg["bucket"])
    cos_cfg = cfg["tencent_cos"]
    cos_client = CosS3Client(CosConfig(Region=cos_cfg["region"],
                                       SecretId=cos_cfg["secret_id"],
                                       SecretKey=cos_cfg["secret_key"]))
    _thread_clients.value = (cfg, oss_bucket, cos_client)
    return oss_bucket, cos_client


_libc = None


def release_memory():
    """回收任务产生的临时缓冲，并把空闲内存归还操作系统（缓解 glibc 内存高水位）"""
    global _libc
    gc.collect()
    if _libc is None:
        try:
            _libc = ctypes.CDLL("libc.so.6")
        except Exception:
            _libc = False
    if _libc:
        try:
            _libc.malloc_trim(0)
        except Exception:
            pass


def download_from_oss(cfg, oss_bucket, source_key, local_path, oss_size, tag, log):
    """下载 OSS 文件；大文件按配置走多线程分片下载"""
    oc = cfg.get("aliyun_oss") or {}
    threads = int(oc.get("download_threads") or 1)
    threshold = int(oc.get("multiget_threshold_mb") or 64) * 1024 * 1024
    part_size = int(oc.get("download_part_size_mb") or 16) * 1024 * 1024
    if threads > 1 and oss_size > threshold:
        log.info("%s 分片下载：%d 线程，分片 %dMB", tag, threads, part_size // 1024 // 1024)
        oss2.resumable_download(oss_bucket, source_key, local_path,
                                multiget_threshold=threshold,
                                part_size=part_size, num_threads=threads)
    else:
        oss_bucket.get_object_to_file(source_key, local_path)


def cleanup_download_artifacts(local_path):
    """清理分片下载可能残留的 .py-oss-* 临时文件（仅限该文件所在目录）"""
    for p in glob.glob(os.path.join(os.path.dirname(local_path), "*py-oss*")):
        try:
            os.remove(p)
        except OSError:
            pass


def upload_to_cos(cfg, cos_client, cos_bucket, cos_key, local_path, local_size, tag, log):
    """上传到 COS；大文件按配置走分片并发上传"""
    tc = cfg.get("tencent_cos") or {}
    threads = int(tc.get("upload_threads") or 1)
    part_mb = int(tc.get("part_size_mb") or 16)
    if threads > 1 and local_size > part_mb * 1024 * 1024:
        log.info("%s 分片上传：%d 线程，分片 %dMB", tag, threads, part_mb)
        cos_client.upload_file(Bucket=cos_bucket, Key=cos_key,
                               LocalFilePath=local_path,
                               PartSize=part_mb, MAXThread=threads)
    else:
        with open(local_path, "rb") as f:
            # ContentLength 必须是字符串：新版 requests 不接受 int 类型的 header
            cos_client.put_object(Bucket=cos_bucket, Key=cos_key,
                                  Body=f, ContentLength=str(local_size))


def sync_one_project(p, ctx):
    """同步单个项目，返回 (状态, 描述)；状态为 success / skip / fail / abort"""
    cfg = ctx["cfg"]
    date_str = ctx["date_str"]
    db = (p.get("db_name") or "").strip()
    pname = p.get("project_name") or p.get("project_code") or ""
    tag = f"[{pname}/{db}]"
    raw_ip = p.get("db_server_ip")
    ip = normalize_ip(raw_ip)
    log = logging.getLogger("oss_sync")

    def fail(msg, exc_info=False):
        """失败即时落日志（带线程名），再返回给汇总"""
        log.error(msg, exc_info=exc_info)
        return "fail", msg

    # 1) 白名单过滤：不在配置里的库服务器跳过
    wl = ctx["whitelist"].get(ip)
    if not wl:
        return "skip", f"{tag} db_server_ip={raw_ip} 不在白名单，跳过"
    oss_prefix = wl["oss_prefix"]

    # 熔断后不再访问云存储（白名单外的项目仍按跳过处理，不计入熔断）
    if ctx["state"].tripped:
        return "abort", f"{tag} 已熔断（全局连续失败），跳过"

    # 2) 复用线程内客户端，避免每个任务重复建连
    oss_bucket, cos_client = get_clients(cfg)
    cos_bucket = cfg["tencent_cos"]["bucket"]
    oss_bucket_url = f"oss://{oss_bucket.bucket_name}"
    cos_bucket_url = f"cos://{cos_bucket}"

    # 3) 组装 OSS key：精确名优先，找不到再按当天前缀兜底取最新
    filename = build_filename(cfg, db, date_str)
    suffix = (cfg.get("backup") or {}).get("file_suffix", ".sql.gz")
    source_key = None
    try:
        exact_key = build_oss_key(cfg, oss_prefix, db, filename)
        if oss_bucket.object_exists(exact_key):
            source_key = exact_key
        else:
            list_prefix = f"{oss_prefix}/{db}/{db}_{date_str}"
            files = [o.key for o in oss2.ObjectIteratorV2(
                oss_bucket, prefix=list_prefix) if o.key.endswith(suffix)]
            if files:
                source_key = sorted(files)[-1]
    except Exception as e:
        return fail(f"{tag} 列举 OSS 失败 (前缀 {oss_bucket_url}/{oss_prefix}/{db}/): "
                    f"{type(e).__name__}: {e}", exc_info=True)

    if not source_key:
        return fail(f"{tag} 未找到 {date_str} 的备份文件: {oss_bucket_url}/{exact_key}")

    filename = source_key.rsplit("/", 1)[-1]
    # COS 路径与 OSS 完全一致，只有 bucket 不同
    cos_key = source_key.strip("/")
    local_cfg = cfg.get("local") or {}
    log.info("%s OSS 源路径: %s/%s", tag, oss_bucket_url, source_key)
    log.info("%s COS 目标路径: %s/%s", tag, cos_bucket_url, cos_key)

    # 4) 下载到本地 -> 上传 COS -> 校验 -> 清理
    try:
        local_path = build_local_path(cfg, ctx["download_dir"], oss_prefix,
                                      db, filename, date_str)
        local_dir = os.path.dirname(local_path)
        if local_dir:
            os.makedirs(local_dir, exist_ok=True)
    except (OSError, ValueError) as e:
        return fail(f"{tag} 准备本地目录失败: {type(e).__name__}: {e}", exc_info=True)

    try:
        exists = False if ctx["force"] else cos_object_exists(
            cos_client, cos_bucket, cos_key, tag, log)
        if exists:
            return "skip", f"{tag} COS 已存在，跳过: {cos_key}"

        meta = oss_bucket.head_object(source_key)
        oss_size = int(meta.content_length)
        download_from_oss(cfg, oss_bucket, source_key, local_path, oss_size, tag, log)
        local_size = os.path.getsize(local_path)
        log.info("%s 已下载到本地: %s (%d bytes)", tag, local_path, local_size)
        if local_size != oss_size:
            return fail(f"{tag} 下载大小校验失败: OSS={oss_size} 本地={local_size} "
                        f"({oss_bucket_url}/{source_key} -> {local_path})")

        upload_to_cos(cfg, cos_client, cos_bucket, cos_key, local_path,
                      local_size, tag, log)

        cos_size = None
        try:
            cos_head = cos_client.head_object(Bucket=cos_bucket, Key=cos_key)
            cos_size = int(cos_head["Content-Length"])
        except CosServiceError as e:
            if e.get_status_code() not in (401, 403):
                raise
            log.warning("%s 无法校验 COS 文件大小（HEAD 被拒绝，%s），按上传成功处理",
                        tag, cos_error_text(e))

        if cos_size is not None and cos_size != local_size:
            return fail(f"{tag} COS 上传后大小校验失败: 本地={local_size} "
                        f"COS={cos_size} ({cos_bucket_url}/{cos_key})")
        if cos_size is None:
            log.info("%s 已上传到 COS（HEAD 无权限，未做大小校验）(%d bytes)",
                     tag, local_size)
        else:
            log.info("%s 已上传到 COS 并校验通过 (%d bytes)", tag, local_size)
        return "success", f"{tag} 成功: {filename} ({local_size} bytes)"
    except Exception as e:
        return fail(f"{tag} 同步失败 ({oss_bucket_url}/{source_key} -> "
                    f"{cos_bucket_url}/{cos_key}): {cos_error_text(e)}", exc_info=True)
    finally:
        # 5) 清理本地文件（keep_files=true 时保留，便于排查）
        if not local_cfg.get("keep_files", False):
            try:
                os.remove(local_path)
                log.info("%s 已清理本地文件: %s", tag, local_path)
            except FileNotFoundError:
                pass
            except OSError as e:
                log.warning("%s 清理本地文件失败: %s (%s)", tag, local_path, e)
            cleanup_download_artifacts(local_path)


def run_one_project(p, ctx):
    """任务入口：记录执行结果，用于统计连续失败并触发熔断"""
    status, msg = sync_one_project(p, ctx)
    ctx["state"].record(status)
    # 每个任务结束回收分片缓冲并归还空闲内存，避免长时间运行后内存高水位不下降
    release_memory()
    return status, msg


# ---------- 主流程 ----------
def main():
    ap = argparse.ArgumentParser(description="OSS 备份同步到腾讯 COS")
    ap.add_argument("--config", default="backup_sync.yaml", help="配置文件路径")
    ap.add_argument("--date", help="指定日期 YYYY-MM-DD，覆盖配置")
    ap.add_argument("--force", action="store_true", help="COS 已存在也覆盖")
    ap.add_argument("-j", "--concurrency", type=int,
                    help="并发同步数，覆盖配置里的 backup.concurrency")
    ap.add_argument("--refresh-projects", action="store_true",
                    help="忽略本地项目缓存，强制重新查询发布库")
    args = ap.parse_args()

    cfg = load_config(args.config)
    log = setup_logging(cfg)
    run_dt = resolve_date(cfg, args)
    date_str = run_dt.strftime("%Y-%m-%d")
    workers = resolve_workers(cfg, args)
    download_dir = prepare_download_dir(cfg)
    state = RunState(resolve_max_failures(cfg))

    # 白名单：归一化 ip -> {code, oss_prefix}
    whitelist = {}
    for s in cfg["db_servers"]:
        whitelist[normalize_ip(s["db_server_ip"])] = {
            "code": s.get("db_server_code", ""),
            "oss_prefix": resolve_oss_prefix(cfg, s),
        }

    # 1) 取项目列表：优先本地缓存，必要时才查发布库
    projects = load_projects(cfg, args, log)

    log.info("待同步候选项目 %d 个，下载目录 %s，并发 %d，熔断阈值 %s",
             len(projects), download_dir, workers,
             state.max_failures if state.max_failures > 0 else "已关闭")
    per_task = estimate_buffer_mb(cfg)
    log.info("分片缓冲估算：单任务约 %dMB，并发 %d 时约 %dMB（不含 Python 基础开销与页缓存）",
             per_task, workers, per_task * workers)

    # 2) 并发同步：每个项目一个任务，结果按项目顺序返回
    ctx = {"cfg": cfg, "date_str": date_str, "whitelist": whitelist,
           "force": args.force, "download_dir": download_dir, "state": state}
    results, skipped, failures, aborted = [], [], [], []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        # 边执行边归类，避免把全部结果再整体缓存一份
        for status, msg in pool.map(run_one_project, projects, repeat(ctx)):
            if status == "success":
                results.append(msg)
            elif status == "skip":
                skipped.append(msg)
            elif status == "abort":
                aborted.append(msg)
            else:
                failures.append(msg)

    # 3) 汇总：跳过项只记日志；白名单内的传输失败才钉钉告警
    log.info("=" * 60)
    log.info("同步结果：成功 %d，跳过 %d，失败 %d，熔断跳过 %d",
             len(results), len(skipped), len(failures), len(aborted))
    if results:
        log.info("--- 成功 %d ---", len(results))
        for r in results:
            log.info(r)
    if skipped:
        log.info("--- 跳过 %d（不在白名单 / COS 已存在，仅记录日志） ---", len(skipped))
        for s in skipped:
            log.info(s)
    if failures:
        log.error("--- 失败 %d（原因见上方 ERROR 行，将钉钉告警） ---", len(failures))
    if aborted:
        log.warning("--- 熔断跳过 %d（未访问 OSS/COS） ---", len(aborted))

    dt = cfg["dingtalk"]
    if state.tripped:
        msg = (f"全局故障熔断：连续失败 {state.tripped_at} 次，"
               f"剩余 {len(aborted)} 个白名单项目未执行\n最近失败：\n"
               + "\n".join(failures[-3:]))
        log.error(msg)
        send_dingtalk(dt.get("webhook", ""), dt.get("secret", ""),
                      "OSS→COS 备份同步已熔断（全局故障）",
                      f"连续失败 {state.tripped_at} 次触发熔断，成功 {len(results)}，"
                      f"跳过 {len(skipped)}，失败 {len(failures)}，未执行 {len(aborted)}\n"
                      + "\n".join(failures[:10]))
        sys.exit(2)

    if failures:
        send_dingtalk(dt.get("webhook", ""), dt.get("secret", ""),
                      "OSS→COS 备份同步有失败",
                      f"成功 {len(results)}，跳过 {len(skipped)}，失败 {len(failures)}\n" + "\n".join(failures))
        sys.exit(1)

    send_dingtalk(dt.get("webhook", ""), dt.get("secret", ""),
                  "OSS→COS 备份同步完成",
                  f"成功 {len(results)}，跳过 {len(skipped)}，失败 0")
    log.info("全部完成：成功 %d，跳过 %d", len(results), len(skipped))


if __name__ == "__main__":
    main()
