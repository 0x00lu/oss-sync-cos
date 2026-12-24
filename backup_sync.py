#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
发布系统活跃项目备份：阿里云 OSS -> 腾讯云 COS 同步

流程：
  1. 连发布系统库，查出 deploy_type=0（生产）、invalid_status=0（正常）的项目；
  2. 用 db_server_ip 匹配配置文件里的线上白名单，命中才参与同步；
  3. 按 oss_prefix / db_name 组装 OSS 备份文件路径；
  4. 流式拷贝到腾讯云 COS，并做大小校验；失败汇总后钉钉告警。
"""
import os
import sys
import yaml
import hmac
import base64
import hashlib
import json
import time
import urllib.parse
import urllib.request
import argparse
from datetime import datetime, timedelta

import pymysql
import oss2
from qcloud_cos import CosConfig, CosS3Client


# ---------- 工具 ----------
def load_config(path):
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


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


# ---------- 主流程 ----------
def main():
    ap = argparse.ArgumentParser(description="OSS 备份同步到腾讯 COS")
    ap.add_argument("--config", default="backup_sync.yaml", help="配置文件路径")
    ap.add_argument("--date", help="指定日期 YYYY-MM-DD，覆盖配置")
    ap.add_argument("--force", action="store_true", help="COS 已存在也覆盖")
    args = ap.parse_args()

    cfg = load_config(args.config)
    run_dt = resolve_date(cfg, args)
    date_str = run_dt.strftime("%Y-%m-%d")
    hour = cfg["backup"].get("hour")
    hour_str = f"-{hour:02d}" if hour is not None else ""
    suffix = cfg["backup"].get("file_suffix", ".sql.gz")

    # 白名单：归一化 ip -> {code, oss_prefix}
    whitelist = {}
    for s in cfg["db_servers"]:
        whitelist[normalize_ip(s["db_server_ip"])] = {
            "code": s.get("db_server_code", ""),
            "oss_prefix": s["oss_prefix"].strip("/"),
        }

    # 1) 查发布系统库：生产 + 正常 + 库名非空
    rd = cfg["release_db"]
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
            projects = cur.fetchall()
    finally:
        conn.close()

    print(f"发布库查询到生产正常项目 {len(projects)} 个")

    # 2) 初始化 OSS / COS
    oss_auth = oss2.Auth(cfg["aliyun_oss"]["access_key_id"],
                         cfg["aliyun_oss"]["access_key_secret"])
    oss_bucket = oss2.Bucket(oss_auth, cfg["aliyun_oss"]["endpoint"],
                             cfg["aliyun_oss"]["bucket"])

    cos_cfg = CosConfig(Region=cfg["tencent_cos"]["region"],
                        SecretId=cfg["tencent_cos"]["secret_id"],
                        SecretKey=cfg["tencent_cos"]["secret_key"])
    cos_client = CosS3Client(cos_cfg)
    cos_bucket = cfg["tencent_cos"]["bucket"]
    cos_root = cfg["tencent_cos"].get("cos_prefix", "").strip("/")

    results, skipped, failures = [], [], []

    for p in projects:
        db = p["db_name"].strip()
        raw_ip = p["db_server_ip"]
        ip = normalize_ip(raw_ip)
        pname = p.get("project_name", p.get("project_code", ""))

        # 3) 白名单过滤：不在配置里的库服务器跳过
        if ip not in whitelist:
            skipped.append(f"[{pname}] db_server_ip={raw_ip} 不在白名单，跳过")
            continue

        oss_prefix = whitelist[ip]["oss_prefix"]

        # 4) 组装 OSS key：精确名优先，找不到再按当天前缀兜底取最新
        exact_name = f"{db}_{date_str}{hour_str}{suffix}"
        exact_key = f"{oss_prefix}/{db}/{exact_name}"
        source_key = None
        try:
            if oss_bucket.object_exists(exact_key):
                source_key = exact_key
            else:
                list_prefix = f"{oss_prefix}/{db}/{db}_{date_str}"
                files = [o.key for o in oss2.ObjectIteratorV2(
                    oss_bucket, prefix=list_prefix) if o.key.endswith(suffix)]
                if files:
                    source_key = sorted(files)[-1]
        except Exception as e:
            failures.append(f"[{pname}/{db}] 列举 OSS 失败: {e}")
            continue

        if not source_key:
            failures.append(f"[{pname}/{db}] 未找到 {date_str} 的备份文件 (ip={ip})")
            continue

        filename = source_key.rsplit("/", 1)[-1]
        cos_key = f"{cos_root}/{db}/{filename}".strip("/")

        # 5) 同步到 COS
        try:
            if not args.force and cos_client.object_exists(Bucket=cos_bucket, Key=cos_key):
                skipped.append(f"[{pname}/{db}] COS 已存在，跳过: {cos_key}")
                continue

            meta = oss_bucket.head_object(source_key)
            stream = oss_bucket.get_object(source_key)
            cos_client.put_object(Bucket=cos_bucket, Key=cos_key,
                                  Body=stream, ContentLength=int(meta.content_length))

            cos_head = cos_client.head_object(Bucket=cos_bucket, Key=cos_key)
            if int(cos_head["Content-Length"]) != int(meta.content_length):
                failures.append(f"[{pname}/{db}] 大小不一致: OSS={meta.content_length} COS={cos_head['Content-Length']}")
            else:
                results.append(f"[{pname}/{db}] 成功: {filename} ({meta.content_length} bytes)")
        except Exception as e:
            failures.append(f"[{pname}/{db}] 同步失败: {e}")

    # 6) 汇总
    print("=" * 60)
    for r in results:
        print(r)
    if skipped:
        print("-" * 60)
        for s in skipped:
            print(s)
    if failures:
        print("-" * 60)
        for f_ in failures:
            print(f_)
        dt = cfg["dingtalk"]
        send_dingtalk(dt.get("webhook", ""), dt.get("secret", ""),
                      "OSS→COS 备份同步有失败",
                      f"成功 {len(results)}，跳过 {len(skipped)}，失败 {len(failures)}\n" + "\n".join(failures))
        sys.exit(1)

    send_dingtalk(cfg["dingtalk"].get("webhook", ""), cfg["dingtalk"].get("secret", ""),
                  "OSS→COS 备份同步完成",
                  f"成功 {len(results)}，跳过 {len(skipped)}，失败 0")
    print(f"\n全部完成：成功 {len(results)}，跳过 {len(skipped)}")


if __name__ == "__main__":
    main()
