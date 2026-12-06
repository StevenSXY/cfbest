#!/usr/bin/env python3
"""merge-history: cfip 当次测速 + 历史优质节点池合并（健康驱逐 + 每日速度复测）。

三层保障：
1. 补位： 当次缺席但历史速度 >= MIN_HISTORY_SPEED 且 TCP 存活的节点，以历史速度插入合并列表
2. 健康驱逐：每轮全池 TCP 预检，连续 MISS_MAX 轮失败即移除 —— 节点生死由实测决定，
   与上游 IP 源是否包含、时间窗口无关（不再有过期即删）
3. 每日速度复测：每 SPEED_CHECK_INTERVAL_H 小时全池真实测速，连续 DEGRADE_MAX 次
   低于 DEGRADE_THRESHOLD 才降级移除 —— 保证"活着且仍然优质"

2026-09-12 修复（原版由 v4-flash 生成，数据口径不可靠）：
- 复测改为节点级到期判定。旧版「任一节点缺 last_speed_check 就全池复测」+ update_pool 不写
  该字段 → 每小时都触发全池复测（实测 57/59 轮，3855 节点次 ≈ 7.5GB/3.3天），并把
  DEGRADE_MAX=3 的时间窗从 3 天压缩到 3 小时 → 3.3 天 264 次驱逐 / 159 唯一节点。
- 单轮降级比例 > DEGRADE_MASS_RATIO 熔断，防批量误清洗（实测有一轮 98 节点里 60 个降级，
  健康比例 39% 高于保护阈值 30% 未触发 → 一次性永久驱逐 40 个节点）。
- 驱逐前留档 (eviction_history.json)：重新入池时恢复历史 count，功勋不清零。
- 池容量上限 MAX_POOL_SIZE，超出淘汰功勋最低且不在当次榜的条目。

用法: python3 merge-history.py --best best_ips.txt --pool history_pool.json [--history eviction_history.json]
"""

import argparse
import asyncio
import json
import re
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

MIN_HISTORY_SPEED = 15.0    # 补位门槛（Mbps）
MISS_MAX = 3                # 基础容错轮数（新面孔 count<3）——从 MISS_BASE 推导, 保留兼容引用
MISS_BASE = 3               # 基础容错轮数（新面孔）
MISS_PER_COUNT = 2          # 每累计 2 次上榜, 容错 +1 轮（功勋制）
MISS_MAX_CAP = 8            # 容错轮数上限（防止真死节点被无限豁免）
SPEED_CHECK_INTERVAL_H = 24 # 全池速度复测间隔（小时）
DEGRADE_THRESHOLD = 12.0    # 复测低于此值视为降级（Mbps）
DEGRADE_MAX = 3             # 连续降级 N 次 → 移除（约 3 天）
TCP_TIMEOUT = 3.5           # TCP 预检超时（秒）——1.5s 在出口 RTT 劣化期(94-209ms)会大面积误判死亡,
                            # 导致池存活率假性 0-22% → 补位机制哑火(2026-09-10 实测)
TCP_WORKERS = 50            # TCP 预检并发
LAT_PROBES = 3              # 每个节点握手次数, 取最小值。见 tcp_alive 注释:
                            # 单次握手含首次连接惩罚, 同一节点实测可差 100ms。
                            # 3 次 × 80 节点 ≈ 多花 2-3 秒, 但延迟数字才可信。
SPEED_WORKERS = 8           # 速度复测并发
SPEED_DOWNLOAD_BYTES = 10000000 # 复测下载量（10MB/节点，与 cfip 主测速口径统一）。
                                # 原 2MB 在 200ms RTT 下慢启动期占比过半, 实测低估 2.9~3.7 倍
                                # (2026-11-25: 47.131.106.251 2MB=16.53M vs 10MB=61.07M),
                                # 导致 DEGRADE_THRESHOLD=12M 把合格节点大面积误杀 → 补位候选全不达标。
                                # 代价: 50 节点 ≈ 500MB/轮, 3 轮/天 ≈ 1.5GB/天。
SPEED_TIMEOUT = 20          # 单节点复测超时（秒）；10MB 口径下 15s 偏紧
FAST_MIN = 25.0             # ★ 速度门槛 (Mbps)。V5 回退 11-26 原值 (>25M)。
                            # 12-02 曾提到 30M, 但用户选 A: 保持基线行为,
                            # 只在「测量可信度」上加码, 不在「门槛高低」上加码。
# ── 延迟判据 (2026-12-05 新增) ──
# 依据: 用户主要刷 X/YouTube/TikTok, 这三个都是「大量小请求」型应用,
# 带宽 8M 就够 1080p, 真正决定体验的是每个请求要等多久。
# 实测断层: 优质档 74-115ms, 劣质档 239-322ms, 150ms 落在断层上。
LAT_STAR_MAX = 120.0        # ★ 的延迟上限 (ms)。2026-12-05 用户选 A(严格精选):
                            # 150ms 会给出 15-18 个 ★, 稀释了「一眼可辨」的价值。
                            # 120ms 落在实测最低档(74/84/109/119ms)内, 约 5-8 个。
LAT_OK_MAX = 250.0          # ☆ 的延迟上限 (ms)
STAR_MIN_SPEED = 25.0       # ★ 的速度下限 (Mbps)
OK_MIN_SPEED = 15.0         # ☆ 的速度下限 (Mbps)。原 12M 会放进一堆勉强可用的节点
STABLE_MAX = 10.0           # ★/☆ 的 CV 上限 (%)。超过即「不稳」, 再快也不标。
UNSTABLE_MAX = 30.0         # ☆ 的 CV 上限 (%)。CV >= 30 时不打任何标记 ——
                            # 实测有节点 cv=92.9 / 75.8 仍被标 ☆, 混进「轻微抖动」里,
                            # 让 ☆ 失去区分度。这类节点的速度数字本身不可信。
CV_STALE_H = 6.0            # CV 新鲜期(小时)。当次榜的 CV 来自上一轮 merge 写入的
                            # best_ips.txt, 不查时间戳会让旧 CV 混进本轮判定。
                            # (2026-12-05 收回 6h: 原放宽至 12h 的理由是「给 star_streak
                            # 累积更多机会」, streak 已删除, 该理由随之消失。)
NETWORK_FAIL_RATIO = 0.30   # 全池 TCP 存活率低于此值 → 判定网络故障期, 跳过驱逐/miss 累计
DEGRADE_MASS_RATIO = 0.40   # 单轮复测降级比例高于此值 → 线路级劣化, 本轮不累计 degrade
                            # (2026-09-12 实测: 98 节点复测降级 60 个/健康比例 39%, 高于 30% 保护阈值,
                            #  未熔断 → 40 个节点被一次性永久驱逐)
MAX_POOL_SIZE = 120         # 池容量上限。(2026-12-02 V5 回调: 由 50 恢复 120 —— 用户选 A,
                            # 保持 11-26 行为, 不在缩小筛子这条路上继续加码。50 那次实测
                            # 因淘汰判据只排除当次榜而误删 13 条榜单节点, 含 2 个 ★。)
RESTORE_COUNT_CAP = 6       # 重新入池时恢复的历史 count 上限。原 16 → miss 容错直接顶到上限 8 轮,
                            # 等于把「已被驱逐过的差节点」永久豁免 8 轮, 且每次驱逐都留档 →
                            # 驱逐机制实际失效(2026-11-25 实测 123.111.169.70 历史驱逐 3 次仍 count=17)。
                            # 6 → 容错 3+6//2=6 轮, 仍给优质回池节点缓冲, 但不再无上限洗活。
MIN_RATIO_SAMPLE = 8        # 比例类判据(健康比例/降级比例)的最少样本数, 样本不足时只记录不判定
PENDING_DEGRADE_STRIKES = 2 # 连续 N 轮补位实测 < 12M 才 degrade+1 (容忍抖动型节点:
                            # 60.130.209.253 在 0.4M 与 32M 间摆动, 单轮判定会误杀)
SPEED_STALE_H = 6           # 池内 speed 超过此小时数 → 榜单标 ~ 表示数字存疑
                            # 2026-11-30: 实测 9 条节点 speed 超 24h 未刷新(最久 47h),
                            # 仍按旧值参与排序与 ★ 判定, 会误导手动选节点。
PROBE_STATS_MIN = 5         # 补位实测成功率判据的最少样本数
PROBE_DEAD_MIN = 8          # 彻底死节点判据: 实测机会 >= 8 次且成功 0 次才清。
                            # 刻意从严 —— 这不是筛选, 是清理已证明通不了的节点。
PROBE_STATS_RATIO = 0.25    # 实测成功率低于此值 → 驱逐(低效节点)
                            # 阈值取 25% 而非 33%: 45.8.173.99 成功率 33% 但池内速度 47M,
                            # 属高价值难命中节点, 不该被清。实测数据 2026-11-22~30。
SPEED_FAIL_MAX = 3          # 连续复测失败上限(测速失败驱逐)。与 DEGRADE_MAX 同为 3 次 ≈3 天。
                            # 存在的理由: TCP 存活但 HTTPS 测速持续失败的节点, 旧版既不扣 miss
                            # (TCP 活着) 也不累计 degrade(没有速度值) → 永久卡在池里。
                            # 2026-09-14 实测 134.185.123.54:443 卡 75h, miss=0 degrade=0。
SPEED_FAIL_MASS_RATIO = 0.50  # 单轮测速失败比例熔断: 链路级故障时不清池

LINK_SLOW_FACTOR = 0.25     # 链路降级期补位/兜底的相对阈值倍率:
                            # 阈值 = min(DEGRADE_THRESHOLD, 本轮复测中位数 × 倍率)
                            # 依据: 12:06 健康比例 0% 时硬阈值 12M 把 15 个 20M 级节点全判出局
                            # (06:01 同批节点实测 19-21M), 榜从 16 条塌到 2 条。
                            # 0.25 = 环境整体慢 4 倍时仍只放行该环境中相对最快的头部节点。
ABS_MIN_SPEED = 4.0         # 入榜绝对下限 (Mbps), 不随链路降级缩放:
                            # 榜是给用户直接用的, 低于 4M 的节点入库只会把连接导到更差路径。
                            # 实测: 链路降级期相对阈值 1.0M 会放行 1.06M 的节点进榜。

POOL_FILL_TARGET = 15       # 榜条数低于此值时启用「池兜底补厚」(阶段 C2)
                            # 依据: 2026-11-08 12:06 单轮噪声只出 2 条上榜, 而同池 57 个 ≥12M;
                            # 老逻辑没有兜底, 单轮测速失真 = 全网榜单失真。
BEST_TOP_N = 0              # 榜单截断条数。0 = 不截断 (2026-12-02 V5 用户选 A:
                            # 保持 11-26 行为, 客户端节点数不下调)。原先设 32 是因为
                            # 「58 条手动测延迟太慢」, 但截断会砍掉大量 ≥25M 的可用节点。
POOL_FILL_MAX = 20          # 单轮兜底最多测几个 (每个 2MB, 上限 40MB/轮) —— 控制流量成本

# 格式: `ip:port#REGION_1 [45.84M cv1.7 115ms] ★` —— cv 和 lat 都可选,
# 且可单独出现(无 cv 但有 lat)。2026-12-05 加 lat 后必须让 cv 组也可选。
LINE_RE = re.compile(r"^([\d\.]+):(\d+)#([A-Z]+)_(\d+)\s+\[([\d\.]+)M(?:\s+cv([\d\.]+))?(?:\s+(\d+)ms)?\]")


def load_full_cv(path: Path) -> dict:
    """从 full_ips.txt 读 [ip:port → cv]，补 best_ips.txt 里缺失的 CV。

    2026-12-04 数据链断裂修复: update.py 会同时写 best/full, 但 merge-history.py
    在自己的轮次里重写 best 时用的 render_row 不写 CV(已修), 于是只要某一轮是
    merge-history 收尾, 下一轮 parse_best 就拿到 cv=None, 主测速节点全部无标记。
    full_ips.txt 不受影响(merge-history 不写它), 是 CV 的可靠来源。
    """
    out = {}
    if not path.exists():
        return out
    for line in path.read_text().splitlines():
        m = LINE_RE.match(line.strip())
        if not m:
            continue
        ip, port, _region, _idx, _speed, cv, _lat = m.groups()
        if cv:
            out[f"{ip}:{port}"] = float(cv)
    return out


def parse_best(path: Path):
    """解析 best_ips.txt → [(ip, port, region, idx, speed_mbps, cv_pct|None)]"""
    rows = []
    if not path.exists():
        return rows
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line:
            continue
        m = LINE_RE.match(line)
        if not m:
            continue
        ip, port, region, idx, speed, cv, _lat = m.groups()
        rows.append((ip, int(port), region, int(idx), float(speed),
                     float(cv) if cv else None))
    return rows


def load_pool(path: Path):
    """加载历史池（无时间过期，仅结构校验）。

    ⚠️ 读失败必须显式报错，不能静默返回 {}。
    2026-12-05 实测: 某轮 load_pool 抛异常被 except 吞掉 → 返回 {} → 阶段 A 跳过
    → alive_keys 为空 → 补位候选 0 个 → 榜单从 47 条塌到 18 条, 且全程只打印
    「无补位候选」一句, 看不出是读池失败。静默降级比崩溃危险: 崩溃会重建,
    静默降级会安静地把烂榜单推给客户端。
    """
    if not path.exists():
        print(f"[merge-history] ⚠️ 池文件不存在: {path} (按空池处理)", file=sys.stderr)
        return {}
    try:
        raw = path.read_text()
        pool = json.loads(raw)
    except Exception as e:
        print(f"[merge-history] ❌ 池文件读取失败: {path} → {type(e).__name__}: {e}",
              file=sys.stderr)
        print(f"[merge-history] ❌ 文件大小 {path.stat().st_size if path.exists() else 0} 字节"
              f" → 本轮无补位, 榜单将只剩当次测速结果", file=sys.stderr)
        return {}
    if not isinstance(pool, dict):
        print(f"[merge-history] ❌ 池文件结构异常: 顶层是 {type(pool).__name__}, 期望 dict",
              file=sys.stderr)
        return {}
    return pool


def pool_items(pool):
    """池 → [(key, ip, port, region, speed)]"""
    items = []
    for key, rec in pool.items():
        ip, port = key.rsplit(":", 1)
        items.append((key, ip, int(port), rec.get("region", ""), rec.get("speed", 0.0)))
    return items


def load_history(path: Path):
    """加载驱逐历史(功勋档案): key → {evictions, max_count, last_reason, last_ts}"""
    try:
        return json.loads(path.read_text()) if path.exists() else {}
    except Exception:
        return {}


def save_history(path: Path, hist):
    try:
        path.write_text(json.dumps(hist, ensure_ascii=False, indent=1))
    except Exception as e:
        print(f"[merge-history] ⚠️ 驱逐历史写入失败: {e}")


def record_eviction(hist, pool, keys, reason, now):
    """驱逐前留档: 保留节点功勋(count)与原因。
    2026-09-12 实测问题: 被驱逐节点若仍在当次榜, update_pool 会重新入池且 count=1,
    功勋容错清零 → 下轮再被驱逐, 3.3 天出现 264 次驱逐 / 159 个唯一节点(单节点最多 7 次)。
    2026-11-30: 追加保存 probe 统计。原实现驱逐后 probe 丢失, 节点若下一轮进了当次榜
    就会以 probe={n:0,ok:0} 重入池, 等于低效判据被清空重来(实测 161.117.181.127
    被判低效驱逐的同一秒被 update_pool 重新入池, 15 次实测记录全丢)。"""
    for k in keys:
        rec = hist.setdefault(k, {"evictions": 0, "max_count": 0, "last_reason": "", "last_ts": ""})
        rec["evictions"] = rec.get("evictions", 0) + 1
        rec["max_count"] = max(int(rec.get("max_count", 0)), int(pool.get(k, {}).get("count", 0)))
        rec["last_reason"] = reason
        rec["last_ts"] = now.isoformat(timespec="minutes")
        probe = pool.get(k, {}).get("probe")
        if probe:
            rec["probe"] = probe


def speed_check_due(rec, now):
    """节点级复测到期判定(替代旧版「任一节点缺失就越级全池复测」)"""
    last = rec.get("last_speed_check")
    if not last:
        return True
    try:
        return now - datetime.fromisoformat(last) >= timedelta(hours=SPEED_CHECK_INTERVAL_H)
    except Exception:
        return True


def update_pool(pool, rows, hist=None):
    """当次结果刷新池：同 key 更新 speed/ts/count 并重置 miss/degrade, 同时刷新 last_speed_check
    —— 主测速已经真实测过这些节点, 不打标会让它们下一轮被全池复测重复测一遍
    (2026-09-12 根因: 旧版新条目不写 last_speed_check → 每小时都有新节点入池 →
     24h 复测间隔形同虚设, 实测 57/59 轮触发全池复测)。"""
    now = datetime.now()
    now_s = now.isoformat(timespec="minutes")
    for ip, port, region, _idx, speed, _cv in rows:
        key = f"{ip}:{port}"
        if key in pool:
            pool[key].update({
                "speed": speed,
                "ts": now_s,
                "count": pool[key].get("count", 0) + 1,
                "miss": 0,
                "degrade": 0,
                "speed_fail": 0,   # 上了当次榜 = 实测可用, 失败计数清零
                "last_speed_check": now_s,
            })
        else:
            hrec = hist.get(key, {}) if hist else {}
            restored = min(int(hrec.get("max_count", 0)), RESTORE_COUNT_CAP)
            pool[key] = {
                "speed": speed, "ts": now_s, "region": region,
                "count": 1 + restored, "miss": 0, "degrade": 0,
                "speed_fail": 0,
                "last_speed_check": now_s,
            }
            # 带回归属的 probe 统计(2026-11-30): 长期成功率不该被一次上榜抹掉。
            # 本节成功算作一次 probe 采样(ok+1, n+1), 历史失败次数保留。
            hprobe = hrec.get("probe") if hrec else None
            if hprobe:
                pool[key]["probe"] = {"n": int(hprobe.get("n", 0)) + 1,
                                      "ok": int(hprobe.get("ok", 0)) + 1}
            else:
                pool[key]["probe"] = {"n": 1, "ok": 1}
            if restored:
                print(f"[merge-history] ♻️ {key} 重新入池, 恢复功勋 count={1 + restored} "
                      f"(历史驱逐 {hrec.get('evictions', 0)} 次)")
            if hprobe:
                pr = pool[key]["probe"]
                print(f"[merge-history] ♻️ {key} 恢复实测历史 probe={pr['ok']}/{pr['n']}"
                      f" ({pr['ok']/pr['n']:.0%})")
    return pool


async def tcp_alive(ip: str, port: int, timeout: float):
    """TCP 握手连通性 + 延迟(ms)。返回延迟或 None(不通)。

    2026-12-05: 原实现只返回 bool, 把握手耗时丢掉了。而握手耗时正是
    小火箭 CONNECT 连通性测试测的东西 —— 用户刷 X/YouTube/TikTok 时
    真正感知的也是它。

    2026-12-05 二次修正: 单次握手存在「首次连接惩罚」(DNS 缓存空、NAT
    建表、路由查找), 实测同一节点 10 分钟内从 179ms 变 80ms。而抖动与
    排队只会让延迟变大、不会变小, 所以 N 次取最小值最接近真实链路 RTT。
    实测依据: 并发 1/6/50 三档测出的中位差异 <15ms, 证明并发不是主因,
    单次采样才是。
    """
    import time as _t
    best = None
    for _ in range(LAT_PROBES):
        t0 = _t.perf_counter()
        try:
            _, writer = await asyncio.wait_for(
                asyncio.open_connection(ip, port), timeout=timeout
            )
            lat_ms = (_t.perf_counter() - t0) * 1000
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            if best is None or lat_ms < best:
                best = lat_ms
        except Exception:
            pass
    return best


async def filter_alive(items, timeout=TCP_TIMEOUT, workers=TCP_WORKERS):
    """并发 TCP 预检，返回 (item, latency_ms) 列表。latency_ms 为 None 表示不通。"""
    sem = asyncio.Semaphore(workers)

    async def check(item):
        async with sem:
            lat = await tcp_alive(item[1], item[2], timeout)
            return (item, lat)

    results = await asyncio.gather(*(check(i) for i in items))
    return results


async def fill_lat_all(items, workers=SPEED_WORKERS):
    """批量补采 TCP 握手延迟 → [(key, lat|None)]。

    专供「渲染前补齐」使用: 主测速新进池的节点在渲染时不在 pool 快照里,
    quality_mark 拿不到 lat 会退回旧 CV 口径且榜单显示缺延迟。
    """
    sem = asyncio.Semaphore(workers)

    async def chk(it):
        async with sem:
            return it[0], await tcp_alive(it[1], it[2], TCP_TIMEOUT)

    return await asyncio.gather(*(chk(i) for i in items))


async def speed_test_one(item, timeout=SPEED_TIMEOUT):
    """单节点真实测速（curl --resolve 直连，--noproxy 保证不走代理）→ Mbps 或 None"""
    _, ip, port, _region, _speed = item
    cmd = [
        "curl", "-s", "--noproxy", "*",
        "--resolve", f"speed.cloudflare.com:{port}:{ip}",
        f"https://speed.cloudflare.com/__down?bytes={SPEED_DOWNLOAD_BYTES}",
        "-o", "/dev/null", "-w", "%{speed_download}",
        "--max-time", str(timeout),
    ]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout + 2)
        bps = float(r.stdout.strip())
        if bps <= 0:
            return None
        return bps * 8 / 1_000_000
    except Exception:
        return None


async def speed_test_cv(item, timeout=SPEED_TIMEOUT):
    """双测取中位数 + 变异系数 (2026-12-01)。

    原因: 补位节点单测无 CV → 无 CV 就打不出 ★/☆ → 榜单 2/3 节点不参与质量判定,
    且截断时 ★ 保底形同虚设。双测与 cfip 主测速口径一致(update.py 也是双测)。
    返回 (mbps|None, cv_pct|None): 两次都失败 → (None, None); 仅一次成功 → (值, None)。
    """
    a = await speed_test_one(item, timeout)
    b = await speed_test_one(item, timeout)
    if a is None and b is None:
        return None, None
    if a is None:
        return b, None
    if b is None:
        return a, None
    med = (a + b) / 2
    if med <= 0:
        return med, None
    cv = abs(a - b) / med * 100
    # 两次都成功 → 用均值代表本轮速度, 差值算 CV
    return med, cv


async def speed_test_all(items, workers=SPEED_WORKERS, need_lat=None):
    """全池并发双测速 → (speeds {key: mbps}, cvs {key: cv|None}, lats {key: ms})

    2026-12-01: 由单测改为双测(speed_test_cv), 让补位节点也带 CV。
    原单测下补位节点无 CV → 打不出 ★/☆, 榜单 2/3 节点不参与质量判定。
    流量代价: 每节点 20MB 而非 10MB, 家宽无限不成问题。
    返回平行 dict 而非 tuple dict —— 调用点有 20 处都在做数值比较,
    拆开可让它们零改动继续工作。

    2026-12-06: 加 need_lat —— 需要补延迟的 key 集合。阶段 A 只对「池内已有
    节点」做 TCP 预检, 新进池/本轮新上榜的节点从未被握手测过, lat_ms 为 None,
    榜单上显示成 `[71.2M]` 无延迟, 且 quality_mark 退回旧口径不公平。
    在测速时顺带补一次握手, 连接成本几乎为零。
    """
    sem = asyncio.Semaphore(workers)
    need = set(need_lat or ())

    async def check(item):
        async with sem:
            mbps, cv = await speed_test_cv(item)
            lat = None
            if item[0] in need:
                lat = await tcp_alive(item[1], item[2], TCP_TIMEOUT)
            return (item[0], mbps, cv, lat)

    results = await asyncio.gather(*(check(i) for i in items))
    speeds = {key: mbps for key, mbps, _cv, _l in results if mbps is not None}
    cvs = {key: cv for key, mbps, cv, _l in results if mbps is not None}
    lats = {key: lat for key, _m, _c, lat in results if lat is not None}
    return speeds, cvs, lats


def miss_limit(rec):
    """功勋容错: 基础 3 轮 + 每 2 次上榜 +1 轮, 上限 8 轮。
    count 越高(经过越多轮实测验证) → 容错越大, 优质节点免受单次抖动误杀。"""
    count = rec.get("count", 0)
    return min(MISS_BASE + count // MISS_PER_COUNT, MISS_MAX_CAP)


def quality_mark(cv, speed, rec, lat=None):
    """质量标记: 让「优质节点」在 Clash/小火箭列表里一眼可辨。

    2026-11-26 实测依据: 同一批节点连测 3 轮, CV 中位 15.1%, 4/16 节点 CV>25%,
    单节点三轮速度可差 51% —— 速度数字本身不足以判断质量, 必须配 CV。

    判据 (优先用当轮双测算出的 CV, 无 CV 时退回池内历史):
      ★   CV < 10% 且 speed > 25M     → 又快又稳, 首选
      ☆   CV >= 10% 且 speed > 25M    → 快但不稳
      ~   池内 speed 超 SPEED_STALE_H 未刷新 → 数字存疑(2026-11-30 新增)
      (无) 其余(12~25M 或 无 CV 数据)  → 普通可用
      ⚠   rec 有 miss/degrade/speed_fail 异常记录

    为什么不用旧的 count 数字: count 是「累计上榜次数」, 手动测试也会让它 +1,
    曾被误读为「连续 N 轮稳定」(★25 实为 8 天前的累计值)。
    """
    if rec:
        abnormal = (int(rec.get("miss", 0)) + int(rec.get("degrade", 0))
                    + int(rec.get("speed_fail", 0)))
        if abnormal > 0:
            return " ⚠"
        # speed 数字过期 → 标 ~ 提示存疑。
        # 2026-12-05 修 bug: 原实现查 last_speed_check(语义=最后一次「尝试」测速),
        # 但速度数字来自 cv_ts(最后一次「测出成绩」)。两字段可以差很远 —— 实测
        # 45.66.129.216 last_speed_check=7.1h 但 speed 值更早, 仍被判为新鲜。
        # 统一查 cv_ts: 它才是「这个速度数字何时测得」的真实时间戳。
        _stale = rec.get("cv_ts")
        if _stale:
            try:
                from datetime import datetime as _dt
                age_h = (_dt.now() - _dt.fromisoformat(_stale)).total_seconds() / 3600
                if age_h > SPEED_STALE_H:
                    return " ~"
            except Exception:
                pass
    if cv is None and rec and rec.get("cv") is not None:
        cv = rec.get("cv")   # 池内旧 CV 仅用于显示, 不再决定是否有资格判星

    # CV 新鲜度 (2026-12-05 降级): 旧实现此处无条件 return "", 导致延迟极低
    # 但 CV 过期的节点被一票否决。实证: 45.192.200.133 60.17M/74ms 是全榜最优,
    # 因 cv_ts 超 6h 直接返回空 —— 而延迟是本轮刚测的, 比陈旧 CV 可靠得多。
    # 现改为: 有本轮延迟时 CV 新鲜度不参与判定; 仅当无延迟数据(需退回旧口径)时才把关。
    cv_fresh = False
    cv_ts = rec.get("cv_ts") if rec else None
    if cv_ts:
        try:
            from datetime import datetime as _dt
            cv_fresh = (_dt.now() - _dt.fromisoformat(cv_ts)).total_seconds() / 3600 <= CV_STALE_H
        except Exception:
            cv_fresh = False

    # ── 判据 (2026-12-05 重构: 延迟优先) ──
    # 旧判据 ★ = CV<10 且 speed>25 只看吞吐, 与用户实际场景(刷网页/短视频)错配。
    # 实测: 5 个 ★ 里 3 个延迟 >240ms, 而 60M/74ms 的好节点因 cv11.6 被踢出。
    # 新判据: 延迟是主判据(CV 只作辅助提示), 理由:
    #   - X/TikTok 是大量小请求, 每个都要等握手
    #   - YouTube 1080p 仅需 8M, 带宽早在够用区间
    #   - 延迟不是测量噪声, CV 是
    # 延迟缺失(尚未测到)时退回旧口径, 不让节点因缺数据而失格。
    if lat is None:
        rec_lat = rec.get("lat_ms") if rec else None
        if rec_lat is not None:
            lat = float(rec_lat)

    if lat is not None:
        if lat >= LAT_OK_MAX:
            return ""                                  # 延迟过高, 不推荐
        if lat < LAT_STAR_MAX and speed >= STAR_MIN_SPEED:
            # CV 不再参与 ★ 判定 (2026-12-05 用户决定)。
            # 依据: CV 是「同分钟双测差异」= 测量噪声, 与刷网页/短视频的体验无关。
            # 实证: 45.192.200.133 60.17M/74ms 是全榜最优, 却因 cv11.6 被踢出 ★。
            # 速度从 60M 波动到 45M 用户感知不到, 但每请求多等 200ms 立刻能感觉到。
            return " ★"
        if speed >= OK_MIN_SPEED:
            return " ☆"
        return ""
    # 无延迟数据 → 退回旧口径。此时 CV 是唯一依据, 必须先通过新鲜度检查。
    if not cv_fresh or cv is None:
        return ""
    if cv >= STABLE_MAX:
        if cv >= UNSTABLE_MAX:
            return ""
        return " ☆" if speed > 25.0 else ""
    if speed > 25.0:
        return " ★"
    return ""


def render_row(ip, port, region, speed, idx, rec=None, cv=None):
    """渲染一行榜单。

    ⚠️ cv 必须写进方括号内 —— update.py 的输出格式是 `[55.26M cv4.1]`,
    merge-history 的 LINE_RE 也按这个格式回读。2026-12-04 查出的真 bug:
    原实现只把 cv 变成 ★/☆ 标记、不写数值, 于是下一轮 parse_best 读回 cv=None
    → quality_mark 一进来就 return "" → 主测速节点永远打不出标记,
    只有当轮补位/兜底节点(直接带 cv 走 merged_rows)能拿 ★。
    这也解释了「★ 永远只有 1-3 个」—— 不是判据严, 是数据链断了。
    """
    # 延迟必须显示: 它是新的主判据, 不显示则用户无法理解为何某节点没星。
    # 格式与 cv 同放方括号内(`[45.84M cv1.7 115ms]`), LINE_RE 已兼容。
    lat = rec.get("lat_ms") if rec else None
    mark = quality_mark(cv, speed, rec, lat)
    # 2026-12-05 用户要求: 榜单不显示 CV。小火箭/Clash 的节点名显示区域窄,
    # `[59.01M cv9.8 76ms]` 会被截断。CV 已不参与判星, 显示价值低; 延迟必须留
    # (它是主判据, 不显示则用户无法理解为何某节点没星)。保留 2 位小数去掉一位,
    # 进一步压缩: `[59.0M 76ms]`。
    lat_part = f" {round(float(lat))}ms" if lat is not None else ""
    spd = f"{speed:.1f}" if speed >= 10 else f"{speed:.2f}"
    return f"{ip}:{port}#{region}_{idx} [{spd}M{lat_part}]{mark}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--best", required=True, type=Path)
    ap.add_argument("--pool", required=True, type=Path)
    ap.add_argument("--history", type=Path, default=None,
                    help="驱逐历史(功勋档案), 默认与池同目录 eviction_history.json")
    args = ap.parse_args()

    history_path = args.history or (args.pool.parent / "eviction_history.json")
    current = parse_best(args.best)
    # CV 回填: best_ips.txt 可能因上轮 merge 重写而丢 CV(见 load_full_cv 注释),
    # full_ips.txt 是可靠来源。只补 cv is None 的行, 不覆盖已有的。
    _full_cv = load_full_cv(args.best.parent / "full_ips.txt")
    if _full_cv:
        _filled = 0
        current = [
            (ip, port, region, idx, speed,
             cv if cv is not None else _full_cv.get(f"{ip}:{port}"))
            for ip, port, region, idx, speed, cv in current
        ]
        _filled = sum(1 for r in current if r[5] is not None)
        print(f"[merge-history] 🔗 CV 回填: full_ips.txt 提供 {len(_full_cv)} 条, "
              f"当次榜现在 {_filled}/{len(current)} 条带 CV")
    pool = load_pool(args.pool)
    hist = load_history(history_path)
    now = datetime.now()

    # ── 阶段 A: 健康驱逐（全池 TCP 预检，连续失败才移除）──
    items = pool_items(pool)
    lat_by_key = {}   # key → 本轮 TCP 握手延迟(ms), 供 quality_mark 判星
    if items:
        probe_results = asyncio.run(filter_alive(items))
        alive_keys = {it[0] for it, lat in probe_results if lat is not None}
        survive_ratio = len(alive_keys) / len(items)
        # 延迟落池: 存活节点写入本轮握手耗时, 供本批判星 + 下一轮参考
        for it, lat in probe_results:
            if lat is not None:
                lat_by_key[it[0]] = lat
                pool[it[0]]["lat_ms"] = round(lat, 1)
                pool[it[0]]["lat_ts"] = now.isoformat(timespec="minutes")

        # 网络故障保护(2026-09-09 19:00 实测: 上游出口断流时全池 TCP 大面积失败,
        # 当日霸主 211.110.208.116 等被误驱逐; 恢复后它们其实是好节点)。
        # 全池存活率异常低 → 判定链路故障期, 本轮不驱逐、不累计 miss, 只记录。
        if survive_ratio < NETWORK_FAIL_RATIO:
            print(f"[merge-history] ⚠️ 网络故障保护: 全池 TCP 存活率 {survive_ratio:.0%} (< {NETWORK_FAIL_RATIO:.0%}), "
                  f"跳过驱逐与 miss 累计, 等待下轮恢复")
            removed_dead = []
        else:
            removed_dead = []
            for it, lat in probe_results:
                key = it[0]
                if lat is not None:
                    pool[key]["miss"] = 0
                else:
                    pool[key]["miss"] = pool[key].get("miss", 0) + 1
                    limit = miss_limit(pool[key])
                    if pool[key]["miss"] >= limit:
                        removed_dead.append(key)
                    else:
                        print(f"[merge-history]   {key} TCP 失败 {pool[key]['miss']}/{limit} 轮 (未达容错)")
            for key in removed_dead:
                record_eviction(hist, pool, [key], "health", now)
                del pool[key]
            if removed_dead:
                print(f"[merge-history] 🪦 健康驱逐 {len(removed_dead)} 个真死节点: {removed_dead}")
        print(f"[merge-history] 池存活 {len(pool)}/{len(items)} (功勋容错: 每2次上榜+1轮, 上限 {MISS_MAX_CAP} 轮)")
    else:
        alive_keys = set()
        lat_by_key = {}

    # 链路降级标记: 阶段 B 有足够样本且健康比例过低时置 True, 供阶段 C/C2 放宽容差
    link_degraded = False
    link_floor = float(DEGRADE_THRESHOLD)   # 本轮生效的补位/兜底阈值下限

    # ── 阶段 B: 每日速度复测（降级驱逐）──
    # 2026-09-12 修复: 旧版「池中任一节点缺 last_speed_check 就全池复测」+ 新条目不写该字段
    # → 每小时都触发全池复测(实战 57/59 轮), 3855 节点次/3.3 天 ≈ 7.5GB, 且使 DEGRADE_MAX=3
    # 的时间窗从 3 天塌缩到 3 小时 → 3.3 天 264 次驱逐/159 唯一节点。改为按节点到期只测超期节点。
    items_now = pool_items(pool)
    due_items = [it for it in items_now if speed_check_due(pool[it[0]], now)]

    if due_items:
        print(f"[merge-history] ⏱️ 每日速度复测: {len(due_items)}/{len(items_now)} 节点到期, 测速中...")
        test_items = [it for it in due_items if it[0] in alive_keys]
        # need_lat: 阶段A 已给存活节点采过延迟, 这里只补「A 阶段没采到」的
        need_lat_b = {it[0] for it in test_items
                      if pool.get(it[0], {}).get("lat_ms") is None}
        speeds, cvs, lats_b = asyncio.run(speed_test_all(test_items, need_lat=need_lat_b))
        for _k, _lat in lats_b.items():
            if _k in pool:
                pool[_k]["lat_ms"] = round(_lat, 1)
                pool[_k]["lat_ts"] = now.isoformat(timespec="minutes")
                lat_by_key[_k] = _lat
        healthy_count = sum(1 for v in speeds.values() if v >= DEGRADE_THRESHOLD)
        healthy_ratio = healthy_count / max(len(test_items), 1)
        deg_this_round = sum(1 for v in speeds.values() if v < DEGRADE_THRESHOLD)
        deg_ratio = deg_this_round / max(len(speeds), 1)
        degraded = []
        skip_reason = None
        # 网络故障保护(与阶段A同源): 复测成功率过低 → 测速结果不可信,
        # 不累计 degrade(否则 19:00 故障期的全失败会把优质节点3次标降级驱逐)。
        # 判据用「健康速度比例」而非「成功率」: 故障时 curl 返回 0.1M 也"成功",
        # 成功率看似正常, 但健康(≥DEGRADE_THRESHOLD)比例暴跌 → 这才是故障信号。
        # ⚠️ 比例判据仅在样本充足时生效: 按节点到期复测后单轮常只剩几个节点,
        # 4 个里 1 个慢 = 健康比例 25% 会误触发保护(2026-09-12 首次真实运行实测到)。
        if test_items and len(test_items) >= MIN_RATIO_SAMPLE and healthy_ratio < NETWORK_FAIL_RATIO:
            skip_reason = (f"健康速度比例 {healthy_ratio:.0%} ({healthy_count}/{len(test_items)}) "
                           f"< {NETWORK_FAIL_RATIO:.0%}")
        elif len(speeds) >= MIN_RATIO_SAMPLE and deg_ratio > DEGRADE_MASS_RATIO:
            # 单轮批量降级熔断: 保护阈值(30%)太松, 实测出现过健康比例 39% 仍被判正常 →
            # 一次性永久驱逐 40 个节点的批量误清洗。
            skip_reason = (f"单轮降级比例 {deg_ratio:.0%} ({deg_this_round}/{len(speeds)}) "
                           f"> {DEGRADE_MASS_RATIO:.0%}")
        if skip_reason:
            print(f"[merge-history] ⚠️ 网络故障保护: {skip_reason}, 本轮不累计 degrade (仅刷新速度标签)")
        for key in list(pool.keys()):
            if key not in speeds:
                continue
            pool[key]["speed"] = speeds[key]
            pool[key]["last_speed_check"] = now.isoformat(timespec="minutes")
            _bcv = cvs.get(key)
            if _bcv is not None:
                pool[key]["cv"] = round(_bcv, 1)
                pool[key]["cv_ts"] = now.isoformat(timespec="minutes")
            if not skip_reason:
                if speeds[key] < DEGRADE_THRESHOLD:
                    pool[key]["degrade"] = pool[key].get("degrade", 0) + 1
                    if pool[key]["degrade"] >= DEGRADE_MAX:
                        degraded.append(key)
                else:
                    pool[key]["degrade"] = 0
            pool[key]["speed_fail"] = 0   # 测出成绩即清零(无论本轮是否熔断)
            print(f"  {key}: {speeds[key]:.1f}M {'⚠️降级' if speeds[key] < DEGRADE_THRESHOLD else '✅'}")

        # ⚠️ 健康度快照(2026-11-08): 复测与补位/兜底用同一口径(2MB / speed.cloudflare.com),
        # 所以「复测健康比例」直接反映本轮测速环境是否可信。补位/兜底必须据此决定尺度:
        # 12:06 那轮 9 个到期节点健康比例 0%, 而补位仍拿 12M 硬阈值判 15 个节点全部出局 →
        # 池里有 57 个 18.6M 中位节点, 榜单只剩 2 条。
        # 判据带 MIN_RATIO_SAMPLE: 样本不足(按节点到期常只 3-5 个)时不下结论, 保持老行为。
        link_degraded = bool(
            len(speeds) >= MIN_RATIO_SAMPLE
            and (sum(1 for v in speeds.values() if v >= DEGRADE_THRESHOLD) / len(speeds)) < NETWORK_FAIL_RATIO
        )
        if link_degraded:
            n_ok = sum(1 for v in speeds.values() if v >= DEGRADE_THRESHOLD)
            pos = sorted(v for v in speeds.values() if v > 0)
            med = pos[len(pos) // 2] if pos else 0.0
            link_floor = min(float(DEGRADE_THRESHOLD), round(med * LINK_SLOW_FACTOR, 2))
            print(f"[merge-history] 🧪 链路降级期: 复测健康比例 {n_ok}/{len(speeds)} < {NETWORK_FAIL_RATIO:.0%}, "
                  f"补位/兜底阈值 {DEGRADE_THRESHOLD:.0f}M → {link_floor:.1f}M "
                  f"(本轮中位 {med:.1f}M × {LINK_SLOW_FACTOR})")
        if degraded:
            record_eviction(hist, pool, degraded, "degrade", now)
            for key in degraded:
                del pool[key]
            print(f"[merge-history] 🪦 降级驱逐 {len(degraded)} 个: {degraded}")

        # ── 阶段 B2: 测速失败(存活但测不出成绩)──
        # 2026-09-14 新增。旧版对失败节点直接 continue: last_speed_check 不更新、
        # degrade 不累计、且不留任何日志 → TCP 层可达但 HTTPS 测速长期失败的节点
        # 掉进「健康驱逐」与「降级驱逐」的缝里, 永久占据池位(实测卡 75h)。
        # 现在: 失败也刷新 last_speed_check(语义=已尝试) + 独立计数, 连续 SPEED_FAIL_MAX 次驱逐。
        tested_keys = [it[0] for it in test_items]
        failed_keys = [k for k in tested_keys if k not in speeds]
        if failed_keys:
            fail_ratio = len(failed_keys) / max(len(tested_keys), 1)
            # 熔断: 大面积失败是链路级故障, 不是节点问题(同阶段A/B的保护思路)
            fail_skip = None
            if len(tested_keys) >= MIN_RATIO_SAMPLE and fail_ratio > SPEED_FAIL_MASS_RATIO:
                fail_skip = (f"单轮测速失败比例 {fail_ratio:.0%} ({len(failed_keys)}/{len(tested_keys)}) "
                             f"> {SPEED_FAIL_MASS_RATIO:.0%}")
                print(f"[merge-history] ⚠️ 网络故障保护: {fail_skip}, 本轮不累计 speed_fail")
            speed_failed = []
            for key in failed_keys:
                pool[key]["last_speed_check"] = now.isoformat(timespec="minutes")
                if fail_skip:
                    print(f"  {key}: 测速失败 ❌ (保护期, 不累计)")
                    continue
                pool[key]["speed_fail"] = pool[key].get("speed_fail", 0) + 1
                print(f"  {key}: 测速失败 ❌ 连续 {pool[key]['speed_fail']}/{SPEED_FAIL_MAX}")
                if pool[key]["speed_fail"] >= SPEED_FAIL_MAX:
                    speed_failed.append(key)
            if speed_failed:
                record_eviction(hist, pool, speed_failed, "speed_fail", now)
                for key in speed_failed:
                    del pool[key]
                print(f"[merge-history] 🪦 测速失败驱逐 {len(speed_failed)} 个: {speed_failed}")
    else:
        print(f"[merge-history] 速度复测未到期（每 {SPEED_CHECK_INTERVAL_H}h 一次, "
              f"{len(items_now)} 节点均新鲜）")

    # ── 阶段 C: 补位合并（补位候选实时测速，不用历史速度标签）──
    current_keys = {f"{ip}:{port}" for ip, port, _r, _i, _s, _cv in current}
    # 同 IP 多端口去重:每个 IP 只保留速度最高的一个补位候选。
    # 上游源头常同 IP 开满 6 端口,若全补位则低质端口(8443=1M)混入订阅
    # 干扰 fallback 排序;同 IP 保留最快端口即可覆盖该 IP 的可用性。
    best_by_ip: dict[str, tuple] = {}
    for key, ip, port, region, speed in pool_items(pool):
        if speed >= MIN_HISTORY_SPEED and key not in current_keys and key in alive_keys:
            prev = best_by_ip.get(ip)
            if prev is None or speed > prev[4]:
                best_by_ip[ip] = (key, ip, port, region, speed)
    candidates = list(best_by_ip.values())

    revived = []
    degraded_now = []      # 本轮补位实测触发 degrade 上限的节点
    low_probe_now = []     # 本轮因补位实测成功率过低被驱逐的节点
    if candidates:
        print(f"[merge-history] ⏱️ 补位候选 {len(candidates)} 个，实时测速中...")
        need_lat_c = {c[0] for c in candidates
                      if pool.get(c[0], {}).get("lat_ms") is None}
        cand_speeds, cand_cvs, cand_lats = asyncio.run(
            speed_test_all(candidates, need_lat=need_lat_c))
        for _k, _lat in cand_lats.items():
            if _k in pool:
                pool[_k]["lat_ms"] = round(_lat, 1)
                pool[_k]["lat_ts"] = now.isoformat(timespec="minutes")
                lat_by_key[_k] = _lat
        # 补位样本同样可判定链路降级(与兜底同理): 40 个候选里若健康比例过低,
        # 说明本轮国际出口整体慢, 12M 硬阈值会把好节点全判死。
        cand_floor = link_floor
        cand_mass_degrade = False
        pos_cand = sorted(v for v in cand_speeds.values() if v > 0)
        if pos_cand and len(pos_cand) >= MIN_RATIO_SAMPLE:
            c_ok = sum(1 for v in pos_cand if v >= DEGRADE_THRESHOLD)
            # 批量降级保护: 与阶段 A/B 同一判据。健康比例过低 = 链路问题, 不惩罚单个节点。
            if c_ok / len(pos_cand) < NETWORK_FAIL_RATIO:
                c_med = pos_cand[len(pos_cand) // 2]
                cand_floor = min(float(DEGRADE_THRESHOLD), round(c_med * LINK_SLOW_FACTOR, 2))
                print(f"[merge-history] 🧪 补位样本判定链路降级: 健康 {c_ok}/{len(pos_cand)} "
                      f"< {NETWORK_FAIL_RATIO:.0%}, 阈值 → {cand_floor:.1f}M (中位 {c_med:.1f}M)")
            # 批量降级保护: 判据用「本轮中位数」而非「低速比例」。
            # 2026-11-27 实测: 41% 低速比例触发了旧的 40% 阈值, 但本轮中位数 17.7M
            # 完全正常 —— 原因是池本身脏(池内 9 条 <12M 旧节点), 不是链路变慢。
            # 比例判据分不开「池脏」和「链路坏」; 中位数只低才说明整条线都慢了。
            if len(pos_cand) >= MIN_RATIO_SAMPLE:
                c_med_degrade = pos_cand[len(pos_cand) // 2]
                if c_med_degrade < DEGRADE_THRESHOLD:
                    cand_mass_degrade = True
                    print(f"[merge-history] 🚦 补位批量降级保护: 中位数 {c_med_degrade:.1f}M "
                          f"< {DEGRADE_THRESHOLD:.0f}M, 判定链路问题, 本轮不累计 degrade")
        for key, ip, port, region, _old_speed in candidates:
            cur = cand_speeds.get(key)
            ps = pool[key].setdefault("probe", {"n": 0, "ok": 0})
            if cur is not None and cur >= cand_floor and cur >= ABS_MIN_SPEED:
                _cv = cand_cvs.get(key)
                revived.append((ip, port, region, cur, _cv))   # 2026-12-01: 双测后带 CV
                pool[key]["speed"] = cur              # 实时速度回写池
                if _cv is not None:
                    pool[key]["cv"] = round(_cv, 1)   # CV 一并回写, 供 ✓保底与下次参考
                    pool[key]["cv_ts"] = datetime.now().isoformat(timespec="minutes")
                pool[key]["degrade"] = 0
                pool[key]["pending_degrade"] = 0
                pool[key]["last_speed_check"] = datetime.now().isoformat(timespec="minutes")
                ps["n"] += 1
                ps["ok"] += 1
                print(f"  {ip}: {cur:.1f}M ✅ 补位")
            else:
                # 只统计真实测出速度的失败(测速本身成功但慢), 不含 TCP/连接失败
                if cur is not None and cur > 0:
                    ps["n"] += 1
                print(f"  {ip}: {cur:.1f}M ❌ 未达阈值或失败，不补位" if cur else f"  {ip}: 测速失败 ❌")
                # ── 补位实测慢 → 计入 pending_degrade, 连续 2 轮才真的 degrade+1 ──
                # 2026-11-27: 旧逻辑只在「每日 24h 复测」累加 degrade, 导致复测未到期的
                # 慢节点长期占池位、浪费补位测速名额。改为用补位实测作采样点。
                #
                # 但不能一次慢就 +1: 抖动型节点(如 60.130.209.253, 在 0.4M 与 32M 间摆动)
                # 会在峰值拿 ★、在低谷被误判死。实测 2026-11-27 14:10 一轮里
                # 64.204.48.68(池内41.5M) / 60.130.209.253(池内30.3M) 都只测出 0.4-0.5M。
                # 故引入 pending_degrade: 连续 2 轮补位实测 < 12M 才 degrade+1。
                # 配合 DEGRADE_MAX=3 相当于需 6 轮持续慢才驱逐 —— 比单轮判定稳得多。
                # 保护: 本轮补位中位数 < 12M 时判定链路问题, pending 也不累计。
                if cur is not None and cur > 0 and cur < DEGRADE_THRESHOLD and not cand_mass_degrade:
                    pend = pool[key].get("pending_degrade", 0) + 1
                    if pend >= PENDING_DEGRADE_STRIKES:
                        pool[key]["degrade"] = pool[key].get("degrade", 0) + 1
                        pool[key]["pending_degrade"] = 0
                        print(f"    ↳ {ip} 连续 {PENDING_DEGRADE_STRIKES} 轮低速 → "
                              f"degrade={pool[key]['degrade']}/{DEGRADE_MAX}"
                              f" (本次 {cur:.1f}M)")
                    else:
                        pool[key]["pending_degrade"] = pend
                        print(f"    ↳ {ip} pending_degrade={pend}/{PENDING_DEGRADE_STRIKES}"
                              f" ({cur:.1f}M < {DEGRADE_THRESHOLD:.0f}M, 暂不降级)")
                elif cur is not None and cur > 0:
                    # 本轮测出可用速度 → pending 清零
                    if pool[key].get("pending_degrade"):
                        pool[key]["pending_degrade"] = 0
            # 命中 degrade 上限则驱逐
            if pool[key].get("degrade", 0) >= DEGRADE_MAX:
                degraded_now.append(key)
            # ── 低效节点驱逐: 补位实测成功率长期过低 ──
            # 2026-11-30: 9 天数据显示池内 11 个节点实测 >=4 次但成功率 <=34%,
            # 每轮白占测速名额。典型 188.253.6.249 实测 0/9, 但池内 speed 13.9M
            # 高于 DEGRADE_THRESHOLD(12M), degrade 永远不累加 → 永久滞留。
            # 判据: 实测 >= PROBE_STATS_MIN 次且成功率 < PROBE_STATS_RATIO → 驱逐。
            # 保护: 本轮补位中位数 < 12M(链路问题)时不判定, 避免链路段期污染统计。
            pstats = pool[key].get("probe") or {}
            if (not cand_mass_degrade
                    and pstats.get("n", 0) >= PROBE_STATS_MIN
                    and key not in degraded_now
                    and pstats.get("ok", 0) / pstats["n"] < PROBE_STATS_RATIO):
                low_probe_now.append(key)
                print(f"    ⚠️ {ip} 补位实测成功率 {pstats['ok']}/{pstats['n']}"
                      f" = {pstats['ok']/pstats['n']:.0%} < {PROBE_STATS_RATIO:.0%} → 低效驱逐")
        if revived:
            print(f"[merge-history] ✅ 补位 {len(revived)} 个（实时速度）")
        # 补位实测连续降级到上限 → 驱逐(与阶段 A 的降级驱逐同语义, 只是采样点提前)
        if degraded_now:
            record_eviction(hist, pool, degraded_now, "degrade", now)
            for key in degraded_now:
                del pool[key]
            print(f"[merge-history] 🪦 补位降级驱逐 {len(degraded_now)} 个: {degraded_now}")
        # 低效驱逐(实测成功率过低), 与降级驱逐分开留档, 便于回溯是哪种判据清的
        if low_probe_now:
            record_eviction(hist, pool, low_probe_now, "low_probe", now)
            for key in low_probe_now:
                del pool[key]
            print(f"[merge-history] 🪦 低效驱逐 {len(low_probe_now)} 个"
                  f"(实测成功率 < {PROBE_STATS_RATIO:.0%}): {low_probe_now}")
    else:
        print(f"[merge-history] 无补位候选")

    # ── 离线低效清扫: 覆盖「本轮没被抽中测速」的池节点 ──
    # 2026-11-30: 上面的低效判据挂在补位候选循环里, 只有被抽中的节点才检查。
    # 池越大单节点被抽中概率越低 → 死重容易卡住不被判。实测 188.253.6.249
    # 已有 0/9 的实测记录, 但 18:48 那轮它没进候选, 判据根本没跑到。
    # 这里在补位之后扫一遍全池, 用已有 probe 数据直接定性(不需要再测)。
    # 保护: 全池 TCP 存活率过低时不判(链路故障期, probe 统计不可信)。
    if items:
        # survive_ratio 在阶段 A 的 if items 分支里计算, 此处同条件保证已赋值。
        if locals().get("survive_ratio", 1.0) >= NETWORK_FAIL_RATIO:
            offline_stale = []
            for key in list(pool.keys()):
                ps = pool.get(key, {}).get("probe") or {}
                if ps.get("n", 0) >= PROBE_STATS_MIN and ps["ok"] / ps["n"] < PROBE_STATS_RATIO:
                    offline_stale.append(key)
            if offline_stale:
                record_eviction(hist, pool, offline_stale, "low_probe_offline", now)
                for key in offline_stale:
                    del pool[key]
                print(f"[merge-history] 🧹 离线低效清扫 {len(offline_stale)} 个"
                      f"(本轮未测到, 依据历史实测): {offline_stale}")

            # ── D: 彻底死节点清理 (2026-12-02 用户选 D) ──
            # 11-26 基线没有池上限, 池会持续增长, 里面会堆「补位永远测不出速度」的节点
            # (实测 188.253.6.249 有 0/9 记录仍卡在池里), 白占补位名额、拉长每轮耗时。
            # 判据刻意严: 8 次实测机会、0 次成功。这不是筛选, 是清理已经证明通不了的。
            # 不做功勋排序、不做上限、不截断 —— 那套今天已经出过一次事故。
            offline_dead = []
            for key in list(pool.keys()):
                ps = pool.get(key, {}).get("probe") or {}
                n = ps.get("n", 0)
                if n >= PROBE_DEAD_MIN and ps.get("ok", 0) == 0:
                    offline_dead.append(key)
            if offline_dead:
                record_eviction(hist, pool, offline_dead, "dead", now)
                for key in offline_dead:
                    del pool[key]
                print(f"[merge-history] 💀 彻底死节点清理 {len(offline_dead)} 个"
                      f"(实测 {PROBE_DEAD_MIN} 次全失败): {offline_dead}")

    # merged_rows 元素: (ip, port, region, speed, cv|None) —— cv 用于打质量标记
    merged_rows = [(ip, port, region, speed, cv)
                   for ip, port, region, _idx, speed, cv in current]
    merged_rows.extend(revived)

    # ── 阶段 C2: 池兜底补厚 (2026-11-08) ──
    # 症状: 12:06 那轮测速环境异常 (50 候选只出 2 个 fast), 单轮噪声直接决定了全网榜单;
    # 而池里同期有 57 个 ≥12M 的节点, 中位 18.6M —— 榜薄不是没节点, 是没用上池。
    # 做法: 当次+补位仍不足 POOL_FILL_TARGET 条时, 从池内挑「非当次、非已补位」的节点,
    # 按需实时测速 (而不是信历史标签 —— 见 skill「补位必须实时测速」) 达阈值才入榜。
    # 上限 POOL_FILL_MAX 控制实时测速成本 (每多测 1 个 ≈ 2MB)。
    fill_added = []
    have_keys = {f"{ip}:{port}" for ip, port, _r, _s, _cv in merged_rows}
    if len(merged_rows) < POOL_FILL_TARGET:
        need = min(POOL_FILL_TARGET - len(merged_rows), POOL_FILL_MAX)
        fill_by_ip: dict[str, tuple] = {}
        for key, ip, port, region, speed in pool_items(pool):
            if key in have_keys or key not in alive_keys:
                continue
            if speed < MIN_HISTORY_SPEED:
                continue
            prev = fill_by_ip.get(ip)
            if prev is None or speed > prev[4]:
                fill_by_ip[ip] = (key, ip, port, region, speed)
        fill_cands = sorted(fill_by_ip.values(), key=lambda x: -x[4])[:need]
        if fill_cands:
            print(f"[merge-history] 🧩 榜仅 {len(merged_rows)} 条 (< {POOL_FILL_TARGET}), "
                  f"池兜底测速 {len(fill_cands)} 个...")
            need_lat_f = {c[0] for c in fill_cands
                          if pool.get(c[0], {}).get("lat_ms") is None}
            fill_speeds, fill_cvs, fill_lats = asyncio.run(
                speed_test_all(fill_cands, need_lat=need_lat_f))
            for _k, _lat in fill_lats.items():
                if _k in pool:
                    pool[_k]["lat_ms"] = round(_lat, 1)
                    pool[_k]["lat_ts"] = now.isoformat(timespec="minutes")
                    lat_by_key[_k] = _lat
            # 兜底自身样本也是「本轮链路快慢」的证据: 到期复测常只有 3-5 个节点、
            # 不足以触发 link_degraded, 但兜底这批 10-20 个足以定性。
            fill_floor = link_floor
            fill_degraded = False
            pos_fill = sorted(v for v in fill_speeds.values() if v > 0)
            if pos_fill:
                f_ok = sum(1 for v in pos_fill if v >= DEGRADE_THRESHOLD)
                f_ratio = f_ok / len(pos_fill)
                if len(pos_fill) >= MIN_RATIO_SAMPLE and f_ratio < NETWORK_FAIL_RATIO:
                    f_med = pos_fill[len(pos_fill) // 2]
                    fill_floor = min(float(DEGRADE_THRESHOLD), round(f_med * LINK_SLOW_FACTOR, 2))
                    fill_degraded = True
                    print(f"[merge-history] 🧪 兜底样本判定链路降级: 健康 {f_ok}/{len(pos_fill)} "
                          f"< {NETWORK_FAIL_RATIO:.0%}, 阈值 → {fill_floor:.1f}M (中位 {f_med:.1f}M)")
            # 兜底: 绝对下限 (不随链路缩放) —— 榜单最终服务于「能用」, 太慢的节点
            # 入榜只会把用户的连接导入更差的路径。相对阈值只在 ≥ABS_FLOOR 之上起作用。
            for key, ip, port, region, _old in fill_cands:
                cur = fill_speeds.get(key)
                if cur is not None and cur >= fill_floor and cur >= ABS_MIN_SPEED:
                    _fcv = fill_cvs.get(key)
                    fill_added.append((ip, port, region, cur, _fcv))   # 2026-12-01: 双测后带 CV
                    pool[key]["speed"] = cur
                    if _fcv is not None:
                        pool[key]["cv"] = round(_fcv, 1)
                        pool[key]["cv_ts"] = datetime.now().isoformat(timespec="minutes")
                    pool[key]["degrade"] = 0
                    pool[key]["speed_fail"] = 0
                    pool[key]["last_speed_check"] = datetime.now().isoformat(timespec="minutes")
                    print(f"  {ip}: {cur:.1f}M ✅ 兜底入榜")
                else:
                    print(f"  {ip}: {cur:.1f}M ❌ 兜底未达标" if cur else f"  {ip}: 兜底测速失败 ❌")
            if fill_added:
                merged_rows.extend(fill_added)
                print(f"[merge-history] ✅ 兜底补厚 {len(fill_added)} 个")

    merged_rows.sort(key=lambda r: -r[3])

    # ── 阶段 C3: 榜单截断 Top N (2026-12-01) ──
    # 用户反馈: 58 条节点在 Clash / 小火箭里手动测延迟要等很久。
    # 数据: 58 条里 20-30M 区间堆了 32 条, 实际只用最前面几条 → 明显冗余。
    # 做法: 按速度降序截取 BEST_TOP_N 条, 但保底保留所有 ★ (CV<10% 且 >25M,
    # 最稳定的那批) —— 稳定优先于快, 不能让一个 60M 的抖动节点挤掉 26M 的 ★。
    # 池不受影响: 补位继续挖好节点, 只是不全部推给客户端。
    truncated = 0
    if BEST_TOP_N > 0 and len(merged_rows) > BEST_TOP_N:
        starred = [r for r in merged_rows if "★" in quality_mark(r[4], r[3], pool.get(f"{r[0]}:{r[1]}"))]
        rest = [r for r in merged_rows if r not in starred]
        # ★ 全留, 剩余名额按速度补
        keep = starred[:BEST_TOP_N] + sorted(rest, key=lambda r: -r[3])[:max(0, BEST_TOP_N - len(starred))]
        truncated = len(merged_rows) - len(keep)
        merged_rows = sorted(keep, key=lambda r: -r[3])
        print(f"[merge-history] ✂️ 榜单截断 Top {BEST_TOP_N}: "
              f"{len(keep) + truncated} → {len(keep)} 条 (含 ★{len(starred)}), "
              f"剔除 {truncated} 条低分冗余 (最低保留 {merged_rows[-1][3]:.1f}M)")

    # ── 渲染前补齐延迟 (2026-12-06) ──
    # 关键时序: 下面渲染循环用的是当前 pool 快照, 而 update_pool 在渲染之后才执行。
    # 因此「本轮主测速新进池的节点」在渲染时 pool 里还没有它 → rec 为 None →
    # 榜单显示成 `[13.2M]` 无延迟 (实测 KR_7 131.186.26.94 就栽在这里: 它由
    # update.py 直接产出, 从未经过任何 speed_test_all 调用, probe 统计也只有 1/1)。
    # 在渲染前统一补齐, 一处覆盖所有入口, 胜过在三条测速路径分别兜底。
    _missing_lat = [r for r in merged_rows
                    if (lambda k: k not in pool or pool[k].get("lat_ms") is None)(
                        f"{r[0]}:{r[1]}")]
    if _missing_lat:
        _ml_items = [(f"{r[0]}:{r[1]}", r[0], r[1], r[2], r[3]) for r in _missing_lat]
        _lat_res = asyncio.run(fill_lat_all(_ml_items))
        _filled_n = 0
        for k, lat in _lat_res:
            if lat is None:
                continue
            if k not in pool:
                # 该节点尚未入池(update_pool 还没跑), 只在 lat_by_key 里留一份,
                # 供本次渲染使用; update_pool 之后不会覆盖它, 下一轮会自然补上。
                lat_by_key[k] = lat
            else:
                pool[k]["lat_ms"] = round(lat, 1)
                pool[k]["lat_ts"] = now.isoformat(timespec="minutes")
                lat_by_key[k] = lat
            _filled_n += 1
        print(f"[merge-history] 📶 渲染前补采延迟: {_filled_n}/{len(_ml_items)} 条")

    region_counters = {}
    lines = []
    for ip, port, region, speed, cv in merged_rows:
        region_counters[region] = region_counters.get(region, 0) + 1
        rec = pool.get(f"{ip}:{port}")
        if rec is None:
            # 尚未入池的新节点: 用 lat_by_key 里刚补采的延迟构造一个轻量记录
            rec = {"lat_ms": lat_by_key[f"{ip}:{port}"]} if f"{ip}:{port}" in lat_by_key else None
        lines.append(render_row(ip, port, region, speed, region_counters[region], rec, cv))

    args.best.write_text("\n".join(lines) + "\n")
    print(f"[merge-history] ✅ 合并输出: 当次 {len(current)} + 补位 {len(revived)} = {len(lines)} 节点")

    pool = update_pool(pool, current, hist)

    # ── 阶段 D: 池容量上限（池一度涨到 98 条, 池越大补位候选越多 → 放大实时测速成本）──
    # 2026-12-02 修: 原判据 `k not in current_keys` 只排除「当次主测速」的节点,
    # 补位入榜的节点照样被当成可淘汰 → 实测清掉了 13 条榜单节点, 含 2 个 ★
    # (129.150.49.34 50.2M ★ / 138.2.83.57 33.8M ★)。它们 count 低(刚回池)被优先淘汰,
    # 而慢但来得早的节点反而留下 —— 淘汰判据与「谁有价值」完全相反。
    # 改为排除「本轮所有上榜节点」(current ∪ 补位 ∪ 兜底)。
    if len(pool) > MAX_POOL_SIZE:
        board_keys = {f"{ip}:{port}" for ip, port, _r, _s, _cv in merged_rows}
        prunable = sorted(
            (k for k in pool if k not in board_keys),
            key=lambda k: (pool[k].get("count", 0), pool[k].get("speed", 0.0)),
        )
        drop = prunable[: len(pool) - MAX_POOL_SIZE]
        if drop:
            record_eviction(hist, pool, drop, "cap", now)
            for k in drop:
                del pool[k]
            print(f"[merge-history] 🗑️ 池超上限 {MAX_POOL_SIZE}, 淘汰 {len(drop)} 条功勋最低条目: {drop}")
        if len(pool) > MAX_POOL_SIZE:
            print(f"[merge-history] ⚠️ 池仍超上限: {len(pool)} > {MAX_POOL_SIZE} "
                  f"(上榜节点受保护不淘汰, 本轮容忍)")

    args.pool.write_text(json.dumps(pool, ensure_ascii=False, indent=1))
    save_history(history_path, hist)
    return 0


if __name__ == "__main__":
    sys.exit(main())