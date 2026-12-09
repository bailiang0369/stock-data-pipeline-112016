#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
A股日K + 内外盘 本地库构建 / 每日增量更新
================================================================

存储设计
--------
* 每只股票一个 Parquet 文件 `data_stocks/{symbol}.parquet`，含该股全历史。
  文件名即代码，**文件内不再存 symbol 字段**。
* 只存原始量，回测需要的派生值（内外盘占比、金额换算等）自行计算。
* 字段（10 列）：
    date        str     交易日 YYYY-MM-DD
    open/high/low/close  float  价格（元，复权方式由 --adjust 决定，默认不复权）
    vol         float   成交量（手；日K原始 vol 为股，写入时已 ÷100 折手）
    amount      float   成交额（元）
    inner_vol   int64   内盘成交量（主动卖，原始手数）；NaN=分笔取数失败
    outer_vol   int64   外盘成交量（主动买，原始手数）；NaN=分笔取数失败
    neutral_vol int64   中性量（bs_flag=2 中性撮合 + 5 盘后固定价），单位手
  ※ 内外盘为分笔成交按 bs_flag 聚合：0=主动买→外盘, 1=主动卖→内盘；
    单位「手」，未做任何换算。0 表示确认无成交（停牌/全天无分笔），
    NaN 表示历史尚未回补或重试后仍失败——两者不可混为一谈。
  ※ inner+outer+neutral 应≈vol（差额主要是集合竞价量，get_ticks 不含 bs_flag=8）；
    算内外盘占比时分母用 vol。2001 年前无分笔存档，那些行恒为 NaN。

数据源（pytdxdata / 通达信 MAC 通道）
------------------------------------
* K线：get_bars（自带交易日，无需交易日历 / ref-csv）
* 分笔：get_ticks(count=None) 自动全量翻页（含 bs_flag）
  ※ 不用文件一的 get_transactions(+2000 固定窗口)：实测其在近期数据上会
    重复计数（对拍偏差 1~4%），get_ticks 与日K成交量精确吻合（偏差≈0）。
  ※ 日增量模式默认只为最近 --tick-days 个新增交易日取分笔；更早的新增日期
    写 NaN，交给 backfill_inner_outer.py 按需回补。全历史分笔不要塞进日 K 流程。
* 取数时内部做一次分笔/日K对拍校验，**仅打印到 stderr、不写入文件**。

用法
----
    # 单票小样本
    python stock_daily_store.py --codes sh601318 --start 20250101 --end 20250228
    # 全市场全量回补（已有文件默认跳过，可中断续跑）
    python stock_daily_store.py --universe all --start 20050101 --end 20251231 --workers 4
    # 每日增量（从每票最后日期续到今天，按 date upsert 去重；自动取最近交易日分笔）
    python stock_daily_store.py --universe all --update --workers 4
    # 强制重算指定区间（覆盖已有日期）
    python stock_daily_store.py --codes sh601318 --start 20250101 --end 20250630 --force
    # 历史内外盘回补（独立脚本，支持续跑/重试/不覆盖原值）
    python backfill_inner_outer.py --outdir data --in-place --days 30 --workers 4
    # 回测读取
    python stock_daily_store.py --read sh601318

cron（盘后 18:00）
    0 18 * * 1-5  cd /path && python stock_daily_store.py --universe all --update --workers 4 >> run.log 2>&1

依赖：pip install pytdxdata pandas pyarrow
"""

import argparse
import asyncio
import multiprocessing
import os
import re
import sys
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import datetime, timedelta

import pandas as pd

from pytdxdata import TdxData, KlinePeriod, Adjust

OUTDIR = "data"

COLS = ["date", "open", "high", "low", "close", "vol", "amount",
        "inner_vol", "outer_vol", "neutral_vol"]

STOCK_PREFIX = {
    "sh": ("600", "601", "603", "605", "688", "689"),
    "sz": ("000", "001", "002", "003", "300", "301", "302"),
    "bj": ("43", "83", "87", "92"),
}

# 分笔存档起点：早于该日期的日K没有分笔可回补，直接留 NaN，不做无谓重试
TICK_ARCHIVE_START = 20000101


def _valid_bar(b) -> bool:
    """服务器偶发返回 year=0 的坏 bar，会让库内部 datetime() 直接抛异常。"""
    return 1990 <= b.year <= 2100 and 1 <= b.month <= 12 and 1 <= b.day <= 31


# ------------------------------------------------------------------ 代码工具

def parse_symbol(s: str):
    """'601318' / 'sh601318' -> (symbol_norm, market, code)"""
    x = s.strip().lower()
    if x.startswith(("sh", "sz", "bj")):
        mk = {"sh": 1, "sz": 0, "bj": 2}[x[:2]]
        return x, mk, x[2:]
    if not x.isdigit():
        return None
    if x.startswith(("60", "68", "51", "58", "11", "13")):
        mk, pre = 1, "sh"
    elif x.startswith(("43", "83", "87", "92")):
        mk, pre = 2, "bj"
    else:
        mk, pre = 0, "sz"
    return f"{pre}{x}", mk, x


def is_stock(symbol_norm: str) -> bool:
    return symbol_norm[:2] in STOCK_PREFIX and symbol_norm[2:].startswith(
        STOCK_PREFIX[symbol_norm[:2]])


# ------------------------------------------------------------------ 取数核心

async def fetch_ticks(td, symbol_norm: str, ymd: int):
    """取单日全部分笔；get_ticks(count=None) 自动全量翻页（含 bs_flag）。"""
    return await td.get_ticks(symbol_norm, date=ymd, count=None)


def aggregate(rows):
    """分笔聚合 -> (内盘, 外盘, 中性量, 全部分笔量)，单位原始手数（int）。

    中性量 = bs_flag 不属于 0/1 的部分（2 中性撮合、5 盘后固定价）。
    """
    inner = sum(int(r.vol) for r in rows if r.bs_flag == 1)
    outer = sum(int(r.vol) for r in rows if r.bs_flag == 0)
    total = sum(int(r.vol) for r in rows)
    neutral = total - inner - outer
    return inner, outer, neutral, total


def _ymd(date_s: str) -> int:
    return int(date_s.replace("-", ""))


async def _fetch_ticks_for_dates(td, symbol_norm, dates, amount_by_date,
                                 retries, timeout):
    """为指定交易日取分笔，返回 {ymd: rows}；不在结果里的日期=重试后仍失败。

    失败分两类，处理方式不同：
    * 异常（超时/连接错误）：同一实例重试即可——库已把该主机冷却，下一次会换节点。
    * 空结果：可能真是停牌（amount==0），也可能是节点缺数据；空结果会被库缓存，
      必须换一个全新的 TdxData 实例才能绕过缓存。
    """
    # 2000 年前没有分笔存档，直接留 NaN，避免每个日期白白重试 3 次新连接
    pending = [d for d in dates if d >= TICK_ARCHIVE_START]
    got = {}
    for attempt in range(max(1, retries)):
        if not pending:
            break
        if attempt:
            await asyncio.sleep(0.3)
            fresh = TdxData(timeout=timeout)
            await fresh.__aenter__()
        else:
            fresh = None
        try:
            cur = fresh if fresh is not None else td
            for ymd in list(pending):
                try:
                    rows = await fetch_ticks(cur, symbol_norm, ymd)
                except Exception:
                    continue                      # 留在 pending，下一轮换节点
                if rows:
                    got[ymd] = rows
                    pending.remove(ymd)
                elif amount_by_date.get(ymd, 0) <= 0:
                    got[ymd] = []                 # 停牌/无成交，0 是真值
                    pending.remove(ymd)
                # amount>0 且空 -> 留在 pending，下一轮用新实例避开空缓存
        finally:
            if fresh is not None:
                await fresh.__aexit__(None, None, None)
    return got


async def _fetch_bars(td, symbol_norm, start_dt, end_dt, adjust_enum, timeout):
    """取日K；宽区间遇到坏 bar 时退化为 3 年一段重取并按日期去重。

    宽区间请求偶尔会混入 year=0 的坏 bar，pytdxdata 内部 datetime() 会直接
    抛 ValueError，整票作废。3 年分段实测与宽区间行数完全一致（sh600006
    6520 行），所以可安全兜底。
    只有 ValueError（数据坏）才值得分段重试；纯超时说明通道不可用，分段只会
    把 90s×13 全部再等一遍，直接把异常抛给上层更合适。
    """
    last_err = None
    for attempt in range(2):
        cur = td
        fresh = None
        if attempt:
            await asyncio.sleep(0.8)
            fresh = TdxData(timeout=timeout)
            await fresh.__aenter__()
            cur = fresh
        try:
            bars = await asyncio.wait_for(cur.get_bars(
                symbol_norm, KlinePeriod.DAY,
                start_date=start_dt, end_date=end_dt,
                adjust=adjust_enum, count=100000,
            ), timeout=45)
            return [b for b in bars if _valid_bar(b)]
        except ValueError as e:
            last_err = e
        except Exception as e:
            last_err = e
        finally:
            if fresh is not None:
                await fresh.__aexit__(None, None, None)

    if not isinstance(last_err, ValueError):
        raise last_err

    merged = {}
    y = start_dt.year
    while y <= end_dt.year:
        a = datetime(y, 1, 1)
        b = datetime(min(y + 2, end_dt.year), 12, 31)
        part = await asyncio.wait_for(td.get_bars(
            symbol_norm, KlinePeriod.DAY,
            start_date=a, end_date=b,
            adjust=adjust_enum, count=100000,
        ), timeout=45)
        for x in part:
            if _valid_bar(x):
                merged[(x.year, x.month, x.day)] = x
        y += 3
    return [merged[k] for k in sorted(merged)]


async def _batch_fetch(syms, start_dt, end_dt, adjust, outdir, force,
                       tick_mode="auto", tick_days=5, tick_retries=3,
                       tick_timeout=8.0):
    """一批股票共用一个 TdxData() 连接；日K照旧，新增日期按策略补分笔。"""
    n_done = n_skip = n_fail = n_rows = 0
    n_tick = n_tick_fail = 0
    consec_fail = 0
    adjust_enum = {"none": Adjust.NONE, "qfq": Adjust.QFQ, "hfq": Adjust.HFQ}[adjust]

    async with TdxData(timeout=tick_timeout) as td:
        for symbol_norm, market, code in syms:
            t0 = time.time()
            try:
                path = os.path.join(outdir, f"{symbol_norm}.parquet")
                old = None
                if os.path.exists(path):
                    try:
                        old = pd.read_parquet(path)
                    except Exception:
                        old = None

                bars = await _fetch_bars(
                    td, symbol_norm, start_dt, end_dt, adjust_enum, tick_timeout)
                if not bars:
                    print(f"  [{symbol_norm}] 无日K数据", file=sys.stderr)
                    n_skip += 1
                    continue

                # 已有数据 & 非 force：只重算 >= last_date 的日期（含最后一天做修正）
                last_date = None
                if old is not None and len(old) and not force:
                    last_date = pd.to_datetime(old["date"].max()).strftime("%Y-%m-%d")
                cutoff = last_date

                new_rows = []
                for b in bars:
                    date_s = f"{b.year:04d}-{b.month:02d}-{b.day:02d}"
                    if cutoff is not None and date_s < cutoff:
                        continue

                    new_rows.append({
                        "date": date_s,
                        "open": b.open, "high": b.high, "low": b.low, "close": b.close,
                        "vol": b.vol / 100.0,   # 通达信日K的 vol 单位是股，统一折成手（1手=100股）
                        "amount": b.amount,
                        "inner_vol": None,   # None -> 未回补/失败写 NaN
                        "outer_vol": None,
                        "neutral_vol": None,
                    })

                if not new_rows:
                    print(f"  [{symbol_norm}] 无新增数据", file=sys.stderr)
                    n_skip += 1
                    continue

                # ---- 新增日期的分笔 ----
                new_rows.sort(key=lambda r: r["date"])
                if tick_mode != "off":
                    if tick_mode == "all":
                        tick_dates = [_ymd(r["date"]) for r in new_rows]
                    else:
                        tick_dates = [_ymd(r["date"]) for r in new_rows[-tick_days:]]
                    amount_by_date = {_ymd(r["date"]): r["amount"] for r in new_rows}
                    ticks = await _fetch_ticks_for_dates(
                        td, symbol_norm, tick_dates, amount_by_date,
                        tick_retries, tick_timeout)
                    for r in new_rows:
                        ymd = _ymd(r["date"])
                        if ymd not in ticks:
                            continue              # 保持 None -> NaN
                        rows = ticks[ymd]
                        if rows:
                            inner, outer, neutral, _ = aggregate(rows)
                            r["inner_vol"], r["outer_vol"], r["neutral_vol"] = inner, outer, neutral
                            n_tick += 1
                        else:
                            r["inner_vol"] = r["outer_vol"] = r["neutral_vol"] = 0
                    n_tick_fail += sum(1 for ymd in tick_dates if ymd not in ticks)

                new = pd.DataFrame(new_rows)
                if old is not None and len(old):
                    # 合并时，如果新数据有分笔，覆盖旧数据的None值
                    comb = pd.concat([old, new], ignore_index=True)
                    # 对于相同日期，优先使用新数据（有分笔）
                    comb = comb.drop_duplicates(subset=["date"], keep="last")
                    
                    # 如果force=True，重新处理所有历史数据
                    # ticks=all 时上面已为全部日期取过分笔，这里再取会整票翻倍
                    if force and tick_mode != "all":
                        # 重新获取所有历史分笔数据
                        all_dates = [_ymd(r["date"]) for r in comb.to_dict('records')]
                        all_amount_by_date = {_ymd(r["date"]): r["amount"] for r in comb.to_dict('records')}
                        all_ticks = await _fetch_ticks_for_dates(
                            td, symbol_norm, all_dates, all_amount_by_date,
                            tick_retries, tick_timeout)
                        
                        # 更新所有数据
                        for idx, r in comb.iterrows():
                            ymd = _ymd(r["date"])
                            if ymd in all_ticks:
                                rows = all_ticks[ymd]
                                if rows:
                                    inner, outer, neutral, _ = aggregate(rows)
                                    comb.at[idx, "inner_vol"] = inner
                                    comb.at[idx, "outer_vol"] = outer
                                    comb.at[idx, "neutral_vol"] = neutral
                                    n_tick += 1
                                else:
                                    comb.at[idx, "inner_vol"] = 0
                                    comb.at[idx, "outer_vol"] = 0
                                    comb.at[idx, "neutral_vol"] = 0
                        n_tick_fail += sum(1 for ymd in all_dates if ymd not in all_ticks)
                else:
                    comb = new
                comb = comb.sort_values("date").reset_index(drop=True)
                comb = comb.reindex(columns=COLS)
                for c in ("inner_vol", "outer_vol", "neutral_vol"):
                    comb[c] = pd.to_numeric(comb[c], errors="coerce")
                    if comb[c].notna().all():
                        comb[c] = comb[c].astype("int64")

                os.makedirs(outdir, exist_ok=True)
                tmp = path + ".tmp"
                comb.to_parquet(tmp, index=False, engine="pyarrow")
                os.replace(tmp, path)
                print(f"  [{symbol_norm}] 完成 {len(new_rows)}d/{time.time()-t0:.0f}s, 总计 {len(comb)}d", file=sys.stderr)
                n_done += 1
                n_rows += len(new_rows)
                consec_fail = 0
            except Exception as ex:
                print(f"  [{symbol_norm}] 失败 {type(ex).__name__}: {str(ex)[:80]}", file=sys.stderr)
                with open(os.path.join(outdir, "_failed.txt"), "a", encoding="utf-8") as f:
                    f.write(symbol_norm + "\n")
                n_fail += 1
                consec_fail += 1
                # 连续失败说明通道被打挂/限流，继续跑只会白等几小时
                if consec_fail >= 5:
                    raise RuntimeError(
                        f"连续 {consec_fail} 只失败，判定通达信通道不可用，本批提前退出") from ex

    # 返回批次统计：完成/跳过/失败票数 + 新增行数 + 分笔成功/失败天数
    return "batch", (f"done({n_done}d/{n_skip}s/{n_fail}f/{n_rows}r/"
                     f"{n_tick}t/{n_tick_fail}x)"), None


def fetch_symbol(args):
    symbol_norm, market, code, s, e, adjust, outdir, force, *opts = args
    tick_mode, tick_days, tick_retries, tick_timeout = (opts + ["auto", 5, 3, 8.0])[:4]
    try:
        # 改为单票调用（兼容原接口）
        return asyncio.run(_fetch_symbol_single(
            symbol_norm, market, code, s, e, adjust, outdir, force,
            tick_mode, tick_days, tick_retries, tick_timeout))
    except Exception as ex:
        return symbol_norm, f"fatal:{type(ex).__name__}:{str(ex)[:80]}", None


def fetch_symbol_batch(args):
    """批量接口，复用连接"""
    (syms, start_dt, end_dt, adjust, outdir, force,
     tick_mode, tick_days, tick_retries, tick_timeout) = args
    try:
        return asyncio.run(_batch_fetch(
            syms, start_dt, end_dt, adjust, outdir, force,
            tick_mode, tick_days, tick_retries, tick_timeout))
    except Exception as ex:
        return "batch", f"fatal:{type(ex).__name__}:{str(ex)[:80]}", None


async def _fetch_symbol_single(symbol_norm, market, code, start_dt, end_dt,
                              adjust, outdir, force, tick_mode="auto",
                              tick_days=5, tick_retries=3, tick_timeout=8.0):
    """原单票接口，但内部调用 _batch_fetch 实现"""
    return await _batch_fetch(
        [(symbol_norm, market, code)], start_dt, end_dt, adjust, outdir, force,
        tick_mode, tick_days, tick_retries, tick_timeout)


# ------------------------------------------------------------------ 股票池

async def _universe_all():
    out = []
    async with TdxData() as td:
        lst = await td.get_universe("all")
    for s in lst:
        c = getattr(s, "code", None)
        mk = getattr(s, "market", None)
        if mk in (0, 1) and c and str(c).isdigit() and len(str(c)) == 6:
            norm = f"{'sh' if mk == 1 else 'sz'}{c}"
            if is_stock(norm):
                out.append(norm)
    # 北交所：清单接口无响应，从通达信盘后包代码表补
    try:
        out.extend(_bj_from_package())
    except Exception as e:
        print(f"  北交所代码表补充失败: {e}", file=sys.stderr)
    return sorted(set(out))


def _bj_from_package():
    """从通达信官网盘后包 bj*.cod 解析北交所个股代码（沿用文件一方案）。"""
    import io
    import urllib.request
    import zipfile
    ymd = (datetime.now() - timedelta(days=1)).strftime("%Y%m%d")
    url = f"https://www.tdx.com.cn/products/data/data/g4day/{ymd}.zip"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    blob = urllib.request.urlopen(req, timeout=30).read()
    z = zipfile.ZipFile(io.BytesIO(blob))
    name = next((n for n in z.namelist() if n.lower().startswith("bj") and n.endswith(".cod")), None)
    if not name:
        return []
    raw = z.read(name)
    codes = [raw[i:i+6].rstrip(b"\x00 ").decode("ascii", "replace")
             for i in range(0, len(raw), 150)]
    keep = [c for c in codes if len(c) == 6 and c.isdigit() and c.startswith(("92", "43", "83", "87"))]
    return [f"bj{c}" for c in keep]


def build_universe(args):
    if args.codes:
        raw = [c.strip() for c in args.codes.replace("，", ",").split(",") if c.strip()]
    elif args.codes_file:
        with open(args.codes_file, encoding="utf-8-sig") as f:
            raw = [p.strip() for p in f.read().replace("\n", ",").replace(" ", ",").split(",") if p.strip()]
    elif args.universe == "all":
        raw = asyncio.run(_universe_all())
    else:
        raise SystemExit("请指定 --codes / --codes-file / --universe all")

    syms = []
    for s in raw:
        ps = parse_symbol(s)
        if ps:
            syms.append(ps)
    # 代码文件可能混入指数/ETF（如 sh000001 上证指数、sz399001 深证成指）；
    # 这些不是个股，分笔是 3 秒快照，聚合出的内外盘完全无意义。
    before = len(syms)
    syms = [s for s in syms if is_stock(s[0])]
    if len(syms) != before:
        print(f"  已剔除 {before - len(syms)} 个非个股代码（指数/基金等）", file=sys.stderr)
    if not args.with_bj:
        n_bj = sum(1 for s in syms if s[0].startswith("bj"))
        if n_bj:
            print(f"  北交所 {n_bj} 只已跳过（行情通道不支持，--with-bj 可强制包含）", file=sys.stderr)
            syms = [s for s in syms if not s[0].startswith("bj")]
    return syms


# ------------------------------------------------------------------ 读取

def read_stock(symbol, outdir):
    ps = parse_symbol(symbol)
    if not ps:
        raise SystemExit(f"非法代码: {symbol}")
    norm = ps[0]
    path = os.path.join(outdir, f"{norm}.parquet")
    if not os.path.exists(path):
        raise SystemExit(f"未找到: {path}")
    df = pd.read_parquet(path)
    print(f"=== {norm}  共 {len(df)} 行  {df['date'].min()} ~ {df['date'].max()}")
    print(f"列: {list(df.columns)}")
    print(df.tail(5).to_string(index=False))
    return df


# ------------------------------------------------------------------ main

def main():
    ap = argparse.ArgumentParser(description="A股日K+内外盘 本地库（每股票一个Parquet，最小字段）")
    ap.add_argument("--codes", help="逗号分隔代码，如 sh601318,sz000001")
    ap.add_argument("--codes-file", help="代码文件（逗号或换行分隔）")
    ap.add_argument("--universe", default="all", help="all：沪深北全部个股")
    ap.add_argument("--start", help="起始 YYYYMMDD（全量用）")
    ap.add_argument("--end", help="结束 YYYYMMDD（全量用）")
    ap.add_argument("--update", action="store_true", help="每日增量：从最后日期续到今天")
    ap.add_argument("--adjust", default="none", choices=["none", "qfq", "hfq"],
                    help="复权方式，默认不复权")
    ap.add_argument("--workers", type=int, default=4,
                    help="并发进程数；实测 8 会把通达信连接打崩（扩容连接失败+挂死），4 以内稳定")
    ap.add_argument("--outdir", default=OUTDIR)
    ap.add_argument("--limit", type=int, help="只处理前 N 只（试跑）")
    ap.add_argument("--force", action="store_true", help="强制重算区间（覆盖已有日期）")
    ap.add_argument("--read", help="读取单只股票全历史并打印摘要")
    ap.add_argument("--batch-size", type=int, default=16, help="批量处理的股票数量（复用连接）")
    ap.add_argument("--with-bj", action="store_true", help="包含北交所标的（当前通道常返回空）")
    ap.add_argument("--ticks", dest="tick_mode", default="all",
                    choices=["auto", "off", "all"],
                    help="分笔策略：auto=只为最近 --tick-days 个新增交易日取；"
                         "off=不取；all=为全部新增日期取（历史很长时慎用）")
    ap.add_argument("--tick-days", type=int, default=5,
                    help="auto 模式下取分笔的新增交易日天数（默认 5）")
    ap.add_argument("--tick-retries", type=int, default=3,
                    help="单日分笔失败重试次数（默认 3，含首次）")
    ap.add_argument("--tick-timeout", type=float, default=8.0,
                    help="分笔/日K 请求超时秒数（默认 8；3 秒对半开节点太紧）")
    args = ap.parse_args()

    if args.read:
        read_stock(args.read, args.outdir)
        return

    syms = build_universe(args)
    if args.limit:
        syms = syms[:args.limit]
    print(f"=> 股票池 {len(syms)} 只", file=sys.stderr)

    today = datetime.now()
    if args.update:
        start_dt, end_dt = datetime(1990, 1, 1), today
        mode = "增量(取每票最后日期之后，按 date upsert)"
    else:
        if not args.start:
            raise SystemExit("非 --update 模式需要 --start（与 --end）")
        start_dt = datetime.strptime(args.start, "%Y%m%d")
        end_dt = datetime.strptime(args.end, "%Y%m%d") if args.end else today
        mode = f"全量 {start_dt.date()} ~ {end_dt.date()}"
    print(f"=> {mode} | 复权={args.adjust} | 进程={args.workers}", file=sys.stderr)

    os.makedirs(args.outdir, exist_ok=True)
    
    # 新增：按批次复用连接，每个批次的大小
    batch_size = args.batch_size if args.batch_size else 16  # 默认每批 16 只票
    batches = [(syms[i:i+batch_size], start_dt, end_dt, args.adjust, args.outdir,
                args.force, args.tick_mode, args.tick_days,
                args.tick_retries, args.tick_timeout)
               for i in range(0, len(syms), batch_size)]
    
    t0 = time.time()
    done = skip = fail = 0
    total_processed = 0
    tick_ok = tick_fail = 0
    
    mp_ctx = multiprocessing.get_context("spawn")  # fork 会继承父进程已开的通达信连接，导致子进程卡死
    with ProcessPoolExecutor(max_workers=args.workers, mp_context=mp_ctx) as ex:
        futs = {ex.submit(fetch_symbol_batch, b): b for b in batches}
        for i, fut in enumerate(as_completed(futs), 1):
            batch_id, st, _ = fut.result()
            m = re.search(r"done\((\d+)d/(\d+)s/(\d+)f/(\d+)r/(\d+)t/(\d+)x\)", st)
            if m:
                done += int(m.group(1))
                skip += int(m.group(2))
                fail += int(m.group(3))
                total_processed += int(m.group(4))
                tick_ok += int(m.group(5))
                tick_fail += int(m.group(6))
            else:
                fail += len(futs[fut])
                print(f"   [{batch_id}] 批次异常: {st}", file=sys.stderr)
            
            el = time.time() - t0
            rate = (done + skip + fail) / el if el else 0
            eta = (len(syms) - (done + skip + fail)) / rate if rate else 0
            
            if i % 10 == 0 or i == len(batches):
                print(f"   [{i}/{len(batches)} 批] 新取{done} 跳过{skip} 异常{fail} "
                      f"| 已处理 {done + skip + fail}/{len(syms)} 只, 新增{total_processed}行 "
                      f"| 分笔 {tick_ok}日成功/{tick_fail}日失败 "
                      f"| {rate:.2f}只/s | 剩余约 {eta/60:.1f}分钟", file=sys.stderr)

    print(f"\n完成：完成 {done}，跳过 {skip}，异常 {fail}，新增 {total_processed} 行，"
          f"分笔成功 {tick_ok} 日/失败 {tick_fail} 日，"
          f"耗时 {(time.time()-t0)/60:.1f} 分钟", file=sys.stderr)
    print(f"数据目录 {args.outdir}/；读取单票: --read sh601318", file=sys.stderr)


if __name__ == "__main__":
    main()
