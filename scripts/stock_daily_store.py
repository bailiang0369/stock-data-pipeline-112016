#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
A股日K + 内外盘 本地库构建 / 每日增量更新 （纯 asyncio 版，无进程池）
========================================================================

和原版差异
----------
* 砍掉 ProcessPoolExecutor，**单进程 asyncio**，用 Semaphore 控制并发
* 直接调用 pytdxdata 原生批量 API（get_bars concurrency=24），提速 5~10x
* 超时由 timeout-minutes 控制，脚本不再被 Python 层 spawn 开销浪费时间

存储设计（不变）
----------------
* 每只股票一个 Parquet 文件 `data/{symbol}.parquet`
* 字段：date/open/high/low/close/vol/amount/inner_vol/outer_vol/neutral_vol

依赖：pip install pytdxdata pandas pyarrow
"""

import argparse
import asyncio
import os
import sys
import time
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

TICK_ARCHIVE_START = 20000101


def _valid_bar(b) -> bool:
    return 1990 <= b.year <= 2100 and 1 <= b.month <= 12 and 1 <= b.day <= 31


def parse_symbol(s: str):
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


# ------------------------------------------------------------------ 核心取数（单票 async）

async def _fetch_bars(td, symbol_norm, start_dt, end_dt, adjust_enum, timeout):
    """取日K；宽区间遇到坏 bar 时退化为 3 年一段重取"""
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

    # 3 年分段兜底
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


async def fetch_ticks(td, symbol_norm, ymd: int):
    return await td.get_ticks(symbol_norm, date=ymd, count=None)


def aggregate(rows):
    inner = sum(int(r.vol) for r in rows if r.bs_flag == 1)
    outer = sum(int(r.vol) for r in rows if r.bs_flag == 0)
    total = sum(int(r.vol) for r in rows)
    neutral = total - inner - outer
    return inner, outer, neutral, total


def _ymd(date_s: str) -> int:
    return int(date_s.replace("-", ""))


async def _fetch_ticks_for_dates(td, symbol_norm, dates, amount_by_date,
                                 retries, timeout):
    """为指定交易日**并发**取分笔。"""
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
            # 并发取所有 pending 天的 tick
            tasks = [fetch_ticks(cur, symbol_norm, ymd) for ymd in pending]
            results = await asyncio.gather(*tasks, return_exceptions=True)
            failed = []
            for ymd, rows in zip(pending, results):
                if isinstance(rows, Exception):
                    failed.append(ymd)
                    continue
                if rows:
                    got[ymd] = rows
                elif amount_by_date.get(ymd, 0) <= 0:
                    got[ymd] = []
                else:
                    failed.append(ymd)
            pending = failed
        finally:
            if fresh is not None:
                await fresh.__aexit__(None, None, None)
    return got


# ------------------------------------------------------------------ 单票处理

async def _process_one(symbol_norm, market, code, td,
                       start_dt, end_dt, adjust_enum, outdir, force,
                       tick_mode, tick_days, tick_retries, tick_timeout):
    """单票全流程：取K线 → 可选分笔 → 写parquet"""
    t0 = time.time()
    path = os.path.join(outdir, f"{symbol_norm}.parquet")

    try:
        # ---- 读旧数据 ----
        old = None
        if os.path.exists(path):
            try:
                old = pd.read_parquet(path)
            except Exception:
                old = None

        # ---- 取K线 ----
        bars = await _fetch_bars(
            td, symbol_norm, start_dt, end_dt, adjust_enum, tick_timeout)
        if not bars:
            print(f"  [{symbol_norm}] 无日K数据", file=sys.stderr)
            return symbol_norm, "skip", 0, 0

        # ---- 切分增量 / 全量 ----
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
                "vol": b.vol / 100.0,
                "amount": b.amount,
                "inner_vol": None, "outer_vol": None, "neutral_vol": None,
            })

        if not new_rows:
            print(f"  [{symbol_norm}] 无新增数据", file=sys.stderr)
            return symbol_norm, "skip", 0, 0

        # ---- 分笔 ----
        tick_ok = tick_fail = 0
        if tick_mode != "off":
            new_rows.sort(key=lambda r: r["date"])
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
                    continue
                rows = ticks[ymd]
                if rows:
                    inner, outer, neutral, _ = aggregate(rows)
                    r["inner_vol"], r["outer_vol"], r["neutral_vol"] = inner, outer, neutral
                    tick_ok += 1
                else:
                    r["inner_vol"] = r["outer_vol"] = r["neutral_vol"] = 0
            tick_fail = sum(1 for ymd in tick_dates if ymd not in ticks)

        new = pd.DataFrame(new_rows)
        if old is not None and len(old):
            comb = pd.concat([old, new], ignore_index=True)
            comb = comb.drop_duplicates(subset=["date"], keep="last")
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

        dt_s = f"{bars[0].year:04d}-{bars[0].month:02d}-{bars[0].day:02d}"
        dt_e = f"{bars[-1].year:04d}-{bars[-1].month:02d}-{bars[-1].day:02d}"
        print(f"  [{symbol_norm}] ✅ {len(new_rows)}d新增/{len(comb)}d总计/{time.time()-t0:.0f}s  区间{dt_s}~{dt_e}",
              file=sys.stderr)
        return symbol_norm, "done", len(new_rows), len(comb)

    except Exception as ex:
        print(f"  [{symbol_norm}] ❌ {type(ex).__name__}: {str(ex)[:100]}", file=sys.stderr)
        with open(os.path.join(outdir, "_failed.txt"), "a", encoding="utf-8") as f:
            f.write(f"{symbol_norm}\t{type(ex).__name__}\t{str(ex)[:200]}\n")
        return symbol_norm, "fail", 0, 0


# ------------------------------------------------------------------ 股票池

async def _universe_all():
    """分别拉沪深两市代码表（get_universe("all")实测只返回深市）。"""
    out = []
    async with TdxData() as td:
        lst_sh = await td.get_universe("sh")
        lst_sz = await td.get_universe("sz")
        lst = list(lst_sh) + list(lst_sz)
    for s in lst:
        c = getattr(s, "code", None)
        mk = getattr(s, "market", None)
        if mk in (0, 1) and c and str(c).isdigit() and len(str(c)) == 6:
            norm = f"{'sh' if mk == 1 else 'sz'}{c}"
            if is_stock(norm):
                out.append(norm)
    # 北交所（跳过，pytdxdata通道不稳）
    return sorted(set(out))


def build_universe(args):
    if args.codes:
        raw = [c.strip() for c in args.codes.replace("，", ",").split(",") if c.strip()]
    elif args.universe == "all":
        raw = asyncio.run(_universe_all())
    else:
        raise SystemExit("请指定 --codes 或 --universe all")

    syms = []
    for s in raw:
        ps = parse_symbol(s)
        if ps:
            syms.append(ps)
    before = len(syms)
    syms = [s for s in syms if is_stock(s[0])]
    if len(syms) != before:
        print(f"  已剔除 {before - len(syms)} 个非个股代码（指数/基金等）", file=sys.stderr)
    n_bj = sum(1 for s in syms if s[0].startswith("bj"))
    if n_bj:
        print(f"  北交所 {n_bj} 只已跳过（行情通道不支持）", file=sys.stderr)
        syms = [s for s in syms if not s[0].startswith("bj")]
    return syms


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


# ------------------------------------------------------------------ 主调度（纯 asyncio）

async def _run_all(syms, start_dt, end_dt, adjust, outdir, force,
                   tick_mode, tick_days, tick_retries, tick_timeout,
                   concurrency, progress_file):
    """全局并发跑全市场"""
    adjust_enum = {"none": Adjust.NONE, "qfq": Adjust.QFQ, "hfq": Adjust.HFQ}[adjust]
    sem = asyncio.Semaphore(concurrency)
    stats = {"done": 0, "skip": 0, "fail": 0, "rows_new": 0, "rows_total": 0}
    t0 = time.time()

    async def _task(td, norm, mk, code):
        async with sem:
            return await _process_one(
                norm, mk, code, td,
                start_dt, end_dt, adjust_enum, outdir, force,
                tick_mode, tick_days, tick_retries, tick_timeout)

    # 单连接池共用（pytdxdata内部自行路由到多服务器）
    async with TdxData(timeout=tick_timeout) as td:
        tasks = [_task(td, norm, mk, code) for (norm, mk, code) in syms]
        n = len(tasks)
        done_count = 0

        for coro in asyncio.as_completed(tasks):
            norm, status, rows_new, rows_total = await coro
            done_count += 1
            stats[status] += 1
            stats["rows_new"] += rows_new
            stats["rows_total"] += rows_total

            if done_count % 50 == 0 or done_count == n:
                el = time.time() - t0
                rate = done_count / el if el else 0
                eta = (n - done_count) / rate if rate else 0
                print(f"  ⏳ [{done_count}/{n}] done={stats['done']} skip={stats['skip']} "
                      f"fail={stats['fail']} | {rate:.2f}只/s | ETA {eta/60:.1f}min",
                      file=sys.stderr)

                if progress_file:
                    try:
                        with open(progress_file, "w") as pf:
                            pf.write(f"{done_count}/{n}\t{stats}\t{el:.0f}s\teta={eta/60:.1f}min\n")
                    except Exception:
                        pass

    return stats, time.time() - t0


def main():
    ap = argparse.ArgumentParser(description="A股日K+内外盘 本地库（纯 asyncio 版）")
    ap.add_argument("--codes")
    ap.add_argument("--universe", default="all")
    ap.add_argument("--start")
    ap.add_argument("--end")
    ap.add_argument("--update", action="store_true")
    ap.add_argument("--adjust", default="none", choices=["none", "qfq", "hfq"])
    ap.add_argument("--concurrency", type=int, default=16,
                    help="全局并发数；实测 16~24 稳定（原 ProcessPool 仅 2~4）")
    ap.add_argument("--outdir", default=OUTDIR)
    ap.add_argument("--limit", type=int)
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--read")
    ap.add_argument("--ticks", dest="tick_mode", default="off",
                    choices=["auto", "off", "all"])
    ap.add_argument("--tick-days", type=int, default=5)
    ap.add_argument("--tick-retries", type=int, default=3)
    ap.add_argument("--tick-timeout", type=float, default=10.0)
    ap.add_argument("--progress-file", default=None,
                    help="每 50 只写一次进度到文件（Actions 可 cat 查看）")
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
        mode = "增量(从最后日期续到今天)"
    else:
        if not args.start:
            raise SystemExit("非 --update 模式需要 --start")
        start_dt = datetime.strptime(args.start, "%Y%m%d")
        end_dt = datetime.strptime(args.end, "%Y%m%d") if args.end else today
        mode = f"全量 {start_dt.date()} ~ {end_dt.date()}"
    print(f"=> {mode} | 复权={args.adjust} | 并发={args.concurrency} | ticks={args.tick_mode}",
          file=sys.stderr)

    os.makedirs(args.outdir, exist_ok=True)

    stats, elapsed = asyncio.run(_run_all(
        syms, start_dt, end_dt, args.adjust, args.outdir, args.force,
        args.tick_mode, args.tick_days, args.tick_retries, args.tick_timeout,
        args.concurrency, args.progress_file))

    print(f"\n✅ 完成: {stats['done']}完成 {stats['skip']}跳过 {stats['fail']}异常",
          file=sys.stderr)
    print(f"   新增 {stats['rows_new']}行 | 总计 {stats['rows_total']}行",
          file=sys.stderr)
    print(f"   总耗时 {elapsed/60:.1f}分钟 = {elapsed/3600:.2f}小时",
          file=sys.stderr)
    print(f"   速率 {len(syms)/elapsed:.2f}只/s = {len(syms)/elapsed*60:.1f}只/min",
          file=sys.stderr)


if __name__ == "__main__":
    main()
