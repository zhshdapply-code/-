#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
update_daily.py — 每日增量更新「上证 A 股 + 科创板」阿姆士(ARMS/TRIN)数据。

做法：
  * 用新浪最近 500 根日线（含前复权因子）重算最近约两年的 ARMS；
  * 与已有 CSV 合并：新数据覆盖重叠日期，旧数据保留更早的历史；
  * 只输出 --start 之后的日期；
  * 任何股票抓取失败都会退出且不写文件，避免发布残缺数据。

运行：
    python update_daily.py --workers 8 --sleep 0.05
    python update_daily.py --csv data/sse_a_star_arms.csv --start 20260101
"""
from __future__ import annotations

import argparse
import datetime as dt
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import pandas as pd

from sse_arms import (
    RateLimiter,
    breadth_frame,
    load_sina_history,
    load_universe_sse,
    safe_div,
)

COLUMNS = [
    "date", "market", "volume_unit",
    "up_count", "down_count", "flat_count", "total_count",
    "up_volume", "down_volume", "flat_volume",
    "adl", "adr", "arms", "ma_adl", "ma_adr", "ma_arms",
]


def cst_today() -> str:
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).strftime("%Y%m%d")


def derive_metrics(daily: pd.DataFrame, window: int, market: str,
                   volume_unit: str) -> pd.DataFrame:
    daily = daily.rename(
        columns={
            "up": "up_count", "down": "down_count", "flat": "flat_count",
            "up_vol": "up_volume", "down_vol": "down_volume", "flat_vol": "flat_volume",
        }
    )
    daily["total_count"] = daily["up_count"] + daily["down_count"] + daily["flat_count"]
    daily["adl"] = daily["up_count"] - daily["down_count"]
    daily["adr"] = safe_div(daily["up_count"], daily["down_count"])
    volume_ratio = safe_div(daily["up_volume"], daily["down_volume"])
    daily["arms"] = safe_div(daily["adr"], volume_ratio)
    daily["ma_adl"] = daily["adl"].rolling(window, min_periods=window).mean()
    daily["ma_adr"] = daily["adr"].rolling(window, min_periods=window).mean()
    daily["ma_arms"] = daily["arms"].rolling(window, min_periods=window).mean()
    daily["date"] = pd.to_datetime(daily["date"]).dt.strftime("%Y%m%d")
    daily["market"] = market
    daily["volume_unit"] = volume_unit
    return daily[COLUMNS]


def main() -> None:
    parser = argparse.ArgumentParser(description="每日增量更新上证A股+科创板 ARMS")
    parser.add_argument("--csv", default="data/sse_a_star_arms.csv", help="数据文件")
    parser.add_argument("--start", default="20260101", help="输出起始日期 YYYYMMDD")
    parser.add_argument("--end", default=cst_today(), help="抓取结束日期 YYYYMMDD")
    parser.add_argument("--window", type=int, default=21, help="MA 窗口")
    parser.add_argument("--cache-dir", default=".cache/sina", help="原始日线缓存目录")
    parser.add_argument("--workers", type=int, default=8, help="并发线程数")
    parser.add_argument("--sleep", type=float, default=0.05, help="请求最小间隔（秒）")
    parser.add_argument("--limit", type=int, default=0, help="调试：只处理前 N 只")
    parser.add_argument("--min-total", type=int, default=2200,
                        help="最新交易日有效股票数低于此值则拒绝更新")
    parser.add_argument("--no-delisted", action="store_true", help="不纳入退市股")
    args = parser.parse_args()

    secs = load_universe_sse(include_star=True, include_delisted=not args.no_delisted)
    if args.limit:
        secs = secs[: args.limit]
    if not secs:
        raise SystemExit("股票池为空")

    limiter = RateLimiter(args.sleep)
    pieces: list[pd.DataFrame] = []
    failed: list[str] = []

    def fetch_one(sec):
        try:
            return sec, load_sina_history(sec.code, args.cache_dir, args.end, limiter), None
        except Exception as exc:  # noqa: BLE001
            return sec, None, exc

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(fetch_one, sec) for sec in secs]
        for i, fut in enumerate(as_completed(futures), 1):
            sec, hist, err = fut.result()
            if hist is None:
                failed.append(sec.code)
                print(f"[warn] {sec.code} {sec.name}: {err}")
            else:
                try:
                    part = breadth_frame(hist)
                    if not part.empty:
                        pieces.append(part)
                except Exception as exc:  # noqa: BLE001
                    failed.append(sec.code)
                    print(f"[warn] {sec.code} {sec.name}: {exc}")
            if i % 100 == 0 or i == len(secs):
                print(f"  已处理 {i}/{len(secs)}，失败 {len(failed)}")

    if failed:
        raise SystemExit(f"有 {len(failed)} 只股票抓取失败，放弃本次更新: {failed[:20]}")
    if not pieces:
        raise SystemExit("没有拿到任何行情数据")

    raw = pd.concat(pieces, ignore_index=True).groupby("date", as_index=False).sum(numeric_only=True)
    new = derive_metrics(raw, args.window, "sse_a_star", "share")
    if new.empty:
        raise SystemExit("新数据为空")

    latest = new.iloc[-1]
    if args.min_total and latest["total_count"] < args.min_total:
        raise SystemExit(
            f"最新交易日 {latest['date']} 有效股票数仅 {latest['total_count']}，低于阈值 {args.min_total}，放弃更新"
        )

    csv_path = Path(args.csv)
    old = pd.read_csv(csv_path, dtype={"date": str}) if csv_path.exists() else pd.DataFrame()
    if not old.empty:
        old = old[COLUMNS]
        # 新数据覆盖 [new_min, new_max]；更早的旧数据保留，更新源滞后时也保留旧数据的尾部
        old_keep = old[old["date"] < new["date"].min()]
        old_tail = old[old["date"] > new["date"].max()]
        combined = pd.concat([old_keep, new, old_tail], ignore_index=True)
    else:
        combined = new
    combined = combined.sort_values("date").drop_duplicates("date", keep="last")
    # 新窗口最前面约 20 天的 MA 可能因窗口预热不足而为空，用旧文件里已有的 MA 补上
    if not old.empty:
        old_ma = old[["date", "ma_adl", "ma_adr", "ma_arms"]]
        combined = combined.merge(old_ma, on="date", how="left", suffixes=("", "_old"))
        for col in ["ma_adl", "ma_adr", "ma_arms"]:
            combined[col] = combined[col].fillna(combined[f"{col}_old"])
        combined = combined.drop(columns=[f"{col}_old" for col in ["ma_adl", "ma_adr", "ma_arms"]])
    combined = combined[(combined["date"] >= args.start) & (combined["date"] <= args.end)]

    csv_path.parent.mkdir(parents=True, exist_ok=True)
    combined.to_csv(csv_path, index=False, encoding="utf-8-sig")
    last = combined.iloc[-1]
    print(f"完成: {len(combined)} 个交易日，最新 {last['date']}；"
          f"上涨 {int(last['up_count'])} / 下跌 {int(last['down_count'])}，"
          f"ARMS={last['arms']:.4f}，MAARMS={last['ma_arms']:.4f} -> {csv_path}")


if __name__ == "__main__":
    main()
