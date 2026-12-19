#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
sse_arms.py — 用免费公开行情自己计算「上证 A 股 / 上证 A 股+科创板」的阿姆士(ARMS/TRIN)指标。

口径（与常见的经管之家/天软数据集一致）：
    ADL  = 上涨家数 - 下跌家数
    ADR  = 上涨家数 / 下跌家数
    ARMS = (上涨家数 / 下跌家数) / (上涨公司成交量 / 下跌公司成交量)
    MAARMS = ARMS 在 N 个交易日上的简单移动平均

数据源（--source，三选一）：
    * eastmoney：股票池用上交所官方列表，日行情用东方财富 K 线接口。
      一次性下载每只股票的完整历史，速度快，但东财有 IP 限流。
    * baostock：股票池和日行情都来自 baostock（免费、免 token）。
      只下载 --start~--end 区间，速度慢于东财但更稳；需要 pip install baostock。
    * tencent：股票池用上交所官方列表，日行情用腾讯 K 线接口（前复权）。
      每只股票一次请求；单次最多约 640 根 K 线，适合近几年区间。成交量会自动统一为股。
    * sina：股票池用上交所官方列表，日行情用新浪最近 500 根日线 + 前复权因子。
      适合近几年区间；会自动用前复权价算涨跌幅，且 2026 年数据天然带 2025 年预热，
      MAARMS 在 2026 年 1 月也能算出来。成交量单位是股。

用法：
    python sse_arms.py --start 20240101 --end 20241231 --out sse_arms_2024.csv
    python sse_arms.py --source baostock --start 20200101 --end 20241231 --window 21
    python sse_arms.py --universe sse_a_star --window 21
    python sse_arms.py --limit 20 --start 20241201 --end 20241231  # 调试用小样本

注意：
    1. eastmoney 首次运行会把每只股票的完整日线缓存在 --cache-dir，约 2300+ 个文件；
       baostock 按区间缓存。之后重跑很快。
    2. 东财对高频请求有 IP 限流。默认串行 + 0.2 秒间隔；被限流时把 --sleep 调大，
       或换 --source baostock，或分次补跑（已缓存的股票不会重复下载）。
    3. 免费接口只适合研究；原始行情数据的授权请遵守交易所/数据源条款。
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)
SSE_URL = "https://query.sse.com.cn/sseQuery/commonQuery.do"
SSE_SQL_ID = "COMMON_SSE_CP_GPJCTPZ_GPLB_GP_L"
EM_KLINE_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
EM_UT = "7eea3edcaed734bea9cbfc24409ed989"


class RateLimiter:
    """所有共享同一实例的线程按固定最小间隔依次发请求。"""

    def __init__(self, min_interval: float) -> None:
        self.min_interval = max(0.0, float(min_interval))
        self._lock = threading.Lock()
        self._next = 0.0

    def wait(self) -> None:
        if self.min_interval <= 0:
            return
        with self._lock:
            now = time.monotonic()
            if now < self._next:
                time.sleep(self._next - now)
                now = time.monotonic()
            self._next = now + self.min_interval


@dataclass(frozen=True)
class Security:
    code: str
    name: str
    list_date: str = ""
    delist_date: str = ""
    board: str = ""

    @property
    def is_star(self) -> bool:
        return self.code.startswith(("688", "689"))


def http_json(url: str, params: dict, headers: dict | None = None,
              retries: int = 3, backoff: float = 2.0) -> dict:
    query = urllib.parse.urlencode(params)
    req = urllib.request.Request(
        f"{url}?{query}",
        headers={"User-Agent": UA, "Accept": "application/json, text/plain, */*", **(headers or {})},
    )
    last_err: Exception | None = None
    for attempt in range(retries + 1):
        try:
            with urllib.request.urlopen(req, timeout=45) as resp:
                raw = resp.read().decode("utf-8", "replace")
            return json.loads(raw)
        except Exception as exc:  # noqa: BLE001 - 网络错误统一重试
            last_err = exc
            if attempt < retries:
                time.sleep(backoff * (2 ** attempt))
    raise RuntimeError(f"request failed: {url} ({last_err})")


def http_text(url: str, params: dict | None = None, headers: dict | None = None,
              retries: int = 3, backoff: float = 2.0) -> str:
    query = urllib.parse.urlencode(params) if params else ""
    full_url = f"{url}?{query}" if query else url
    req = urllib.request.Request(
        full_url,
        headers={"User-Agent": UA, "Accept": "*/*", **(headers or {})},
    )
    last_err: Exception | None = None
    for attempt in range(retries + 1):
        try:
            with urllib.request.urlopen(req, timeout=45) as resp:
                return resp.read().decode("utf-8", "replace")
        except Exception as exc:  # noqa: BLE001 - 网络错误统一重试
            last_err = exc
            if attempt < retries:
                time.sleep(backoff * (2 ** attempt))
    raise RuntimeError(f"request failed: {url} ({last_err})")


def sse_list(stock_type: str, company_status: str) -> list[Security]:
    js = http_json(
        SSE_URL,
        {
            "STOCK_TYPE": stock_type,
            "sqlId": SSE_SQL_ID,
            "COMPANY_STATUS": company_status,
            "type": "inParams",
            "isPagination": "true",
            "pageHelp.cacheSize": "1",
            "pageHelp.beginPage": "1",
            "pageHelp.pageSize": "10000",
            "pageHelp.pageNo": "1",
            "pageHelp.endPage": "1",
        },
        {"Referer": "https://www.sse.com.cn/assortment/stock/list/share/"},
    )
    rows = js.get("result") or []
    out = []
    for row in rows:
        code = str(row.get("A_STOCK_CODE") or "").strip()
        if not code:
            continue
        out.append(
            Security(
                code=code,
                name=str(row.get("SEC_NAME_CN") or ""),
                list_date=str(row.get("LIST_DATE") or ""),
                delist_date=str(row.get("DELIST_DATE") or ""),
                board="star" if stock_type == "8" else "main",
            )
        )
    return out


def load_universe_sse(include_star: bool, include_delisted: bool) -> list[Security]:
    securities: dict[str, Security] = {}
    stock_types = ["1", "8"] if include_star else ["1"]
    for stock_type in stock_types:
        for sec in sse_list(stock_type, "2,4,5,7,8"):  # 目前上市
            securities[sec.code] = sec
    if include_delisted:
        for stock_type in stock_types:
            for sec in sse_list(stock_type, "3"):  # 已退市
                securities.setdefault(sec.code, sec)
    # 只用沪市 A 股/科创板，排除 B 股（900xxx）等
    prefixes = ("60", "68") if include_star else ("60",)
    return sorted(
        (s for s in securities.values() if s.code.startswith(prefixes)),
        key=lambda s: s.code,
    )


def load_universe_baostock(bs, include_star: bool, include_delisted: bool) -> list[Security]:
    rs = bs.query_stock_basic()
    if rs.error_code != "0":
        raise RuntimeError(f"baostock query_stock_basic 失败: {rs.error_msg}")
    securities: dict[str, Security] = {}
    while rs.next():
        code, name, ipo, out, typ, status = rs.get_row_data()
        if typ != "1":  # 1=股票；指数/基金等跳过
            continue
        if not code.startswith(("sh.60", "sh.68")):
            continue
        if not include_star and code.startswith(("sh.688", "sh.689")):
            continue
        if status != "1" and not include_delisted:
            continue
        short = code.split(".", 1)[1]
        securities[short] = Security(
            code=short,
            name=name,
            list_date=ipo,
            delist_date=out,
            board="star" if short.startswith(("688", "689")) else "main",
        )
    return sorted(securities.values(), key=lambda s: s.code)


def em_kline_path(cache_dir: str | Path, code: str) -> Path:
    return Path(cache_dir) / f"em_{code}.csv"


def fetch_em_history(code: str, limiter: RateLimiter, retries: int = 4) -> pd.DataFrame:
    """下载单只沪市股票的全部不复权日线，返回 date/pct_chg/volume。"""
    limiter.wait()
    params = {
        "fields1": "f1,f2,f3,f4,f5,f6",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61,f116",
        "ut": EM_UT,
        "klt": "101",  # 日线
        "fqt": "0",    # 不复权
        "secid": f"1.{code}",  # 1 = 上交所
        "beg": "19900101",
        "end": "20500101",
    }
    last_err: Exception | None = None
    for attempt in range(retries + 1):
        try:
            js = http_json(
                EM_KLINE_URL, params,
                {"Referer": "https://quote.eastmoney.com/"},
                retries=1,
            )
            break
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            time.sleep(2.0 * (2 ** attempt))
    else:
        raise RuntimeError(f"{code}: {last_err}")

    data = js.get("data") or {}
    klines = data.get("klines") or []
    if not klines:
        return pd.DataFrame(columns=["date", "pct_chg", "volume"])
    rows = [item.split(",") for item in klines]
    df = pd.DataFrame(
        rows,
        columns=[
            "date", "open", "close", "high", "low", "volume", "amount",
            "amplitude", "pct_chg", "change", "turnover",
        ],
    )
    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.strftime("%Y-%m-%d")
    df["pct_chg"] = pd.to_numeric(df["pct_chg"], errors="coerce")
    # 东财 f56 的单位是“手”，统一乘 100 成“股”，与 baostock 口径一致
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce") * 100
    return df[["date", "pct_chg", "volume"]].dropna(subset=["date"])


def load_em_history(code: str, cache_dir: str | Path, limiter: RateLimiter) -> pd.DataFrame:
    cache = em_kline_path(cache_dir, code)
    if cache.exists():
        try:
            df = pd.read_csv(cache, dtype={"date": str})
            if {"date", "pct_chg", "volume"}.issubset(df.columns):
                return df
        except Exception:  # noqa: BLE001 - 缓存损坏则重下
            pass
    df = fetch_em_history(code, limiter)
    if not df.empty:  # 空结果可能是限流/临时故障，不写缓存，便于下次重试
        cache.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(cache, index=False)
    return df


def daterange_for_baostock(start: str, end: str) -> tuple[str, str]:
    def iso(s: str) -> str:
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return iso(start), iso(end)


def fetch_bs_history(bs, code: str, start: str, end: str) -> pd.DataFrame:
    """baostock 逐股下载；pctChg 已按除权除息参考价计算，volume 单位为股。"""
    start_iso, end_iso = daterange_for_baostock(start, end)
    rs = bs.query_history_k_data_plus(
        f"sh.{code}",
        "date,pctChg,volume,tradestatus",
        start_date=start_iso,
        end_date=end_iso,
        frequency="d",
        adjustflag="3",
    )
    if rs.error_code != "0":
        raise RuntimeError(f"{code}: baostock {rs.error_msg}")
    rows = []
    while rs.next():
        rows.append(rs.get_row_data())
    if not rows:
        return pd.DataFrame(columns=["date", "pct_chg", "volume"])
    df = pd.DataFrame(rows, columns=["date", "pct_chg", "volume", "tradestatus"])
    df["pct_chg"] = pd.to_numeric(df["pct_chg"], errors="coerce")
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce")
    return df[["date", "pct_chg", "volume"]]


def load_bs_history(bs, code: str, cache_dir: str | Path,
                    start: str, end: str) -> pd.DataFrame:
    cache = Path(cache_dir) / f"bs_{code}_{start}_{end}.csv"
    if cache.exists():
        try:
            df = pd.read_csv(cache, dtype={"date": str})
            if {"date", "pct_chg", "volume"}.issubset(df.columns):
                return df
        except Exception:  # noqa: BLE001
            pass
    df = fetch_bs_history(bs, code, start, end)
    if not df.empty:
        cache.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(cache, index=False)
    return df


TX_URL = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
SINA_KLINE_URL = "https://quotes.sina.cn/cn/api/json_v2.php/CN_MarketDataService.getKLineData"
SINA_QFQ_URL = "https://finance.sina.com.cn/realstock/company/sh{code}/qfq.js"


def fetch_tx_history(code: str, start: str, end: str, limiter: RateLimiter,
                     retries: int = 4) -> pd.DataFrame:
    """腾讯前复权日线；用前复权收盘价算涨跌幅，成交量统一成股。"""
    start_iso, end_iso = daterange_for_baostock(start, end)
    buf_iso = (dt.date.fromisoformat(start_iso) - dt.timedelta(days=40)).isoformat()
    limiter.wait()
    params = {"param": f"sh{code},day,{buf_iso},{end_iso},640,qfq"}
    last_err: Exception | None = None
    for attempt in range(retries + 1):
        try:
            js = http_json(
                TX_URL, params,
                {"Referer": "https://gu.qq.com/"},
                retries=1,
            )
            break
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            time.sleep(1.5 * (2 ** attempt))
    else:
        raise RuntimeError(f"{code}: {last_err}")

    node = (js.get("data") or {}).get(f"sh{code}") or {}
    rows = node.get("qfqday") or node.get("day") or []
    if not rows:
        return pd.DataFrame(columns=["date", "pct_chg", "volume"])
    if len(rows) >= 640 and str(rows[0][0]) > buf_iso:
        raise RuntimeError("tencent 单次最多约 640 根 K 线，请缩短 --start/--end 区间")

    df = pd.DataFrame([r[:6] for r in rows], columns=["date", "open", "close", "high", "low", "volume"])
    df["close"] = pd.to_numeric(df["close"], errors="coerce")
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce")
    df["pct_chg"] = df["close"].pct_change() * 100
    # 腾讯主板成交量单位是“手”，科创板（688/689）是“股”；统一乘成“股”
    if code.startswith("60"):
        df["volume"] = df["volume"] * 100
    df = df[(df["date"] >= start_iso) & (df["date"] <= end_iso)]
    return df[["date", "pct_chg", "volume"]].dropna(subset=["date"])


def load_tx_history(code: str, cache_dir: str | Path, start: str, end: str,
                    limiter: RateLimiter) -> pd.DataFrame:
    cache = Path(cache_dir) / f"tx_{code}_{start}_{end}.csv"
    if cache.exists():
        try:
            df = pd.read_csv(cache, dtype={"date": str})
            if {"date", "pct_chg", "volume"}.issubset(df.columns):
                return df
        except Exception:  # noqa: BLE001
            pass
    df = fetch_tx_history(code, start, end, limiter)
    if not df.empty:
        cache.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(cache, index=False)
    return df


def fetch_sina_history(code: str, limiter: RateLimiter, retries: int = 4) -> pd.DataFrame:
    """新浪最近 500 根日线 + 前复权因子；成交量单位是股。"""
    limiter.wait()
    raw = http_text(
        SINA_KLINE_URL,
        {"symbol": f"sh{code}", "scale": "240", "ma": "no", "datalen": "500"},
        {"Referer": "https://finance.sina.com.cn/"},
        retries=retries,
    )
    rows = json.loads(raw) if raw else None
    if not rows:
        return pd.DataFrame(columns=["date", "pct_chg", "volume"])
    df = pd.DataFrame(rows)
    if not {"day", "close", "volume"}.issubset(df.columns):
        return pd.DataFrame(columns=["date", "pct_chg", "volume"])
    df = df[["day", "close", "volume"]].rename(columns={"day": "date"})
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    df["close"] = pd.to_numeric(df["close"], errors="coerce")
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce")
    df = df.dropna(subset=["date", "close"]).sort_values("date")

    factors = pd.DataFrame()
    try:
        txt = http_text(
            SINA_QFQ_URL.format(code=code),
            None,
            {"Referer": "https://finance.sina.com.cn/"},
            retries=2,
        )
        js = json.loads(txt[txt.find("{") : txt.rfind("}") + 1])
        factors = pd.DataFrame(js.get("data") or [])
        if not factors.empty:
            factors = factors.rename(columns={"d": "date", "f": "factor"})
            factors["date"] = pd.to_datetime(factors["date"], errors="coerce")
            factors["factor"] = pd.to_numeric(factors["factor"], errors="coerce")
            factors = factors.dropna().sort_values("date")
    except Exception:  # noqa: BLE001 - 没有复权因子就退回不复权
        factors = pd.DataFrame()

    if factors.empty:
        df["factor"] = 1.0
    else:
        df = pd.merge_asof(df, factors, on="date", direction="backward")
        df["factor"] = df["factor"].bfill().fillna(1.0)
    # 新浪前复权：前复权价 = 不复权价 / 因子
    df["adj_close"] = df["close"] / df["factor"]
    df["pct_chg"] = df["adj_close"].pct_change() * 100
    out = df[["date", "pct_chg", "volume"]].copy()
    out["date"] = out["date"].dt.strftime("%Y-%m-%d")
    return out


def load_sina_history(code: str, cache_dir: str | Path, end: str,
                      limiter: RateLimiter) -> pd.DataFrame:
    cache = Path(cache_dir) / f"sina_{code}_{end}.csv"
    if cache.exists():
        try:
            df = pd.read_csv(cache, dtype={"date": str})
            if {"date", "pct_chg", "volume"}.issubset(df.columns):
                return df
        except Exception:  # noqa: BLE001
            pass
    df = fetch_sina_history(code, limiter)
    if not df.empty:
        cache.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(cache, index=False)
    return df


def safe_div(a: pd.Series, b: pd.Series) -> pd.Series:
    """除数为 0 时返回 NaN，避免 pandas 3 在 object 列上抛 ZeroDivisionError。"""
    a = pd.to_numeric(a, errors="coerce").astype("float64")
    b = pd.to_numeric(b, errors="coerce").astype("float64")
    return a / b.where(b != 0)


def breadth_frame(df: pd.DataFrame) -> pd.DataFrame:
    """把单只股票日线变成按日汇总到全局的中间表。"""
    df = df.copy()
    df["pct_chg"] = pd.to_numeric(df["pct_chg"], errors="coerce")
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce")
    # 停牌/无成交不计入有效交易；无涨跌幅的也不计入
    df = df[(df["volume"] > 0) & df["pct_chg"].notna()]
    if df.empty:
        return pd.DataFrame(columns=["up", "down", "flat", "up_vol", "down_vol", "flat_vol"])
    up = df["pct_chg"] > 0
    down = df["pct_chg"] < 0
    flat = df["pct_chg"] == 0
    out = pd.DataFrame(
        {
            "date": df["date"],
            "up": up.astype("int8"),
            "down": down.astype("int8"),
            "flat": flat.astype("int8"),
            "up_vol": df["volume"].where(up, 0.0),
            "down_vol": df["volume"].where(down, 0.0),
            "flat_vol": df["volume"].where(flat, 0.0),
        }
    )
    return out.groupby("date", as_index=False).sum(numeric_only=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="计算上证 A 股阿姆士(ARMS/TRIN)指标")
    parser.add_argument("--source", choices=["eastmoney", "baostock", "tencent", "sina"], default="eastmoney",
                        help="数据源；eastmoney=东财(快但会限流)，baostock=baostock(稳但慢，需 pip install baostock)，tencent=腾讯(适合近几年)，sina=新浪(最近500根，适合近几年)")
    parser.add_argument("--universe", choices=["sse_a", "sse_a_star"], default="sse_a",
                        help="sse_a=上证A股(主板, 60xxxx)；sse_a_star=上证A股+科创板(60/68xxxx)")
    parser.add_argument("--start", default="19900101", help="起始日期 YYYYMMDD")
    parser.add_argument("--end", default=time.strftime("%Y%m%d"), help="结束日期 YYYYMMDD")
    parser.add_argument("--window", type=int, default=21, help="MAARMS/MAADL/MAADR 的 N 日窗口")
    parser.add_argument("--out", default="sse_arms.csv", help="输出 CSV")
    parser.add_argument("--cache-dir", default="arms_cache", help="个股日线缓存目录")
    parser.add_argument("--no-delisted", action="store_true", help="不纳入已退市股票（做历史回测不推荐）")
    parser.add_argument("--sleep", type=float, default=0.2, help="eastmoney/tencent 每次请求的最小间隔（秒）")
    parser.add_argument("--relogin-every", type=int, default=100,
                        help="baostock 每处理多少只重新登录一次（0=不重登）；服务器会断开长会话")
    parser.add_argument("--workers", type=int, default=1,
                        help="并发抓取线程数；baostock 不支持并发，仍为串行")
    parser.add_argument("--limit", type=int, default=0, help="只处理前 N 只（调试用，0=全部）")
    args = parser.parse_args()

    include_star = args.universe == "sse_a_star"
    bs = None
    try:
        if args.source == "baostock":
            try:
                import baostock as bs
            except ImportError as exc:
                raise SystemExit("需要先安装: python -m pip install baostock") from exc
            login = bs.login()
            if login.error_code != "0":
                raise SystemExit(f"baostock 登录失败: {login.error_msg}")
            secs = load_universe_baostock(bs, include_star, not args.no_delisted)
        else:
            secs = load_universe_sse(include_star, not args.no_delisted)

        if args.limit:
            secs = secs[: args.limit]
        if not secs:
            raise SystemExit("没有找到股票列表")
        print(f"数据源: {args.source}；股票池: {len(secs)} 只；区间 {args.start} ~ {args.end}；窗口 {args.window}")

        limiter = RateLimiter(args.sleep)
        pieces: list[pd.DataFrame] = []
        failed: list[str] = []
        if args.workers > 1 and args.source != "baostock":
            def fetch_one(sec: Security):
                try:
                    if args.source == "tencent":
                        hist = load_tx_history(sec.code, args.cache_dir, args.start, args.end, limiter)
                    elif args.source == "sina":
                        hist = load_sina_history(sec.code, args.cache_dir, args.end, limiter)
                    else:
                        hist = load_em_history(sec.code, args.cache_dir, limiter)
                    return sec, hist, None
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
        else:
            for i, sec in enumerate(secs, 1):
                if (args.source == "baostock" and args.relogin_every and i > 1
                        and (i - 1) % args.relogin_every == 0):
                    try:
                        bs.logout()
                    except Exception:  # noqa: BLE001
                        pass
                    login = bs.login()
                    if login.error_code != "0":
                        raise SystemExit(f"baostock 重新登录失败: {login.error_msg}")

                hist = None
                err: Exception | None = None
                try:
                    if args.source == "baostock":
                        hist = load_bs_history(bs, sec.code, args.cache_dir, args.start, args.end)
                    elif args.source == "tencent":
                        hist = load_tx_history(sec.code, args.cache_dir, args.start, args.end, limiter)
                    elif args.source == "sina":
                        hist = load_sina_history(sec.code, args.cache_dir, args.end, limiter)
                    else:
                        hist = load_em_history(sec.code, args.cache_dir, limiter)
                except Exception as exc:  # noqa: BLE001
                    err = exc

                if hist is None and args.source == "baostock":
                    # 服务器长会话会断开；重登后再试一次
                    try:
                        bs.logout()
                    except Exception:  # noqa: BLE001
                        pass
                    login = bs.login()
                    if login.error_code == "0":
                        try:
                            hist = load_bs_history(bs, sec.code, args.cache_dir, args.start, args.end)
                            err = None
                        except Exception as exc:  # noqa: BLE001
                            err = exc
                    else:
                        err = RuntimeError(f"baostock 重登失败: {login.error_msg}")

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
                    if i % 500 == 0 and pieces:
                        # 定期合并，避免中间表无限增长
                        merged = pd.concat(pieces, ignore_index=True).groupby("date", as_index=False).sum(numeric_only=True)
                        pieces = [merged]

        if not pieces:
            raise SystemExit("没有拿到任何行情数据")

        daily = pd.concat(pieces, ignore_index=True).groupby("date", as_index=False).sum(numeric_only=True)
        daily["market"] = args.universe
        daily["volume_unit"] = "share"
        daily = daily.rename(
            columns={
                "up": "up_count", "down": "down_count", "flat": "flat_count",
                "up_vol": "up_volume", "down_vol": "down_volume", "flat_vol": "flat_volume",
            }
        )
        daily["total_count"] = daily["up_count"] + daily["down_count"] + daily["flat_count"]
        daily["adl"] = daily["up_count"] - daily["down_count"]
        daily["adr"] = safe_div(daily["up_count"], daily["down_count"])
        # 经典 ARMS/TRIN：家数比 ÷ 成交量比；两者同单位，无量纲
        volume_ratio = safe_div(daily["up_volume"], daily["down_volume"])
        daily["arms"] = safe_div(daily["adr"], volume_ratio)
        daily["ma_adl"] = daily["adl"].rolling(args.window, min_periods=args.window).mean()
        daily["ma_adr"] = daily["adr"].rolling(args.window, min_periods=args.window).mean()
        daily["ma_arms"] = daily["arms"].rolling(args.window, min_periods=args.window).mean()

        daily["date"] = pd.to_datetime(daily["date"]).dt.strftime("%Y%m%d")
        daily = daily[(daily["date"] >= args.start) & (daily["date"] <= args.end)]
        keep = [
            "date", "market", "volume_unit", "up_count", "down_count", "flat_count",
            "total_count", "up_volume", "down_volume", "flat_volume", "adl", "adr",
            "arms", "ma_adl", "ma_adr", "ma_arms",
        ]
        daily = daily[keep].sort_values("date").reset_index(drop=True)
        daily.to_csv(args.out, index=False, encoding="utf-8-sig")
        print(f"完成: {len(daily)} 个交易日 -> {args.out}")
        if failed:
            print(f"失败 {len(failed)} 只（可重跑，已缓存的不会重复下载）: {failed[:20]}")
    finally:
        if bs is not None:
            bs.logout()


if __name__ == "__main__":
    main()
