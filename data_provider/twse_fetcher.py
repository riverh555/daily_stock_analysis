# -*- coding: utf-8 -*-
"""
===================================
TWSEFetcher - 台灣證交所數據源 (Priority 2 for TW)
===================================

数据来源：台灣證券交易所 (TWSE) 與 財團法人中華民國證券櫃檯買賣中心 (TPEx/TAIFEX)
特点：台灣本地官方数据源，无需 API Key、无配额限制
适用市场：台股 (TWSE 上市 .TW / TPEx 上柜 .TWO)

关键策略：
1. 使用 requests 直接调用 TWSE / TPEx 公开 API，无需第三方 SDK
2. 支援日线 K 线获取与保存
3. 支援即时行情获取
4. 失败后抛出 DataFetchError，由 DataFetcherManager 自动切换到下一数据源 (YfinanceFetcher)
"""

import csv
import io
import logging
import re
import time
from datetime import datetime, timedelta
from typing import Optional, List, Dict, Any, Tuple

import pandas as pd
import requests
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
    before_sleep_log,
)

from .base import (
    BaseFetcher,
    DataFetchError,
    STANDARD_COLUMNS,
    normalize_stock_code,
    _is_tw_market,
)
from .realtime_types import UnifiedRealtimeQuote, RealtimeSource

logger = logging.getLogger(__name__)

# TWSE 日线 CSV 接口：后交易日个股日线行情
_TWSE_DAILY_CSV_URL = (
    "https://www.twse.com.tw/rwd/zh/afterTrading/STOCK_DAY_ALL"
)

# TPEx 日线接口：櫃檯買賣中心个股日线
_TPEX_DAILY_URL = "https://www.tpex.org.tw/web/stock/stock_info_daily.php"

# TWSE 即时行情接口
_TWSE_QUOTE_URL = "https://mis.twse.com.tw/stock/api/getStockInfo.jsp"

# 请求头，模拟浏览器访问，降低被拦截概率
_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/csv,application/csv,text/plain,*/*",
    "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
    "Referer": "https://www.twse.com.tw/",
}


class TWSEFetcher(BaseFetcher):
    """
    台灣證交所 (TWSE) 與櫃買中心 (TPEx) 數據源實現

    優先級：2（台股專用，優於 YFinance）
    數據來源：台灣證券交易所 / 櫃檯買賣中心公開 API

    關鍵策略：
    - 使用 requests 直接呼叫 TWSE / TPEx 公開 API，無需第三方 SDK
    - 支援 TWSE 上市 (.TW) 與 TPEx 上櫃 (.TWO)
    - 日線數據與即時行情皆透過官方介面取得
    - 失敗時拋出 DataFetchError，讓 DataFetcherManager 切換到下一個數據源
    """

    name = "TWSEFetcher"
    priority = int(__import__("os").getenv("TWSE_PRIORITY", "2"))

    def __init__(self):
        """初始化 TWSEFetcher"""
        self._session = requests.Session()
        self._session.headers.update(_HEADERS)
        self._stock_name_cache: Dict[str, str] = {}

    # ------------------------------------------------------------------
    # 代碼轉換
    # ------------------------------------------------------------------
    @staticmethod
    def _to_twse_code(stock_code: str) -> str:
        """
        將 5471.TW / 5471.TWO 轉換為 TWSE/TPEx 所需的純代碼。
        """
        code = normalize_stock_code(stock_code)
        # 去除 .TW / .TWO 後綴，保留純數字
        return code

    @staticmethod
    def _market_suffix(code: str) -> str:
        """
        根據代碼首碼判斷是 TWSE (.TW) 還是 TPEx (.TWO)。
        TWSE 上市代碼通常為 4-5 位數字；TPEx 上櫃也為 4-5 位數字，
        但我們嘗試 TWSE 優先，失敗再試 TPEx。
        """
        return "tse"

    # ------------------------------------------------------------------
    # 日線數據
    # ------------------------------------------------------------------
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        retry=retry_if_exception_type((ConnectionError, TimeoutError)),
        before_sleep=before_sleep_log(logger, logging.WARNING),
    )
    def _fetch_raw_data(
        self, stock_code: str, start_date: str, end_date: str
    ) -> pd.DataFrame:
        """
        從 TWSE/TPEx 獲取原始日線數據。

        Args:
            stock_code: 原始代碼，如 '5471.TW'
            start_date: 開始日期 'YYYY-MM-DD'
            end_date: 結束日期 'YYYY-MM-DD'

        Returns:
            標準化前的原始 DataFrame
        """
        pure_code = self._to_twse_code(stock_code)

        # 優先嘗試 TWSE 上市
        df = self._fetch_twse_daily(pure_code, start_date, end_date)
        if df is not None and not df.empty:
            return df

        # 嘗試 TPEx 上櫃
        df = self._fetch_tpex_daily(pure_code, start_date, end_date)
        if df is not None and not df.empty:
            return df

        raise DataFetchError(
            f"TWSEFetcher 無法從 TWSE/TPEx 獲取 {stock_code} 的日線數據"
        )

    def _fetch_twse_daily(
        self, code: str, start_date: str, end_date: str
    ) -> Optional[pd.DataFrame]:
        """
        從 TWSE 後交易日個股日線 CSV 介面獲取數據。
        """
        try:
            start_dt = datetime.strptime(start_date, "%Y-%m-%d")
            end_dt = datetime.strptime(end_date, "%Y-%m-%d")
        except ValueError:
            return None

        all_frames: List[pd.DataFrame] = []
        cur = start_dt
        while cur <= end_dt:
            date_str = cur.strftime("%Y%m%d")
            params = {
                "date": date_str,
                "stockNo": code,
                "response": "csv",
            }
            try:
                resp = self._session.get(
                    _TWSE_DAILY_CSV_URL,
                    params=params,
                    timeout=15,
                )
                if resp.status_code != 200 or not resp.text.strip():
                    cur += timedelta(days=1)
                    continue

                # TWSE 回傳可能含有標題行與資料行，使用 pandas 解析 CSV
                text = resp.text.strip()
                if not text or "日期" not in text.splitlines()[0]:
                    cur += timedelta(days=1)
                    continue

                df_day = pd.read_csv(io.StringIO(text))
                if df_day.empty:
                    cur += timedelta(days=1)
                    continue

                all_frames.append(df_day)
            except Exception as exc:
                logger.debug(
                    "TWSEFetcher TWSE 日線請求失敗 %s %s: %s",
                    code, date_str, exc,
                )
            cur += timedelta(days=1)
            time.sleep(0.2)  # 避免過於頻繁請求

        if not all_frames:
            return None

        df = pd.concat(all_frames, ignore_index=True)
        return self._normalize_twse_df(df, code)

    def _fetch_tpex_daily(
        self, code: str, end_date: str
    ) -> Optional[pd.DataFrame]:
        """
        從 TPEx 櫃買中心個股日線介面獲取數據（單日或最近資料）。
        TPEx 介面較簡單，這裡僅嘗試最近一個交易日作為兜底。
        """
        try:
            params = {"code": code}
            resp = self._session.get(
                _TPEX_DAILY_URL,
                params=params,
                timeout=15,
            )
            if resp.status_code != 200 or not resp.text.strip():
                return None

            text = resp.text.strip()
            if not text or "日期" not in text.splitlines()[0]:
                return None

            df = pd.read_csv(io.StringIO(text))
            if df.empty:
                return None

            return self._normalize_tpex_df(df, code)
        except Exception as exc:
            logger.debug(
                "TWSEFetcher TPEx 日線請求失敗 %s: %s", code, exc
            )
            return None

    @staticmethod
    def _normalize_twse_df(df: pd.DataFrame, code: str) -> pd.DataFrame:
        """
        將 TWSE CSV 欄位標準化。
        TWSE 欄位通常為：日期,成交股數,成交金額,開盤價,最高價,最低價,收盤價,漲跌價差,成交筆數
        """
        df = df.copy()

        # 欄位名稱對應（TWSE 使用繁體中文）
        col_map = {}
        for col in df.columns:
            c = str(col).strip()
            if c == "日期":
                col_map[col] = "date"
            elif c == "開盤價":
                col_map[col] = "open"
            elif c == "最高價":
                col_map[col] = "high"
            elif c == "最低價":
                col_map[col] = "low"
            elif c == "收盤價":
                col_map[col] = "close"
            elif c == "成交股數":
                col_map[col] = "volume"
            elif c == "成交金額":
                col_map[col] = "amount"

        df = df.rename(columns=col_map)

        # 補充缺欄
        for col in ("open", "high", "low", "close", "volume", "amount"):
            if col not in df.columns:
                df[col] = None

        # pct_chg：漲跌價差 / 昨收（這裡沒有昨收，用收盤價變動估算，先設為 None）
        df["pct_chg"] = None

        # 日期格式轉換：TWSE 回傳為 '113/01/01' (民國)，轉為 '2024-01-01'
        if "date" in df.columns:
            df["date"] = df["date"].apply(_twse_date_to_iso)

        df = df.dropna(subset=["date", "close"])
        df["code"] = code

        keep_cols = ["code"] + [c for c in STANDARD_COLUMNS if c in df.columns]
        df = df[keep_cols]
        df = df.sort_values("date").reset_index(drop=True)

        # 數值轉換
        numeric_cols = ["open", "high", "low", "close", "volume", "amount"]
        for col in numeric_cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        return df

    @staticmethod
    def _normalize_tpex_df(df: pd.DataFrame, code: str) -> pd.DataFrame:
        """
        將 TPEx 欄位標準化（欄位名稱與 TWSE 類似）。
        """
        return TWSEFetcher._normalize_twse_df(df, code)

    # ------------------------------------------------------------------
    # 股票名稱
    # ------------------------------------------------------------------
    def get_stock_name(self, stock_code: str) -> Optional[str]:
        """
        獲取台股名稱。先查快取，再嘗試從 TWSE 即時介面取得。
        """
        if stock_code in self._stock_name_cache:
            return self._stock_name_cache[stock_code]

        pure_code = self._to_twse_code(stock_code)

        # 嘗試從即時行情介面取得名稱
        try:
            quote = self.get_realtime_quote(stock_code)
            if quote and quote.name:
                self._stock_name_cache[stock_code] = quote.name
                return quote.name
        except Exception:
            pass

        return None

    # ------------------------------------------------------------------
    # 指數行情 (TWII / TWOII)
    # ------------------------------------------------------------------
    def get_main_indices(self, region: str = "cn") -> Optional[List[Dict[str, Any]]]:
        """
        從 TWSE 即時行情介面獲取台灣主要指數行情。

        支援：
        - TWII (^TWII, 台灣加權指數)
        - TWOII (^TWOII, 台灣櫃買指數)

        Args:
            region: 市場區域，只有 "tw" 會處理，其他回傳 None

        Returns:
            指數行情列表，失敗回傳 None
        """
        if region != "tw":
            return None

        tw_indices = {
            "TWII": ("tse_TWII.tw", "台灣加權指數"),
            "TWOII": ("tse_TWOII.tw", "台灣櫃買指數"),
        }

        results: List[Dict[str, Any]] = []
        for code, (ex_ch, name) in tw_indices.items():
            try:
                resp = self._session.get(
                    _TWSE_QUOTE_URL,
                    params={"ex_ch": ex_ch},
                    timeout=15,
                )
                if resp.status_code != 200:
                    logger.warning(
                        "[TWSEFetcher] 指數 %s 請求失敗: HTTP %s",
                        code, resp.status_code,
                    )
                    continue

                data = resp.json()
                msg_array = data.get("msgArray", [])
                if not msg_array:
                    logger.warning(
                        "[TWSEFetcher] 指數 %s 無回傳資料", code
                    )
                    continue

                item = msg_array[0]
                price = self._safe_float(item.get("z"))
                open_price = self._safe_float(item.get("o"))
                high = self._safe_float(item.get("h"))
                low = self._safe_float(item.get("l"))
                pre_close = self._safe_float(item.get("y"))
                volume = self._safe_int(item.get("tv")) or self._safe_int(item.get("v"))

                # 如果價格為 None，表示 TWSE 沒有有效即時數據，跳過該指數
                if price is None:
                    logger.warning(
                        "[TWSEFetcher] 指數 %s (%s) 價格為 None，跳過", code, name
                    )
                    continue

                change_amount = None
                change_pct = None
                if price is not None and pre_close is not None and pre_close > 0:
                    change_amount = price - pre_close
                    change_pct = (change_amount / pre_close) * 100

                results.append({
                    "code": code,
                    "name": name,
                    "current": price,
                    "change": change_amount,
                    "change_pct": round(change_pct, 2) if change_pct is not None else None,
                    "open": open_price,
                    "high": high,
                    "low": low,
                    "prev_close": pre_close,
                    "volume": volume,
                    "amount": None,
                    "amplitude": None,
                    "source": "TWSEFetcher",
                    "market": "tw",
                    "currency": "TWD",
                })

                logger.info(
                    "[TWSEFetcher] 獲取指數 %s (%s) 成功: 價=%s", code, name, price
                )

            except Exception as exc:
                logger.warning(
                    "[TWSEFetcher] 獲取指數 %s 失敗: %s", code, exc
                )
                continue

        if results:
            logger.info(
                "[TWSEFetcher] 成功獲取 %d 個台灣指數行情", len(results)
            )
            return results

        return None

    # ------------------------------------------------------------------
    # 即時行情
    # ------------------------------------------------------------------
    def get_realtime_quote(
        self, stock_code: str
    ) -> Optional[UnifiedRealtimeQuote]:
        """
        從 TWSE 即時行情介面獲取台股即時報價。

        Args:
            stock_code: 原始代碼，如 '5471.TW'

        Returns:
            UnifiedRealtimeQuote，失敗回傳 None
        """
        pure_code = self._to_twse_code(stock_code)
        ex_ch = f"tse_{pure_code}.tw"

        try:
            resp = self._session.get(
                _TWSE_QUOTE_URL,
                params={"ex_ch": ex_ch},
                timeout=15,
            )
            if resp.status_code != 200:
                return None

            data = resp.json()
            msg_array = data.get("msgArray", [])
            if not msg_array:
                return None

            item = msg_array[0]
            # TWSE 欄位：c (代碼), n (名稱), z (最價), tv (成交量), v (累積成交量),
            # o (開), h (高), l (低), y (昨收), etc.
            price = self._safe_float(item.get("z"))
            open_price = self._safe_float(item.get("o"))
            high = self._safe_float(item.get("h"))
            low = self._safe_float(item.get("l"))
            pre_close = self._safe_float(item.get("y"))
            volume = self._safe_int(item.get("tv")) or self._safe_int(item.get("v"))

            name = item.get("n", "") or ""

            # 如果價格為 None，表示 TWSE 沒有有效即時數據（非交易時間或 API 問題）
            # 返回 None 讓 DataFetcherManager 繼續 fallback 到下一個數據源（YFinance）
            if price is None:
                logger.warning(
                    "[TWSEFetcher] %s 即時行情價格為 None，將 fallback 到下一個數據源",
                    stock_code,
                )
                return None

            change_amount = None
            change_pct = None
            if price is not None and pre_close is not None and pre_close > 0:
                change_amount = price - pre_close
                change_pct = (change_amount / pre_close) * 100

            quote = UnifiedRealtimeQuote(
                code=stock_code,
                name=name,
                source=RealtimeSource.FALLBACK,
                market="tw",
                currency="TWD",
                data_quality="ok",
                price=price,
                change_pct=round(change_pct, 2) if change_pct is not None else None,
                change_amount=round(change_amount, 4) if change_amount is not None else None,
                volume=volume,
                amount=None,
                volume_ratio=None,
                turnover_rate=None,
                amplitude=None,
                open_price=open_price,
                high=high,
                low=low,
                pre_close=pre_close,
                pe_ratio=None,
                pb_ratio=None,
                total_mv=None,
                circ_mv=None,
            )

            # 快取名稱
            if name:
                self._stock_name_cache[stock_code] = name

            logger.info(
                "[TWSEFetcher] 獲取即時行情成功: %s 價=%s", stock_code, price
            )
            return quote

        except Exception as exc:
            logger.warning(
                "[TWSEFetcher] 即時行情請求失敗 %s: %s", stock_code, exc
            )
            return None

    # ------------------------------------------------------------------
    # 工具
    # ------------------------------------------------------------------
    @staticmethod
    def _safe_float(val: Any, default: Optional[float] = None) -> Optional[float]:
        try:
            if val is None or val == "" or val == "-":
                return default
            return float(val)
        except (ValueError, TypeError):
            return default

    @staticmethod
    def _safe_int(val: Any, default: Optional[int] = None) -> Optional[int]:
        try:
            if val is None or val == "" or val == "-":
                return default
            return int(float(val))
        except (ValueError, TypeError):
            return default

    # ------------------------------------------------------------------
    # BaseFetcher 抽象方法實作
    # ------------------------------------------------------------------
    def get_daily_data(
        self,
        stock_code: str,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        days: int = 30,
    ) -> pd.DataFrame:
        """
        統一日線入口（符合 BaseFetcher 契約）。
        """
        if end_date is None:
            end_date = datetime.now().strftime("%Y-%m-%d")
        if start_date is None:
            start_dt = datetime.strptime(end_date, "%Y-%m-%d") - timedelta(days=days * 2)
            start_date = start_dt.strftime("%Y-%m-%d")

        raw_df = self._fetch_raw_data(stock_code, start_date, end_date)
        if raw_df is None or raw_df.empty:
            raise DataFetchError(
                f"[TWSEFetcher] 未獲取到 {stock_code} 的數據"
            )

        # 標準化欄位（_normalize_twse_df 已完成大部分，這裡再確保 STANDARD_COLUMNS 完整）
        df = raw_df.copy()
        for col in STANDARD_COLUMNS:
            if col not in df.columns:
                df[col] = None

        keep_cols = ["code"] + STANDARD_COLUMNS
        existing_cols = [c for c in keep_cols if c in df.columns]
        df = df[existing_cols]
        return df

    def _normalize_data(self, df: pd.DataFrame, stock_code: str) -> pd.DataFrame:
        """BaseFetcher 需要；日線已在 get_daily_data 中標準化，這裡直接回傳。"""
        return df


def _twse_date_to_iso(date_str: str) -> Optional[str]:
    """
    將 TWSE 回傳的民國日期 '113/01/01' 轉換為 ISO '2024-01-01'。
    若已是西元格式則直接回傳。
    """
    if not date_str or "/" not in str(date_str):
        return str(date_str) if date_str else None

    parts = str(date_str).split("/")
    if len(parts) != 3:
        return None

    try:
        year = int(parts[0])
        month = int(parts[1])
        day = int(parts[2])
    except ValueError:
        return None

    # 民國年份轉西元（>= 1000 視為已是西元）
    if year < 1000:
        year += 1911

    return f"{year:04d}-{month:02d}-{day:02d}"
