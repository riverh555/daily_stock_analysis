#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
===================================
數據來源完整性驗證腳本
===================================

驗證項目：
1. 所有數據源初始化狀態
2. 台股市場數據源路由正確性
3. 台股日線數據抓取（TWSEFetcher / YfinanceFetcher）
4. 台股指數數據抓取（TWII / TWOII）
5. 台股即時行情抓取
6. 數據源 fallback 鏈條完整性

使用方式：
    python scripts/verify_data_sources.py
"""

from __future__ import annotations

import logging
import sys
import time
from datetime import datetime, timedelta
from typing import Any, Dict, List

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s: %(message)s",
)

logger = logging.getLogger("verify_data_sources")


def verify_data_source_initialization() -> Dict[str, Any]:
    """驗證 1：數據源初始化狀態"""
    print("\n" + "=" * 60)
    print("驗證 1：數據源初始化狀態")
    print("=" * 60)

    from data_provider.base import DataFetcherManager

    manager = DataFetcherManager()
    fetchers = manager._get_fetchers_snapshot()

    results: Dict[str, Any] = {
        "total_fetchers": len(fetchers),
        "fetchers": [],
        "all_ok": True,
    }

    for fetcher in fetchers:
        info = {
            "name": fetcher.name,
            "priority": getattr(fetcher, "priority", None),
            "has_daily_data": hasattr(fetcher, "get_daily_data"),
            "has_realtime_quote": hasattr(fetcher, "get_realtime_quote"),
            "has_main_indices": hasattr(fetcher, "get_main_indices"),
            "initialized": True,
        }
        results["fetchers"].append(info)
        print(
            f"  [{info['name']:20s}] P={info['priority']!s:>3} "
            f"daily={info['has_daily_data']} "
            f"realtime={info['has_realtime_quote']} "
            f"indices={info['has_main_indices']}"
        )

    # 檢查關鍵數據源
    names = {f.name for f in fetchers}
    required = ["TWSEFetcher", "YfinanceFetcher", "AkshareFetcher", "EfinanceFetcher"]
    for name in required:
        if name not in names:
            results["all_ok"] = False
            logger.error("缺少關鍵數據源: %s", name)

    print(f"\n總計 {results['total_fetchers']} 個數據源，全部初始化: {results['all_ok']}")
    return results


def verify_tw_market_routing() -> Dict[str, Any]:
    """驗證 2：台股市場數據源路由正確性"""
    print("\n" + "=" * 60)
    print("驗證 2：台股市場數據源路由正確性")
    print("=" * 60)

    from data_provider.base import DataFetcherManager

    manager = DataFetcherManager()
    fetchers = manager._get_fetchers_snapshot()

    # 模擬 _filter_daily_fetchers_for_market("tw")
    supported = manager._DAILY_MARKET_FETCHER_SUPPORT
    kept = []
    skipped = []
    for fetcher in fetchers:
        s = supported.get(fetcher.name)
        if s is not None and "tw" not in s:
            skipped.append(fetcher.name)
        else:
            kept.append(fetcher.name)

    results: Dict[str, Any] = {
        "kept": kept,
        "skipped": skipped,
        "twse_present": "TWSEFetcher" in kept,
        "yfinance_present": "YfinanceFetcher" in kept,
        "routing_ok": False,
    }

    print("支援 tw 市場的數據源:")
    for name in kept:
        print(f"  - {name}")
    print("被跳過的數據源:")
    for name in skipped:
        print(f"  - {name}")

    # 台股應該至少有 TWSEFetcher 和 YfinanceFetcher
    if results["twse_present"] and results["yfinance_present"]:
        results["routing_ok"] = True
        print("\n✓ 台股路由正確：TWSEFetcher (首選) + YfinanceFetcher (兜底)")
    else:
        print("\n✗ 台股路由不正確：缺少關鍵數據源")

    return results


def verify_tw_stock_daily_data() -> Dict[str, Any]:
    """驗證 3：台股日線數據抓取"""
    print("\n" + "=" * 60)
    print("驗證 3：台股日線數據抓取（2330.TW）")
    print("=" * 60)

    from data_provider.base import DataFetcherManager

    manager = DataFetcherManager()

    end_date = datetime.now().strftime("%Y-%m-%d")
    start_date = (datetime.now() - timedelta(days=10)).strftime("%Y-%m-%d")

    results: Dict[str, Any] = {
        "stock_code": "2330.TW",
        "start_date": start_date,
        "end_date": end_date,
        "success": False,
        "source": None,
        "rows": 0,
        "error": None,
    }

    try:
        df, source_name = manager.get_daily_data(
            stock_code="2330.TW",
            start_date=start_date,
            end_date=end_date,
            days=10,
        )
        if df is not None and not df.empty:
            results["success"] = True
            results["source"] = source_name
            results["rows"] = len(df)
            print(f"✓ 成功獲取 {len(df)} 筆日線數據，來源: {source_name}")
            print(f"  最新日期: {df['date'].iloc[-1] if 'date' in df.columns else 'N/A'}")
            print(f"  最新收盤: {df['close'].iloc[-1] if 'close' in df.columns else 'N/A'}")
        else:
            results["error"] = "返回空數據框架"
            print("✗ 返回空數據框架")
    except Exception as exc:
        results["error"] = str(exc)
        print(f"✗ 抓取失敗: {exc}")

    return results


def verify_tw_index_data() -> Dict[str, Any]:
    """驗證 4：台股指數數據抓取（TWII / TWOII）"""
    print("\n" + "=" * 60)
    print("驗證 4：台股指數數據抓取（TWII / TWOII）")
    print("=" * 60)

    from data_provider.base import DataFetcherManager

    manager = DataFetcherManager()

    results: Dict[str, Any] = {
        "indices": {},
        "all_ok": True,
    }

    for index_code in ["TWII", "TWOII"]:
        try:
            indices = manager.get_main_indices(region="tw")
            if indices:
                found = [i for i in indices if i.get("code") == index_code]
                if found:
                    idx = found[0]
                    results["indices"][index_code] = {
                        "name": idx.get("name"),
                        "current": idx.get("current"),
                        "change_pct": idx.get("change_pct"),
                        "source": idx.get("source"),
                    }
                    print(
                        f"✓ {index_code} ({idx.get('name')}): "
                        f"價格={idx.get('current')}, 漲跌幅={idx.get('change_pct')}%, "
                        f"來源={idx.get('source')}"
                    )
                else:
                    results["indices"][index_code] = None
                    results["all_ok"] = False
                    print(f"✗ {index_code}: 未在回傳結果中找到")
            else:
                results["indices"][index_code] = None
                results["all_ok"] = False
                print(f"✗ {index_code}: get_main_indices 返回空")
        except Exception as exc:
            results["indices"][index_code] = None
            results["all_ok"] = False
            print(f"✗ {index_code}: 抓取失敗 - {exc}")

    return results


def verify_tw_realtime_quote() -> Dict[str, Any]:
    """驗證 5：台股即時行情抓取"""
    print("\n" + "=" * 60)
    print("驗證 5：台股即時行情抓取（2330.TW）")
    print("=" * 60)

    from data_provider.base import DataFetcherManager

    manager = DataFetcherManager()

    results: Dict[str, Any] = {
        "stock_code": "2330.TW",
        "success": False,
        "source": None,
        "price": None,
        "name": None,
        "error": None,
    }

    try:
        quote = manager.get_realtime_quote("2330.TW")
        if quote is not None:
            results["success"] = True
            results["source"] = getattr(quote, "source", None)
            results["price"] = getattr(quote, "price", None)
            results["name"] = getattr(quote, "name", None)
            print(
                f"✓ 即時行情: {results['name']}({results['stock_code']}) "
                f"價格={results['price']}, 來源={results['source']}"
            )
        else:
            results["error"] = "返回 None"
            print("✗ 即時行情返回 None")
    except Exception as exc:
        results["error"] = str(exc)
        print(f"✗ 抓取失敗: {exc}")

    return results


def verify_fallback_chain() -> Dict[str, Any]:
    """驗證 6：數據源 fallback 鏈條完整性"""
    print("\n" + "=" * 60)
    print("驗證 6：數據源 fallback 鏈條完整性")
    print("=" * 60)

    from data_provider.base import DataFetcherManager

    manager = DataFetcherManager()

    # 檢查 _DAILY_MARKET_FETCHER_SUPPORT 對 tw 的覆蓋
    support = manager._DAILY_MARKET_FETCHER_SUPPORT
    tw_fetchers = [name for name, markets in support.items() if "tw" in markets]

    results: Dict[str, Any] = {
        "tw_supported_fetchers": tw_fetchers,
        "fallback_chain": ["TWSEFetcher", "YfinanceFetcher"],
        "chain_complete": "TWSEFetcher" in tw_fetchers and "YfinanceFetcher" in tw_fetchers,
    }

    print("支援 tw 市場的數據源:")
    for name in tw_fetchers:
        print(f"  - {name}")

    if results["chain_complete"]:
        print("\n✓ Fallback 鏈條完整：TWSEFetcher -> YfinanceFetcher")
    else:
        print("\n✗ Fallback 鏈條不完整")

    return results


def main() -> int:
    print("=" * 60)
    print("數據來源完整性驗證腳本")
    print(f"開始時間: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 60)

    all_results: Dict[str, Any] = {}

    # 驗證 1：初始化
    all_results["initialization"] = verify_data_source_initialization()

    # 驗證 2：路由
    all_results["routing"] = verify_tw_market_routing()

    # 驗證 3：日線數據
    all_results["daily_data"] = verify_tw_stock_daily_data()

    # 驗證 4：指數數據
    all_results["index_data"] = verify_tw_index_data()

    # 驗證 5：即時行情
    all_results["realtime_quote"] = verify_tw_realtime_quote()

    # 驗證 6：Fallback 鏈條
    all_results["fallback_chain"] = verify_fallback_chain()

    # 總結
    print("\n" + "=" * 60)
    print("驗證總結")
    print("=" * 60)

    checks = [
        ("數據源初始化", all_results["initialization"]["all_ok"]),
        ("台股路由正確", all_results["routing"]["routing_ok"]),
        ("Fallback 鏈條", all_results["fallback_chain"]["chain_complete"]),
        ("日線數據抓取", all_results["daily_data"]["success"]),
        ("指數數據抓取", all_results["index_data"]["all_ok"]),
        ("即時行情抓取", all_results["realtime_quote"]["success"]),
    ]

    passed = sum(1 for _, ok in checks if ok)
    total = len(checks)

    for name, ok in checks:
        status = "✓ PASS" if ok else "✗ FAIL"
        print(f"  {status}  {name}")

    print(f"\n結果: {passed}/{total} 項驗證通過")

    if passed == total:
        print("\n✓ 所有數據源驗證通過，資料來源完整")
        return 0
    else:
        print("\n✗ 部分驗證失敗，需要進一步修正")
        return 1


if __name__ == "__main__":
    sys.exit(main())
