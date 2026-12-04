#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""測試 TWSE 指數 API 的 ex_ch 格式"""

import requests
import json

session = requests.Session()
session.headers.update({
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
    'Accept': 'text/csv,application/csv,text/plain,*/*',
    'Referer': 'https://www.twse.com.tw/',
})

for ex_ch in ['tse_TWII.tw', 'tse_TWII', 'TWII.tw', 'TWII', 'tse_TWOII.tw', 'tse_TWOII', 'TWOII.tw', 'TWOII']:
    try:
        resp = session.get(
            'https://mis.twse.com.tw/stock/api/getStockInfo.jsp',
            params={'ex_ch': ex_ch},
            timeout=10,
        )
        print(f'ex_ch={ex_ch}: status={resp.status_code}, len={len(resp.text)}')
        if resp.text.strip():
            data = resp.json()
            msg_array = data.get('msgArray', [])
            if msg_array:
                item = msg_array[0]
                print(f'  code={item.get("c")}, name={item.get("n")}, z={item.get("z")}, y={item.get("y")}')
            else:
                print(f'  msgArray empty')
        else:
            print(f'  empty response')
    except Exception as e:
        print(f'ex_ch={ex_ch}: error={e}')
    print()
