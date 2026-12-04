/**
 * Stock name truncation configuration
 * English characters: 15 chars max
 * Chinese characters: 8 chars max
 * Mixed (Chinese + English): 10 chars max
 */
export const STOCK_NAME_MAX_LENGTH = {
  ENGLISH: 15,
  CHINESE: 8,
  MIXED: 10,
} as const;

/**
 * Get max allowed length for a stock name based on character type
 * - Pure English: 15 chars
 * - Pure Chinese: 8 chars
 * - Mixed: 10 chars
 */
function getMaxLength(name: string): number {
  const isChinese = /[\u4e00-\u9fa5]/.test(name);
  const isMixed = isChinese && /[a-zA-Z]/.test(name);
  if (isMixed) return STOCK_NAME_MAX_LENGTH.MIXED;
  if (isChinese) return STOCK_NAME_MAX_LENGTH.CHINESE;
  return STOCK_NAME_MAX_LENGTH.ENGLISH;
}

/**
 * Truncate stock name based on character type
 * - Pure English: max 15 characters
 * - Pure Chinese: max 8 characters
 * - Mixed: max 10 characters
 */
export function truncateStockName(name: string): string {
  if (!name) return name;
  const maxLen = getMaxLength(name);
  if (name.length <= maxLen) return name;
  return name.slice(0, maxLen) + '.';
}

/**
 * Check if stock name will be truncated
 */
export function isStockNameTruncated(name: string): boolean {
  if (!name) return false;
  return name.length > getMaxLength(name);
}

/**
 * Taiwan stock (TWSE/TPEx) Chinese name map.
 * Backend data sources (YFinance/TWSE) sometimes return English names for TW stocks.
 * This map provides Chinese display names so the Web UI can show Chinese names for Taiwan stocks.
 * Keys are normalized stock codes (e.g. "2330.TW"), values are Chinese names.
 */
export const TW_STOCK_NAME_MAP: Record<string, string> = {
  '2330.TW': '台積電',
  '2317.TW': '鴻海',
  '2454.TW': '聯發科',
  '2303.TW': '聯電',
  '2308.TW': '台達電',
  '2371.TW': '大立光',
  '2002.TW': '中鋼',
  '1301.TW': '台塑',
  '1303.TW': '南亞塑',
  '2006.TW': '國泰金控',
  '2881.TW': '富邦金控',
  '2882.TW': '國泰金控',
  '2884.TW': '土地銀行',
  '2886.TW': '兆豐國銀',
  '2890.TW': '國泰金控',
  '2885.TW': '玉山金控',
  '2891.TW': '中信金控',
  '2888.TW': '新光金控',
  '2892.TW': '第一金控',
  '5880.TW': '台新金控',
  '2887.TW': 'TS金控',
  '3711.TW': '日盛金控',
  '1515.TW': '緯穎',
  '6770.TW': '環矽',
  '2031.TW': '光亨',
  '5471.TW': '矽力',
  '2365.TW': '凱基電訊',
  '3037.TW': '奇鋐',
  '5269.TW': '業達',
  '3050.TW': '大豐',
  '2376.TW': '技嘉',
  '3014.TW': '旺宏微',
  '8046.TW': '南亞電路',
  '3596.TW': '兆碩',
  '2474.TW': '巧達',
  '6411.TW': '晶焱',
  '5443.TW': '均豪',
  '8255.TW': '朋程',
  '3552.TW': '同致',
  '2337.TW': '旺宏',
  '5483.TW': '中美晶',
  '3540.TW': '曜越',
  '3483.TW': '力致',
  '3189.TW': '矽統',
  '3406.TW': '耀創',
};

/**
 * Look up Chinese name for a Taiwan stock code.
 * Returns the Chinese name if found, otherwise null.
 */
export function getTwStockName(stockCode: string): string | null {
  const normalized = stockCode.trim().toUpperCase();
  return TW_STOCK_NAME_MAP[normalized] ?? null;
}

/**
 * Resolve display stock name: prefer Chinese name for TW stocks if the current name
 * is English (no CJK characters), otherwise return the current name as-is.
 */
export function resolveStockDisplayName(
  stockCode: string,
  stockName: string | null | undefined,
): string {
  if (!stockCode) return stockName || '';
  const normalized = stockCode.trim().toUpperCase();
  const isTwStock = normalized.endsWith('.TW') || normalized.endsWith('.TWO');
  const hasChinese = /[\u4e00-\u9fa5]/.test(stockName || '');

  if (isTwStock && !hasChinese) {
    const twName = getTwStockName(normalized);
    if (twName) return twName;
  }
  return stockName || stockCode || '';
}
