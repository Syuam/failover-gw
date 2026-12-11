// 通用格式化与小工具函数

/** 把成功率统一换算成 0-100 的百分数。后端可能给 0-1 的小数也可能直接给百分数，这里做兼容。 */
export function normalizeRate(rate: number | null | undefined): number {
  if (rate == null || Number.isNaN(rate)) return 0;
  const pct = rate <= 1 ? rate * 100 : rate;
  return Math.max(0, Math.min(100, pct));
}

export function formatPercent(rate: number | null | undefined): string {
  return `${normalizeRate(rate).toFixed(1)}%`;
}

/** 成功率颜色分档：>95% 绿、80-95% 黄、<80% 红 */
export function rateClassName(rate: number | null | undefined): string {
  const pct = normalizeRate(rate);
  if (pct > 95) return 'rate-good';
  if (pct >= 80) return 'rate-warn';
  return 'rate-bad';
}

export interface ParsedHealth {
  state: 'ok' | 'cooling' | 'other';
  /** cooling 的截止时间（毫秒时间戳），解析不出时为 null */
  untilMs: number | null;
  raw: string;
}

/** health 字段是自由字符串："ok" 或 "cooling until <ISO时间>"，这里统一解析 */
export function parseHealth(health: string): ParsedHealth {
  const raw = (health ?? '').trim();
  if (raw.toLowerCase() === 'ok') return { state: 'ok', untilMs: null, raw };
  const m = /^cooling\s+until\s+(.+)$/i.exec(raw);
  if (m) {
    const t = Date.parse(m[1]);
    return { state: 'cooling', untilMs: Number.isNaN(t) ? null : t, raw };
  }
  return { state: 'other', untilMs: null, raw };
}

/** HH:MM:SS 格式的本地时间，用于事件时间戳 */
export function fmtClock(iso: string): string {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  const p = (n: number) => String(n).padStart(2, '0');
  return `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

/** MM-DD HH:MM 格式的本地时间，用于冷却截止等 */
export function fmtDateTime(ms: number): string {
  const d = new Date(ms);
  const p = (n: number) => String(n).padStart(2, '0');
  return `${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}`;
}

export function fmtMs(ms: number | null | undefined): string {
  if (ms == null || Number.isNaN(ms)) return '-';
  if (ms >= 1000) return `${(ms / 1000).toFixed(2)}s`;
  return `${Math.round(ms)}ms`;
}

export function fmtSeconds(s: number | null | undefined): string {
  if (s == null || Number.isNaN(s)) return '-';
  return `${s.toFixed(2)}s`;
}

/** mm:ss 倒计时格式；<=0 时显示 00:00 */
export function fmtTtl(seconds: number): string {
  const s = Math.max(0, Math.floor(seconds));
  const mm = Math.floor(s / 60);
  const ss = s % 60;
  return `${String(mm).padStart(2, '0')}:${String(ss).padStart(2, '0')}`;
}

/** 数字保留最多 3 位小数并去掉多余的 0，用于 composite score */
export function fmtNum(n: number | null | undefined): string {
  if (n == null || Number.isNaN(n)) return '-';
  return String(parseFloat(n.toFixed(3)));
}

/** seed 一般是长哈希，只显示前 12 位 */
export function shortSeed(seed: string): string {
  if (!seed) return '-';
  return seed.length > 12 ? `${seed.slice(0, 12)}…` : seed;
}
