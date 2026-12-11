// 后端 API 的数据结构定义，与 failover-gw 的 /admin/api/* 响应对应

export interface Upstream {
  name: string;
  kind: string;
  base_url: string;
  // "ok" 或 "cooling until 2026-12-11T12:47:59Z" 这类字符串
  health: string;
  success_rate: number;
  ttft_seconds: number;
  composite_score: number;
  has_evidence: boolean;
}

export interface UpstreamsResp {
  upstreams: Upstream[];
}

export interface ModelTarget {
  upstream: string;
  model: string;
  priority: number;
  effective_rank: number;
  success_rate: number;
}

export interface ModelRoute {
  model: string;
  targets: ModelTarget[];
}

export interface ModelsResp {
  models: ModelRoute[];
}

export interface StickySession {
  seed: string;
  home: string;
  betrayed: string[];
  home_ttl_seconds: number;
}

export interface StickyResp {
  sticky: StickySession[];
}

export type EventKind = 'hop_end' | 'delivered' | 'cooling' | 'request_failed' | string;

export interface EventItem {
  at: string;
  kind: EventKind;
  upstream: string;
  model: string;
  outcome: string;
  status: number | string;
  elapsed_ms: number;
  detail: string;
}

export interface EventsResp {
  events: EventItem[];
}
