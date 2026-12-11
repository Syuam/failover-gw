// 与后端 admin API 对齐的类型定义
export interface Upstream {
  name: string
  kind: string
  base_url: string
  health: string
  success_rate: number
  ttft_seconds: number
  composite_score: number
  has_evidence: boolean
}

export interface RouteTarget {
  upstream: string
  model: string
  priority: number
  effective_rank: number
  success_rate: number
}

export interface ModelRoute {
  model: string
  targets: RouteTarget[]
}

export interface StickySession {
  seed: number
  home: string
  betrayed?: string[]
  home_ttl_seconds: number
}

export interface HopEvent {
  at: string
  kind: string
  upstream?: string
  model?: string
  outcome?: string
  status?: number
  elapsed_ms?: number
  detail?: string
  req?: string
}

export interface KeyModelScope {
  upstreams?: string[]
  priority_override?: Record<string, number>
}

export interface APIKeyItem {
  id: string // 完整 token（admin 接口本身有 master key 鉴权，掩码只是展示层的事）
  name: string
  disabled: boolean
  bindings: string[]
  models?: Record<string, KeyModelScope>
  created_at: string
  full_id?: string // 创建瞬间回填，与 id 相同，语义标注用
}

export interface KeyUpstreamCell {
  upstream: string
  success_rate: number
  has_evidence: boolean
  effective_rank: number
  allowed: boolean
}

export interface KeyMatrixRow {
  key: string
  name: string
  upstreams: KeyUpstreamCell[]
}

export interface SeriesBucket {
  at: string
  requests: number
  delivered: number
  failed: number
  avg_ms: number
  p95_ms: number
  per_upstream: Record<string, number>
  sr_per_upstream?: Record<string, number>
}
