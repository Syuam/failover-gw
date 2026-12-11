// 统一的 API 访问层：所有请求带 master key，基地址可配置
import type { Upstream, ModelRoute, StickySession, HopEvent } from './types'

export interface ConnConfig {
  base: string
  key: string
}

export function loadConn(): ConnConfig {
  return {
    base: localStorage.getItem('fgw.base') || '',
    key: localStorage.getItem('fgw.key') || '',
  }
}

export function saveConn(c: ConnConfig) {
  localStorage.setItem('fgw.base', c.base)
  localStorage.setItem('fgw.key', c.key)
}

async function req<T>(conn: ConnConfig, path: string): Promise<T> {
  const r = await fetch(conn.base + path, {
    headers: { Authorization: 'Bearer ' + conn.key },
  })
  if (r.status === 401) throw new Error('401')
  if (!r.ok) throw new Error('http ' + r.status)
  return r.json() as Promise<T>
}

export async function fetchUpstreams(conn: ConnConfig) {
  return req<{ upstreams: Upstream[] }>(conn, '/admin/api/upstreams')
}
export async function fetchModels(conn: ConnConfig) {
  return req<{ models: ModelRoute[] }>(conn, '/admin/api/models')
}
export async function fetchSticky(conn: ConnConfig) {
  return req<{ sticky: StickySession[] }>(conn, '/admin/api/sticky')
}
export async function fetchEvents(conn: ConnConfig) {
  return req<{ events: HopEvent[] }>(conn, '/admin/api/events')
}
