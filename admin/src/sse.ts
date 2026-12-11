// EventSource 不支持自定义 header，这里用 fetch + ReadableStream 手解 SSE
import type { HopEvent } from './types'
import type { ConnConfig } from './api'

export interface SSEHandle {
  close: () => void
}

export function streamEvents(
  conn: ConnConfig,
  onEvent: (ev: HopEvent) => void,
  onError: (fatal: boolean) => void,
): SSEHandle {
  const ctrl = new AbortController()
  let closed = false

  ;(async () => {
    try {
      const r = await fetch(conn.base + '/admin/api/events/stream', {
        headers: { Authorization: 'Bearer ' + conn.key },
        signal: ctrl.signal,
      })
      if (!r.ok || !r.body) {
        onError(true)
        return
      }
      const reader = r.body.getReader()
      const decoder = new TextDecoder()
      let buf = ''
      for (;;) {
        const { done, value } = await reader.read()
        if (done) break
        buf += decoder.decode(value, { stream: true })
        // SSE 以空行分帧
        let idx
        while ((idx = buf.indexOf('\n\n')) >= 0) {
          const frame = buf.slice(0, idx)
          buf = buf.slice(idx + 2)
          for (const line of frame.split('\n')) {
            if (line.startsWith('data: ')) {
              try {
                onEvent(JSON.parse(line.slice(6)))
              } catch {
                /* 忽略坏帧 */
              }
            }
          }
        }
      }
      if (!closed) onError(false) // 流被对端关闭：可重连
    } catch (e) {
      if (!closed) onError(false)
    }
  })()

  return {
    close() {
      closed = true
      ctrl.abort()
    },
  }
}
