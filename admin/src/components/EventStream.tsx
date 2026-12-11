import type { HopEvent } from '../types'

const kindClass: Record<string, string> = {
  delivered: 'badge ok',
  cooling: 'badge warn',
  hop_end: 'badge dim',
  request_failed: 'badge bad',
}

interface Props {
  events: HopEvent[]
  paused: boolean
  onTogglePause: () => void
  onClear: () => void
  live: boolean
  onOpenChain?: (reqId: string) => void
}

export default function EventStream({ events, paused, onTogglePause, onClear, live, onOpenChain }: Props) {
  return (
    <section>
      <h2>
        实时事件流
        <span className={'live-dot ' + (live ? 'on' : 'off')} title={live ? 'SSE 已连接' : 'SSE 断开'} />
        <span className="spacer" />
        <button className="btn small" onClick={onTogglePause}>{paused ? '继续' : '暂停'}</button>
        <button className="btn small" onClick={onClear}>清空</button>
      </h2>
      <div className="events">
        {events.length === 0 && <div className="empty">暂无事件</div>}
        {events.map((ev, i) => (
          <div className="ev-row clickable" key={i} onClick={() => ev.req && onOpenChain?.(ev.req)} title={ev.req ? '点击查看该请求的跳链回放' : ''}>
            <span className="ev-time">{new Date(ev.at).toLocaleTimeString('zh-CN', { hour12: false })}</span>
            <span className={kindClass[ev.kind] || 'badge dim'}>{ev.kind}</span>
            <span className="ev-up">{ev.upstream || '—'}</span>
            <span className="ev-detail">
              {ev.outcome && <em>{ev.outcome}</em>}
              {ev.status ? <em className="dim"> [{ev.status}]</em> : null}
              {ev.elapsed_ms != null && ev.elapsed_ms > 0 && <em className="dim"> {ev.elapsed_ms.toFixed(0)}ms</em>}
              {ev.detail && <em className="dim"> {ev.detail}</em>}
            </span>
          </div>
        ))}
      </div>
    </section>
  )
}
