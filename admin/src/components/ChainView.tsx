import type { HopEvent } from '../types'

// 单请求跳链瀑布：一次请求的换线决策全程，哪一跳、什么结局、耗时多少
export default function ChainView({ chain, onClose }: { chain: HopEvent[]; onClose: () => void }) {
  if (chain.length === 0) return null
  const sorted = [...chain].sort((a, b) => a.at.localeCompare(b.at))
  const t0 = new Date(sorted[0].at).getTime()
  const tEnd = new Date(sorted[sorted.length - 1].at).getTime()
  const span = Math.max(tEnd - t0, 1)
  return (
    <div className="chain-overlay" onClick={onClose}>
      <div className="chain-panel" onClick={(e) => e.stopPropagation()}>
        <div className="chain-head">
          <b>请求跳链回放</b>
          <span className="dim">{sorted[0].req}</span>
          <button className="btn small" onClick={onClose}>关闭</button>
        </div>
        <div className="chain-body">
          {sorted.map((ev, i) => {
            const off = ((new Date(ev.at).getTime() - t0) / span) * 100
            const dur = Math.max(((ev.elapsed_ms || 0) / span) * 100, 2)
            const cls = ev.kind === 'delivered' ? 'ok' : ev.kind === 'cooling' || ev.kind === 'request_failed' ? 'bad' : ev.outcome === 'delivered' ? 'ok' : 'warn'
            return (
              <div className="chain-row" key={i}>
                <span className="chain-label">
                  {ev.kind === 'hop_end' ? (ev.upstream || '?') + ' → ' + (ev.outcome || '?') : ev.kind}
                </span>
                <div className="chain-track">
                  <div className={'chain-bar ' + cls} style={{ left: off + '%', width: Math.min(dur, 100 - off) + '%' }} />
                </div>
                <span className="chain-ms">{(ev.elapsed_ms || 0).toFixed(0)}ms</span>
              </div>
            )
          })}
          <div className="chain-scale dim">
            全程 {span}ms — 每条横杠是一跳/一个决策事件在时间轴上的位置与时长
          </div>
        </div>
      </div>
    </div>
  )
}
