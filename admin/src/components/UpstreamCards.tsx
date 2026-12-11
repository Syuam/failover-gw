import type { Upstream } from '../types'

function srClass(sr: number) {
  if (sr >= 0.95) return 'sr good'
  if (sr >= 0.8) return 'sr mid'
  return 'sr bad'
}

export default function UpstreamCards({ items }: { items: Upstream[] }) {
  return (
    <section>
      <h2>上游状态</h2>
      <div className="cards">
        {items.map((u) => {
          const cooling = u.health.startsWith('cooling')
          return (
            <div className={'card' + (cooling ? ' cooling' : '')} key={u.name}>
              <div className="card-head">
                <span className="card-name">{u.name}</span>
                <span className="badge kind">{u.kind}</span>
                <span className={'badge ' + (cooling ? 'bad' : 'ok')}>
                  {cooling ? '冷却中' : '健康'}
                </span>
              </div>
              <div className="sr-row">
                <span className={srClass(u.success_rate)}>
                  {(u.success_rate * 100).toFixed(1)}%
                </span>
                <span className="sr-label">成功率</span>
              </div>
              <div className="kv">
                <span>TTFT</span>
                <b>{u.ttft_seconds > 0 ? u.ttft_seconds.toFixed(2) + 's' : '—'}</b>
              </div>
              <div className="kv">
                <span>综合分</span>
                <b>{u.composite_score.toFixed(3)}</b>
              </div>
              {cooling && <div className="cooling-note">{u.health}</div>}
              <div className="baseurl">{u.base_url}</div>
            </div>
          )
        })}
      </div>
    </section>
  )
}
