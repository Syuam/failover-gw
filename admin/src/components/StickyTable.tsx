import type { StickySession } from '../types'

function fmtTTL(s: number) {
  const m = Math.floor(s / 60)
  const sec = Math.floor(s % 60)
  return m + ':' + String(sec).padStart(2, '0')
}

export default function StickyTable({ items }: { items: StickySession[] }) {
  return (
    <section>
      <h2>粘性会话（缓存亲和）</h2>
      {items.length === 0 ? (
        <div className="empty">当前没有活跃的粘性会话</div>
      ) : (
        <table>
          <thead>
            <tr><th>会话</th><th>家（当前归属）</th><th>剩余 TTL</th><th>背叛名单</th></tr>
          </thead>
          <tbody>
            {items.map((s) => (
              <tr key={s.seed}>
                <td className="dim mono">{s.seed.toString(36)}</td>
                <td><span className="badge ok">{s.home}</span></td>
                <td>{fmtTTL(s.home_ttl_seconds)}</td>
                <td>
                  {(s.betrayed || []).map((b) => (
                    <span className="badge bad" key={b}>{b}</span>
                  ))}
                  {(!s.betrayed || s.betrayed.length === 0) && <span className="dim">—</span>}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </section>
  )
}
