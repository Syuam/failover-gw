import type { ModelRoute } from '../types'

export default function ModelRoutes({ items }: { items: ModelRoute[] }) {
  return (
    <section>
      <h2>模型路由（按有效排序分）</h2>
      {items.map((m) => {
        const sorted = [...m.targets].sort((a, b) => b.effective_rank - a.effective_rank)
        const maxRank = sorted.length ? sorted[0].effective_rank : 1
        return (
          <div className="route-block" key={m.model}>
            <div className="route-model">{m.model}</div>
            <table>
              <thead>
                <tr><th>上游</th><th>上游模型</th><th>priority</th><th>有效分</th><th>成功率</th></tr>
              </thead>
              <tbody>
                {sorted.map((t, i) => (
                  <tr key={t.upstream} className={i === 0 ? 'leader' : ''}>
                    <td>
                      {i === 0 && <span className="crown">领头</span>}
                      {t.upstream}
                    </td>
                    <td className="dim">{t.model}</td>
                    <td>{t.priority}</td>
                    <td><b>{t.effective_rank.toFixed(2)}</b></td>
                    <td>
                      <div className="minibar-wrap">
                        <div
                          className="minibar"
                          style={{ width: Math.max(2, t.success_rate * 100) + '%' }}
                        />
                        <span>{(t.success_rate * 100).toFixed(0)}%</span>
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )
      })}
    </section>
  )
}
