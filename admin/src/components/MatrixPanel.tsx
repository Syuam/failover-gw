import type { KeyMatrixRow } from '../types'

// key × upstream 矩阵：每把 key 在每个上游的成功率 + 有效优先度评分
export default function MatrixPanel({ rows }: { rows: KeyMatrixRow[] }) {
  if (rows.length === 0) {
    return (
      <section>
        <h2>key × 上游矩阵</h2>
        <div className="empty">创建 key 后这里会展示每把 key 在各上游的实测表现</div>
      </section>
    )
  }
  const upstreamNames = rows[0]?.upstreams.map((u) => u.upstream) || []
  return (
    <section>
      <h2>key × 上游矩阵（成功率 / 有效优先度）</h2>
      <table>
        <thead>
          <tr>
            <th>key</th>
            {upstreamNames.map((u) => <th key={u}>{u}</th>)}
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => (
            <tr key={row.key}>
              <td>
                <div>{row.name}</div>
                <div className="dim mono" style={{ fontSize: 11 }}>{row.key}</div>
              </td>
              {row.upstreams.map((cell) => {
                const sr = cell.success_rate
                const cls = !cell.allowed ? 'cell-na' : sr >= 0.95 ? 'cell-good' : sr >= 0.8 ? 'cell-mid' : 'cell-bad'
                return (
                  <td key={cell.upstream} className={cls}>
                    {!cell.allowed ? (
                      <span className="dim">未绑定</span>
                    ) : (
                      <>
                        <div className="cell-sr">{(sr * 100).toFixed(0)}%{!cell.has_evidence && <span className="cell-star" title="全池证据（此 key 样本不足）">*</span>}</div>
                        <div className="dim" style={{ fontSize: 11 }}>优先度 {cell.effective_rank.toFixed(2)}</div>
                      </>
                    )}
                  </td>
                )
              })}
            </tr>
          ))}
        </tbody>
      </table>
      <div className="matrix-note dim">* 标记的格子表示该 key 在此上游样本不足，暂用全池证据兜底；样本积累后自动切换为 per-key 实测</div>
    </section>
  )
}
