import type { SeriesBucket } from '../types'

// 纯 SVG 手绘：无任何图表库依赖，保证包体积最小
interface Props {
  series: SeriesBucket[]
  upstreamNames: string[]
}

const COLORS = ['#58d6c9', '#79c0ff', '#e3b341', '#ff7b72', '#bc8cff', '#56d364']

function scale(vals: number[], max: number, h: number) {
  if (max <= 0) max = 1
  return vals.map((v) => h - (v / max) * h)
}

function path(xs: number[], ys: number[], w: number): string {
  if (ys.length === 0) return ''
  const step = xs.length > 1 ? w / (xs.length - 1) : w
  return ys
    .map((y, i) => (i === 0 ? 'M' : 'L') + (i * step).toFixed(1) + ',' + y.toFixed(1))
    .join(' ')
}

export function VolumeChart({ series }: { series: SeriesBucket[] }) {
  const W = 560, H = 90
  const reqs = series.map((b) => b.requests)
  const max = Math.max(...reqs, 1)
  const xs = series.map((_, i) => i)
  const ys = scale(reqs, max, H - 6).map((y) => y + 3)
  const delY = scale(series.map((b) => b.delivered), max, H - 6).map((y) => y + 3)
  return (
    <div className="chart-block">
      <div className="chart-title">
        请求量 / 交付量 <span className="dim">（10s/桶，近1小时）</span>
        <span className="legend"><i style={{ background: '#58d6c9' }} />请求 <i style={{ background: '#3fb950' }} />交付</span>
      </div>
      <svg width={W} height={H} className="chart">
        <path d={path(xs, ys, W)} fill="none" stroke="#58d6c9" strokeWidth="1.5" />
        <path d={path(xs, delY, W)} fill="none" stroke="#3fb950" strokeWidth="1.5" />
      </svg>
    </div>
  )
}

export function LatencyChart({ series }: { series: SeriesBucket[] }) {
  const W = 560, H = 90
  const avg = series.map((b) => b.avg_ms)
  const p95 = series.map((b) => b.p95_ms)
  const max = Math.max(...p95, ...avg, 1)
  const xs = series.map((_, i) => i)
  const avgY = scale(avg, max, H - 6).map((y) => y + 3)
  const p95Y = scale(p95, max, H - 6).map((y) => y + 3)
  return (
    <div className="chart-block">
      <div className="chart-title">
        延迟均值 / P95 <span className="dim">（ms）</span>
        <span className="legend"><i style={{ background: '#79c0ff' }} />avg <i style={{ background: '#e3b341' }} />p95</span>
      </div>
      <svg width={W} height={H} className="chart">
        <path d={path(xs, avgY, W)} fill="none" stroke="#79c0ff" strokeWidth="1.5" />
        <path d={path(xs, p95Y, W)} fill="none" stroke="#e3b341" strokeWidth="1.5" />
      </svg>
    </div>
  )
}

export function SRChart({ series, upstreamNames }: Props) {
  const W = 560, H = 90
  const xs = series.map((_, i) => i)
  return (
    <div className="chart-block">
      <div className="chart-title">
        各上游成功率曲线
        <span className="legend">
          {upstreamNames.map((n, i) => (
            <span key={n}><i style={{ background: COLORS[i % COLORS.length] }} />{n} </span>
          ))}
        </span>
      </div>
      <svg width={W} height={H} className="chart">
        {upstreamNames.map((name, ui) => {
          const vals = series.map((b) => (b.sr_per_upstream?.[name] ?? 1) * 100)
          const ys = vals.map((v) => 3 + (H - 6) - (v / 100) * (H - 6))
          return (
            <path key={name} d={path(xs, ys, W)} fill="none"
              stroke={COLORS[ui % COLORS.length]} strokeWidth="1.5" />
          )
        })}
      </svg>
    </div>
  )
}

// 流量分布：横向占比条
export function TrafficShare({ series, upstreamNames }: Props) {
  const totals: Record<string, number> = {}
  let sum = 0
  for (const b of series) {
    for (const [up, n] of Object.entries(b.per_upstream || {})) {
      totals[up] = (totals[up] || 0) + n
      sum += n
    }
  }
  return (
    <div className="chart-block">
      <div className="chart-title">流量分布（近1小时交付占比）</div>
      {sum === 0 ? (
        <div className="empty">暂无流量</div>
      ) : (
        <div className="share-bar">
          {upstreamNames.map((name, i) => {
            const pct = ((totals[name] || 0) / sum) * 100
            if (pct < 0.5) return null
            return (
              <div key={name} className="share-seg" style={{ width: pct + '%', background: COLORS[i % COLORS.length] }}
                title={name + ' ' + pct.toFixed(1) + '%'}>
                {pct > 8 && <span>{name} {pct.toFixed(0)}%</span>}
              </div>
            )
          })}
        </div>
      )}
    </div>
  )
}
