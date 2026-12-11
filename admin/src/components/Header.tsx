import type { ConnConfig } from '../api'

interface Props {
  conn: ConnConfig
  onChange: (c: ConnConfig) => void
  online: boolean | null // null=未知 true=在线 false=断线
  onRefresh: () => void
}

export default function Header({ conn, onChange, online, onRefresh }: Props) {
  const dotClass = online === null ? 'dot unknown' : online ? 'dot ok' : 'dot bad'
  const tip = online === null ? '未连接' : online ? 'API 在线' : 'API 不可达或 key 错误'
  return (
    <header className="hd">
      <div className="brand">failover-gw 控制台</div>
      <input
        className="inp base"
        placeholder="网关地址（留空=同源）"
        value={conn.base}
        onChange={(e) => onChange({ ...conn, base: e.target.value.replace(/\/$/, '') })}
      />
      <input
        className="inp key"
        type="password"
        placeholder="master key"
        value={conn.key}
        onChange={(e) => onChange({ ...conn, key: e.target.value })}
      />
      <span className={dotClass} title={tip} />
      <button className="btn" onClick={onRefresh}>刷新</button>
    </header>
  )
}
