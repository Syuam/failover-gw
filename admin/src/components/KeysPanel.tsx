import { useState } from 'react'
import type { APIKeyItem, Upstream, ModelRoute, KeyModelScope } from '../types'
import KeyModelEditor from './KeyModelEditor'
import type { ConnConfig } from '../api'

interface Props {
  conn: ConnConfig
  keys: APIKeyItem[]
  upstreams: Upstream[]
  modelRoutes: ModelRoute[]
  onChanged: () => void
}

// key 管理面板：创建/中文备注/启停/绑定上游（多对多）/删除
export default function KeysPanel({ conn, keys, upstreams, modelRoutes, onChanged }: Props) {
  const [newName, setNewName] = useState('')
  const [created, setCreated] = useState<APIKeyItem | null>(null)
  const [busy, setBusy] = useState(false)
  const [err, setErr] = useState('')

  async function api(path: string, body?: any) {
    const r = await fetch(conn.base + path, {
      method: body ? 'POST' : 'GET',
      headers: {
        Authorization: 'Bearer ' + conn.key,
        'Content-Type': 'application/json',
      },
      body: body ? JSON.stringify(body) : undefined,
    })
    if (!r.ok) throw new Error('http ' + r.status)
    return r.json()
  }

  async function createKey() {
    if (!newName.trim()) return
    setBusy(true)
    setErr('')
    try {
      const d = await api('/admin/api/keys', { name: newName.trim() })
      setCreated({ ...d.key, full_id: d.key.id })
      setNewName('')
      onChanged()
    } catch (e: any) {
      setErr('创建失败: ' + e.message)
    } finally {
      setBusy(false)
    }
  }

  async function update(id: string, patch: any) {
    // id 是掩码形式，后端需要完整 id——只有创建当次有；其余编辑用掩码匹配不行！
    // 所以 list 接口返回的 id 必须是可用于编辑的完整 id（掩码仅展示用）
    setBusy(true)
    try {
      await api('/admin/api/keys/update', { id, ...patch })
      onChanged()
    } catch (e: any) {
      setErr('更新失败: ' + e.message)
    } finally {
      setBusy(false)
    }
  }

  async function remove(id: string, name: string) {
    if (!confirm('删除 key「' + name + '」？该 key 立即失效。')) return
    setBusy(true)
    try {
      await api('/admin/api/keys/delete', { id })
      onChanged()
    } catch (e: any) {
      setErr('删除失败: ' + e.message)
    } finally {
      setBusy(false)
    }
  }

  function toggleBinding(k: APIKeyItem, upstream: string) {
    const has = k.bindings.includes(upstream)
    const next = has ? k.bindings.filter((b) => b !== upstream) : [...k.bindings, upstream]
    update(k.full_id || k.id, { bindings: next })
  }

  return (
    <section>
      <h2>API Keys 管理</h2>
      <div className="key-create">
        <input
          className="inp"
          placeholder="中文备注（如：张三-付费版）"
          value={newName}
          onChange={(e) => setNewName(e.target.value)}
          onKeyDown={(e) => e.key === 'Enter' && createKey()}
        />
        <button className="btn" disabled={busy || !newName.trim()} onClick={createKey}>
          创建 key
        </button>
      </div>
      {created && (
        <div className="created-note">
          新 key 已创建（完整 token 只显示这一次，请立即保存）：
          <code>{created.full_id}</code>
          <button className="btn small" onClick={() => { navigator.clipboard.writeText(created.full_id || ''); }}>复制</button>
          <button className="btn small" onClick={() => setCreated(null)}>知道了</button>
        </div>
      )}
      {err && <div className="alert">{err}</div>}
      <table>
        <thead>
          <tr><th>备注</th><th>key</th><th>状态</th><th>绑定上游（勾选=限定池）</th><th>模型</th><th>操作</th></tr>
        </thead>
        <tbody>
          {keys.map((k) => (
            <tr key={k.id} className={k.disabled ? 'row-disabled' : ''}>
              <td>
                <input
                  className="inp inline"
                  defaultValue={k.name}
                  onBlur={(e) => e.target.value !== k.name && update(k.full_id || k.id, { name: e.target.value })}
                />
              </td>
              <td className="mono dim">{k.id}</td>
              <td>
                <button
                  className={'btn small ' + (k.disabled ? '' : 'active')}
                  disabled={busy}
                  onClick={() => update(k.full_id || k.id, { disabled: !k.disabled })}
                >
                  {k.disabled ? '已停用' : '启用中'}
                </button>
              </td>
              <td>
                {upstreams.map((u) => (
                  <label className="bind-check" key={u.name}>
                    <input
                      type="checkbox"
                      checked={k.bindings.includes(u.name)}
                      disabled={busy}
                      onChange={() => toggleBinding(k, u.name)}
                    />
                    {u.name}
                  </label>
                ))}
                {k.bindings.length === 0 && <span className="dim">（全池）</span>}
              </td>
              <td>
                <KeyModelEditor
                  k={k}
                  modelRoutes={modelRoutes}
                  busy={busy}
                  onSave={(models: Record<string, KeyModelScope>) => update(k.full_id || k.id, { models })}
                />
              </td>
              <td>
                <button className="btn small danger" disabled={busy} onClick={() => remove(k.full_id || k.id, k.name)}>
                  删除
                </button>
              </td>
            </tr>
          ))}
          {keys.length === 0 && (
            <tr><td colSpan={6} className="empty">还没有 key——创建第一把开始分发</td></tr>
          )}
        </tbody>
      </table>
    </section>
  )
}
