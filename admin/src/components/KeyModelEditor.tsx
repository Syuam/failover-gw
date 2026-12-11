import { useState } from 'react'
import type { APIKeyItem, KeyModelScope, ModelRoute } from '../types'

// 单把 key 的模型维度编辑器：勾选可用模型，每个模型可展开配上游子集与优先级覆盖
interface Props {
  k: APIKeyItem
  modelRoutes: ModelRoute[]
  onSave: (models: Record<string, KeyModelScope>) => void
  busy: boolean
}

export default function KeyModelEditor({ k, modelRoutes, onSave, busy }: Props) {
  const [open, setOpen] = useState(false)
  const models = k.models || {}
  const enabled = Object.keys(models)

  function toggleModel(model: string) {
    const next = { ...models }
    if (next[model]) {
      delete next[model]
    } else {
      next[model] = {}
    }
    onSave(next)
  }

  function toggleUpstream(model: string, up: string) {
    const cur = models[model] || {}
    const list = cur.upstreams || []
    const has = list.includes(up)
    const nextList = has ? list.filter((x) => x !== up) : [...list, up]
    onSave({ ...models, [model]: { ...cur, upstreams: nextList } })
  }

  function setPrio(model: string, up: string, val: string) {
    const cur = models[model] || {}
    const overrides = { ...(cur.priority_override || {}) }
    const n = parseInt(val, 10)
    if (val === '' || isNaN(n)) {
      delete overrides[up]
    } else {
      overrides[up] = n
    }
    onSave({ ...models, [model]: { ...cur, priority_override: overrides } })
  }

  const allModelNames = modelRoutes.map((m) => m.model)
  return (
    <div className="kme">
      <button className="btn small" disabled={busy} onClick={() => setOpen(!open)}>
        {open ? '收起模型配置' : enabled.length > 0 ? `模型配置 (${enabled.length})` : '模型配置 (默认全部)'}
      </button>
      {open && (
        <div className="kme-panel">
          <div className="dim" style={{ marginBottom: 8, fontSize: 12 }}>
            勾选的模型此 key 才可用；不勾全部 = 全模型可用。展开单个模型可配独立渠道链与优先级覆盖。
          </div>
          {allModelNames.map((m) => {
            const on = !!models[m]
            const scope = models[m] || {}
            const route = modelRoutes.find((r) => r.model === m)
            return (
              <div className="kme-model" key={m}>
                <label className="bind-check">
                  <input type="checkbox" checked={on} disabled={busy} onChange={() => toggleModel(m)} />
                  <b>{m}</b>
                </label>
                {on && route && (
                  <div className="kme-detail">
                    {route.targets.map((t) => {
                      const inChain = (scope.upstreams || []).length === 0 || (scope.upstreams || []).includes(t.upstream)
                      const ovr = (scope.priority_override || {})[t.upstream]
                      return (
                        <div className="kme-row" key={t.upstream}>
                          <label className="bind-check">
                            <input
                              type="checkbox"
                              checked={(scope.upstreams || []).includes(t.upstream)}
                              disabled={busy}
                              onChange={() => toggleUpstream(m, t.upstream)}
                            />
                            {t.upstream}
                          </label>
                          <span className="dim" style={{ fontSize: 11 }}>
                            全局 prio {t.priority}
                          </span>
                          <input
                            className="inp prio"
                            placeholder={String(t.priority)}
                            value={ovr === undefined ? '' : String(ovr)}
                            disabled={busy || !inChain}
                            onChange={(e) => setPrio(m, t.upstream, e.target.value)}
                            title="优先级覆盖：留空=用全局值"
                          />
                          {!inChain && <span className="badge bad" style={{ fontSize: 10 }}>已摘出链</span>}
                        </div>
                      )
                    })}
                    <div className="dim" style={{ fontSize: 11, marginTop: 4 }}>
                      不勾上游 = 用全局完整链；勾了 = 只用勾选的。优先级列填数字 = 此 key 的独立排序。
                    </div>
                  </div>
                )}
              </div>
            )
          })}
        </div>
      )}
    </div>
  )
}
