import { useCallback, useEffect, useRef, useState } from 'react'
import Header from './components/Header'
import UpstreamCards from './components/UpstreamCards'
import ModelRoutes from './components/ModelRoutes'
import EventStream from './components/EventStream'
import StickyTable from './components/StickyTable'
import { loadConn, saveConn, fetchUpstreams, fetchModels, fetchSticky, type ConnConfig } from './api'
import { streamEvents, type SSEHandle } from './sse'
import type { Upstream, ModelRoute, StickySession, HopEvent } from './types'

const MAX_EVENTS = 300

export default function App() {
  const [conn, setConn] = useState<ConnConfig>(loadConn)
  const [online, setOnline] = useState<boolean | null>(null)
  const [upstreams, setUpstreams] = useState<Upstream[]>([])
  const [models, setModels] = useState<ModelRoute[]>([])
  const [sticky, setSticky] = useState<StickySession[]>([])
  const [events, setEvents] = useState<HopEvent[]>([])
  const [paused, setPaused] = useState(false)
  const [sseLive, setSseLive] = useState(false)
  const pausedRef = useRef(paused)
  pausedRef.current = paused
  const sseRef = useRef<SSEHandle | null>(null)
  const connRef = useRef(conn)
  connRef.current = conn

  // 轮询三类表格数据；401/断网时亮红灯但不清空已有数据
  const poll = useCallback(async () => {
    const c = connRef.current
    if (!c.key) {
      setOnline(false)
      return
    }
    try {
      const [u, m, s] = await Promise.all([
        fetchUpstreams(c), fetchModels(c), fetchSticky(c),
      ])
      setUpstreams(u.upstreams || [])
      setModels(m.models || [])
      setSticky(s.sticky || [])
      setOnline(true)
    } catch {
      setOnline(false)
    }
  }, [])

  useEffect(() => {
    poll()
    const t = setInterval(poll, 3000)
    return () => clearInterval(t)
  }, [poll, conn])

  // SSE 事件流：暂停时丢弃新事件（不解压客户端内存），断线 3s 重连
  useEffect(() => {
    if (!conn.key) return
    let stopped = false
    let retry: ReturnType<typeof setTimeout> | null = null

    const connect = () => {
      if (stopped) return
      sseRef.current?.close()
      sseRef.current = streamEvents(
        connRef.current,
        (ev) => {
          setSseLive(true)
          if (pausedRef.current) return
          setEvents((prev) => [ev, ...prev].slice(0, MAX_EVENTS))
        },
        () => {
          setSseLive(false)
          if (!stopped) retry = setTimeout(connect, 3000)
        },
      )
    }
    connect()
    return () => {
      stopped = true
      if (retry) clearTimeout(retry)
      sseRef.current?.close()
    }
  }, [conn.key, conn.base])

  const onConnChange = (c: ConnConfig) => {
    setConn(c)
    saveConn(c)
  }

  return (
    <div className="page">
      <Header conn={conn} onChange={onConnChange} online={online} onRefresh={poll} />
      {!online && conn.key && (
        <div className="alert">无法连接网关或 master key 错误——检查地址与密钥</div>
      )}
      {!conn.key && <div className="alert">请输入 master key 连接网关</div>}
      <UpstreamCards items={upstreams} />
      <div className="grid2">
        <ModelRoutes items={models} />
        <StickyTable items={sticky} />
      </div>
      <EventStream
        events={events}
        paused={paused}
        onTogglePause={() => setPaused(!paused)}
        onClear={() => setEvents([])}
        live={sseLive}
      />
    </div>
  )
}
