import { useCallback, useEffect, useRef, useState } from 'react'
import { api, type ScrobbleDeviceCodeStart, type ScrobbleProviderId, type ScrobbleStatus } from '../api'
import { copyText } from '../clipboard'
import { useFeedback } from '../components/Feedback'
import { retryDelay, transient } from '../lib/httpError'
import { activationUrl } from '../lib/urls'
import { recoveredAuthorization, remainingDeviceSeconds } from './scrobbleLogic'

type DeviceSession = { provider: ScrobbleProviderId; timer?: number; resume?: () => void }

export function useScrobbleDeviceFlow(provider: ScrobbleProviderId, title: string, refresh: () => Promise<void>) {
  const { toast } = useFeedback()
  const session = useRef<DeviceSession | null>(null)
  const copyTimer = useRef<number | undefined>(undefined)
  const [deviceFlow, setDeviceFlow] = useState<ScrobbleDeviceCodeStart | null>(null)
  const [expiresAt, setExpiresAt] = useState(0)
  const [remainingSecs, setRemainingSecs] = useState(0)
  const [copiedCode, setCopiedCode] = useState(false)
  const [phase, setPhase] = useState<'idle' | 'starting' | 'polling' | 'paused' | 'expired'>('idle')
  const [pollDelay, setPollDelay] = useState(0)
  const [checking, setChecking] = useState(false)

  const stop = useCallback(() => {
    window.clearTimeout(session.current?.timer)
    window.clearTimeout(copyTimer.current)
    session.current = null
  }, [])

  const cancel = useCallback(() => {
    stop()
    setDeviceFlow(null)
    setPhase('idle')
    setChecking(false)
    setCopiedCode(false)
  }, [stop])

  useEffect(() => {
    cancel()
    return stop
  }, [provider, cancel, stop])

  useEffect(() => {
    if (!deviceFlow || phase === 'expired') return
    function tick() {
      const remaining = remainingDeviceSeconds(expiresAt, Date.now())
      setRemainingSecs(remaining)
      if (!remaining) {
        window.clearTimeout(session.current?.timer)
        setPhase('expired')
      }
    }
    const timer = window.setInterval(tick, 1000)
    tick()
    return () => window.clearInterval(timer)
  }, [deviceFlow, expiresAt, phase])

  async function start(initial: ScrobbleStatus) {
    if (initial.Provider !== provider || !initial.Configured || checking) return
    cancel()
    const flow: DeviceSession = { provider }
    session.current = flow
    const current = () => session.current === flow
    setPhase('starting')
    try {
      const started = await api.startScrobbleDeviceCode(provider)
      if (!current()) return
      if (!Number.isFinite(started.ExpiresIn) || started.ExpiresIn <= 0) throw new Error('设备码有效期无效')
      const expires = Date.now() + started.ExpiresIn * 1000
      setDeviceFlow(started)
      setExpiresAt(expires)
      setRemainingSecs(started.ExpiresIn)
      let failures = 0
      let interval = Math.max(started.Interval || 5, 2)

      function schedule(delay: number, reconcile = false) {
        if (!current()) return
        const remaining = expires - Date.now()
        if (remaining <= 0) {
          setPhase('expired')
          setRemainingSecs(0)
          return
        }
        setPhase('polling')
        setPollDelay(delay)
        flow.timer = window.setTimeout(() => void poll(reconcile), Math.min(delay * 1000, remaining, 2_147_483_647))
      }

      async function poll(reconcile: boolean) {
        if (!current() || Date.now() >= expires) return
        setPollDelay(0)
        setChecking(true)
        try {
          if (reconcile) {
            const latest = await api.getScrobbleStatus(flow.provider)
            if (!current()) return
            if (recoveredAuthorization(initial, latest)) {
              cancel()
              await refresh()
              return
            }
            if (!latest.Configured) throw new Error('服务端未配置授权凭据')
            if (Date.now() >= expires) return
          }
          const result = await api.pollScrobbleDeviceCode(flow.provider)
          if (!current()) return
          if (result.Status === 'authorized') {
            cancel()
            toast.success(`已成功连接 ${title}${result.RemoteUsername ? '（' + result.RemoteUsername + '）' : ''}`)
            await refresh()
          } else if (result.Status === 'pending') {
            failures = 0
            interval = Math.max(result.Interval || interval, 2)
            schedule(interval)
          } else {
            cancel()
            toast.error(result.Error || '设备码授权未完成，请重试')
          }
        } catch (err) {
          if (!current()) return
          if (transient(err) && ++failures < 4) {
            schedule(Math.max(interval, Math.ceil(retryDelay(failures, err) / 1000)), true)
          } else {
            setPhase(Date.now() >= expires ? 'expired' : 'paused')
            toast.exception(err, '轮询授权状态失败')
          }
        } finally {
          if (current()) setChecking(false)
        }
      }

      flow.resume = () => {
        failures = 0
        schedule(0, true)
      }
      schedule(interval)
    } catch (err) {
      if (!current()) return
      cancel()
      toast.exception(err, '发起设备码授权失败')
    }
  }

  async function handleCopyCode() {
    const flow = session.current
    if (!deviceFlow || !flow) return
    try {
      await copyText(deviceFlow.UserCode)
      if (session.current !== flow) return
      window.clearTimeout(copyTimer.current)
      setCopiedCode(true)
      copyTimer.current = window.setTimeout(() => setCopiedCode(false), 1800)
    } catch {
      if (session.current === flow) toast.error('复制失败，请手动选中配对码复制')
    }
  }

  return {
    deviceFlow, remainingSecs, copiedCode, handleCopyCode, pollDelay, pollState: phase,
    activate: deviceFlow && activationUrl(provider, deviceFlow.ActivateUrl, deviceFlow.UserCode),
    startingAuth: phase === 'starting',
    busy: checking || (phase !== 'idle' && phase !== 'expired'),
    checking, start, cancel, resume: () => session.current?.resume?.(),
  }
}
