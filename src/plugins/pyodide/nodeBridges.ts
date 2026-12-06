// src/plugins/pyodide/nodeBridges.ts
import crypto from 'node:crypto'

interface ManagedWs {
    socket: any
    botKey: string
    queue: any[]
    waiters: Array<(val: any) => void>
    closed: boolean
}

const activeWsMap = new Map<string, ManagedWs>()
const activeHttpControllers = new Map<string, Set<AbortController>>()

function registerHttpController(botKey: string, controller: AbortController) {
    if (!botKey) return
    let set = activeHttpControllers.get(botKey)
    if (!set) {
        set = new Set()
        activeHttpControllers.set(botKey, set)
    }
    set.add(controller)
}

function unregisterHttpController(botKey: string, controller: AbortController) {
    if (!botKey) return
    const set = activeHttpControllers.get(botKey)
    if (!set) return
    set.delete(controller)
    if (set.size === 0) activeHttpControllers.delete(botKey)
}

export function abortBotHttpRequests(botKey?: string) {
    if (botKey) {
        const set = activeHttpControllers.get(botKey)
        if (!set) return
        for (const controller of [...set]) {
            try {
                controller.abort(new Error('Bot stopped'))
            } catch {
                // ignore
            }
        }
        activeHttpControllers.delete(botKey)
        return
    }

    for (const [key, set] of [...activeHttpControllers.entries()]) {
        for (const controller of [...set]) {
            try {
                controller.abort(new Error('Gateway stopped'))
            } catch {
                // ignore
            }
        }
        activeHttpControllers.delete(key)
    }
}

function pushWsEvent(entry: ManagedWs, event: any) {
    const waiter = entry.waiters.shift()
    if (waiter) {
        waiter(event)
    } else {
        entry.queue.push(event)
        if (entry.queue.length > 500) {
            entry.queue.shift()
        }
    }
}

export function closeBotWebSockets(botKey?: string) {
    for (const [wsId, entry] of activeWsMap.entries()) {
        if (botKey && entry.botKey && entry.botKey !== botKey) continue
        entry.closed = true
        activeWsMap.delete(wsId)
        while (entry.waiters.length > 0) {
            const waiter = entry.waiters.shift()
            waiter?.({type: 'close', closeCode: 1000, reason: 'Bot stopped'})
        }
        try {
            entry.socket?.close?.(1000)
        } catch {
            // ignore
        }
    }
}

async function resolveWebSocketCtor(): Promise<{ ctor: any; isNodeWs: boolean } | null> {
    try {
        const wsPkg = 'ws'
        const wsMod: any = await import(wsPkg)
        const ctor = wsMod.WebSocket || wsMod.default
        if (typeof ctor === 'function') {
            return {ctor, isNodeWs: true}
        }
    } catch {
        // fallback
    }
    if (typeof (globalThis as any).WebSocket === 'function') {
        return {ctor: (globalThis as any).WebSocket, isNodeWs: false}
    }
    return null
}

/**
 * Подключает Node.js сетевые мосты (fetch + WebSocket) к экземпляру Pyodide.
 */
export function attachNodeNetworkBridges(
    py: any,
    onBotActivity?: (botKey: string) => void,
    isRunActive?: (botKey: string, runId: string) => boolean
) {
    py.globals.set('gateway_http_request', async (reqJson: string) => {
        let timer: ReturnType<typeof setTimeout> | null = null
        let botKey = ''
        let controller: AbortController | null = null
        try {
            const req = JSON.parse(String(reqJson || '{}'))
            botKey = String(req.botKey || '')
            const runId = String(req.runId || '')

            if (botKey && runId && isRunActive && !isRunActive(botKey, runId)) {
                return JSON.stringify({
                    ok: false,
                    stale: true,
                    error: 'Bot instance was stopped or replaced',
                })
            }

            if (botKey && onBotActivity) {
                onBotActivity(botKey)
            }
            const method = String(req.method || 'GET').toUpperCase()
            const url = String(req.url || '')

            const headers: Record<string, string> = {}
            for (const [key, val] of Object.entries(req.headers || {})) {
                if (val !== undefined && val !== null) {
                    headers[key] = String(val)
                }
            }

            if (!Object.keys(headers).some(k => k.toLowerCase() === 'user-agent')) {
                headers['User-Agent'] = 'MoloFlow-Gateway/2.1'
            }

            let body: any = undefined

            if (Array.isArray(req.multipartFields) && req.multipartFields.length > 0) {
                for (const key of Object.keys(headers)) {
                    if (key.toLowerCase() === 'content-type') {
                        delete headers[key]
                    }
                }
                const formData = new FormData()
                for (const field of req.multipartFields) {
                    if (field.isFile) {
                        const buf = Buffer.from(String(field.base64 || ''), 'base64')
                        const blob = new Blob([buf], {
                            type: field.contentType || 'application/octet-stream',
                        })
                        formData.append(String(field.name), blob, String(field.filename || field.name))
                    } else {
                        formData.append(String(field.name), String(field.value ?? ''))
                    }
                }
                body = formData
            } else if (req.bodyBase64) {
                body = Buffer.from(String(req.bodyBase64), 'base64')
            } else if (req.bodyText !== undefined && req.bodyText !== null && String(req.bodyText).length > 0) {
                body = String(req.bodyText)
            }

            const timeoutMs = Math.max(5000, Math.min(Number(req.timeoutMs) || 60000, 120000))
            controller = new AbortController()
            registerHttpController(botKey, controller)
            timer = setTimeout(() => controller?.abort(new Error(`HTTP timeout after ${timeoutMs}ms`)), timeoutMs)

            const res = await fetch(url, {
                method,
                headers,
                body: ['GET', 'HEAD'].includes(method) ? undefined : body,
                redirect: req.allowRedirects === false ? 'manual' : 'follow',
                signal: controller.signal,
            })

            const arrBuf = await res.arrayBuffer()
            clearTimeout(timer)
            timer = null

            if (botKey && runId && isRunActive && !isRunActive(botKey, runId)) {
                return JSON.stringify({
                    ok: false,
                    stale: true,
                    error: 'Bot instance was stopped during request',
                })
            }

            if (botKey && onBotActivity) {
                onBotActivity(botKey)
            }
            const resHeaders: Record<string, string> = {}
            res.headers.forEach((value, key) => {
                resHeaders[key] = value
            })

            return JSON.stringify({
                ok: true,
                status: res.status,
                statusText: res.statusText || '',
                url: res.url || url,
                headers: resHeaders,
                bodyBase64: Buffer.from(arrBuf).toString('base64'),
            })
        } catch (err: any) {
            const reasonMsg = String(controller?.signal?.reason?.message || err?.message || err || '')
            if (reasonMsg.includes('Bot stopped') || reasonMsg.includes('Gateway stopped')) {
                return JSON.stringify({
                    ok: false,
                    stale: true,
                    error: reasonMsg,
                })
            }
            return JSON.stringify({
                ok: false,
                timeout: err?.name === 'TimeoutError' || err?.name === 'AbortError' || reasonMsg.includes('timeout'),
                error: err?.message || String(err),
            })
        } finally {
            if (timer) clearTimeout(timer)
            if (controller) unregisterHttpController(botKey, controller)
        }
    })

    py.globals.set('gateway_http_post', async (url: string, bodyText: string, headersJson?: string) => {
        try {
            const headers: Record<string, string> = headersJson
                ? JSON.parse(String(headersJson))
                : {'Content-Type': 'application/json'}

            const res = await fetch(String(url), {
                method: 'POST',
                headers,
                body: String(bodyText ?? ''),
                signal: AbortSignal.timeout(30000),
            })
            return await res.text()
        } catch (err: any) {
            return JSON.stringify({ok: false, error: err?.message || String(err)})
        }
    })

    py.globals.set('gateway_ws_connect', async (cfgJson: string) => {
        const cfg = JSON.parse(String(cfgJson || '{}'))
        const bKey = String(cfg.botKey || '')
        const rId = String(cfg.runId || '')
        if (bKey && rId && isRunActive && !isRunActive(bKey, rId)) {
            return JSON.stringify({ok: false, stale: true, error: 'Bot instance stopped'})
        }

        const resolved = await resolveWebSocketCtor()
        if (!resolved) {
            return JSON.stringify({ok: false, error: 'WebSocket недоступен'})
        }

        const wsId = crypto.randomUUID()
        const {ctor, isNodeWs} = resolved

        return await new Promise<string>((resolve) => {
            let settled = false
            const finish = (payload: any) => {
                if (!settled) {
                    settled = true
                    clearTimeout(connectTimer)
                    resolve(JSON.stringify(payload))
                }
            }

            const connectTimer = setTimeout(() => {
                const existing = activeWsMap.get(wsId)
                if (existing) {
                    existing.closed = true
                    activeWsMap.delete(wsId)
                    try {
                        existing.socket?.terminate?.()
                        existing.socket?.close?.()
                    } catch {
                        // ignore
                    }
                }
                finish({ok: false, error: 'WebSocket connect timeout'})
            }, 25000)

            try {
                let socket: any
                if (isNodeWs) {
                    const wsOpts: Record<string, any> = {handshakeTimeout: 20000}
                    if (cfg.headers && Object.keys(cfg.headers).length > 0) {
                        wsOpts.headers = cfg.headers
                    }
                    socket = cfg.protocols?.length
                        ? new ctor(String(cfg.url), cfg.protocols, wsOpts)
                        : new ctor(String(cfg.url), wsOpts)
                } else {
                    socket = cfg.protocols?.length
                        ? new ctor(String(cfg.url), cfg.protocols)
                        : new ctor(String(cfg.url))
                }

                const entry: ManagedWs = {
                    socket,
                    botKey: bKey,
                    queue: [],
                    waiters: [],
                    closed: false,
                }
                activeWsMap.set(wsId, entry)

                const onOpen = () => finish({ok: true, wsId})

                const onMessage = async (event: any, isBinaryFlag?: boolean) => {
                    if (entry.botKey && onBotActivity) onBotActivity(entry.botKey)
                    try {
                        const data = event?.data !== undefined ? event.data : event
                        if (typeof data === 'string') {
                            pushWsEvent(entry, {type: 'text', data})
                        } else if (Buffer.isBuffer(data)) {
                            if (isBinaryFlag === false) {
                                pushWsEvent(entry, {type: 'text', data: data.toString('utf8')})
                            } else {
                                pushWsEvent(entry, {type: 'binary', data: data.toString('base64')})
                            }
                        } else if (data instanceof ArrayBuffer) {
                            pushWsEvent(entry, {type: 'binary', data: Buffer.from(data).toString('base64')})
                        } else if (ArrayBuffer.isView(data)) {
                            pushWsEvent(entry, {
                                type: 'binary',
                                data: Buffer.from(data.buffer, data.byteOffset, data.byteLength).toString('base64'),
                            })
                        } else if (data && typeof data.arrayBuffer === 'function') {
                            const ab = await data.arrayBuffer()
                            pushWsEvent(entry, {type: 'binary', data: Buffer.from(ab).toString('base64')})
                        } else {
                            pushWsEvent(entry, {type: 'text', data: String(data)})
                        }
                    } catch (err: any) {
                        pushWsEvent(entry, {type: 'error', error: err?.message || 'WS message decode error'})
                    }
                }

                const onClose = (event: any) => {
                    entry.closed = true
                    activeWsMap.delete(wsId)
                    const closeCode = event?.code || 1000
                    const reason = event?.reason || ''
                    if (!settled) {
                        finish({ok: false, error: `WebSocket closed before open (${closeCode}) ${reason}`.trim()})
                    } else {
                        pushWsEvent(entry, {type: 'close', closeCode, reason})
                    }
                }

                const onError = (err: any) => {
                    const msg = err?.message || 'WebSocket error'
                    entry.closed = true
                    activeWsMap.delete(wsId)
                    if (!settled) {
                        finish({ok: false, error: msg})
                    } else {
                        pushWsEvent(entry, {type: 'error', error: msg})
                    }
                }

                if (typeof socket.on === 'function') {
                    socket.on('open', onOpen)
                    socket.on('message', (data: any, isBinary: boolean) => {
                        void onMessage(data, isBinary)
                    })
                    socket.on('close', (code: number, reason: Buffer) => {
                        onClose({code, reason: reason?.toString?.() || ''})
                    })
                    socket.on('error', onError)
                } else if (typeof socket.addEventListener === 'function') {
                    socket.addEventListener('open', onOpen)
                    socket.addEventListener('message', (ev: any) => {
                        void onMessage(ev)
                    })
                    socket.addEventListener('close', onClose)
                    socket.addEventListener('error', onError)
                }
            } catch (err: any) {
                finish({ok: false, error: err?.message || String(err)})
            }
        })
    })

    py.globals.set('gateway_ws_send', async (wsId: string, kind: string, payload: string) => {
        const entry = activeWsMap.get(String(wsId))
        if (!entry || entry.closed) return
        try {
            if (kind === 'binary') entry.socket.send(Buffer.from(String(payload), 'base64'))
            else entry.socket.send(String(payload))
        } catch (err: any) {
            entry.closed = true
            activeWsMap.delete(String(wsId))
            pushWsEvent(entry, {type: 'error', error: err?.message || 'WS send failed'})
        }
    })

    py.globals.set('gateway_ws_recv', async (wsId: string, timeoutMs?: number) => {
        const entry = activeWsMap.get(String(wsId))
        if (!entry) return JSON.stringify({type: 'close', closeCode: 1000, reason: ''})
        if (entry.queue.length > 0) return JSON.stringify(entry.queue.shift())
        if (entry.closed) return JSON.stringify({type: 'close', closeCode: 1000, reason: ''})

        const ms = Number(timeoutMs) || 0
        const event = await new Promise<any>((resolve) => {
            let timer: ReturnType<typeof setTimeout> | null = null
            const wrapped = (ev: any) => {
                if (timer) clearTimeout(timer)
                resolve(ev)
            }
            entry.waiters.push(wrapped)
            if (ms > 0) {
                timer = setTimeout(() => {
                    const idx = entry.waiters.indexOf(wrapped)
                    if (idx !== -1) entry.waiters.splice(idx, 1)
                    resolve({type: 'timeout'})
                }, ms)
            }
        })
        return JSON.stringify(event)
    })

    py.globals.set('gateway_ws_close', async (wsId: string, code: number) => {
        const entry = activeWsMap.get(String(wsId))
        if (!entry) return
        entry.closed = true
        activeWsMap.delete(String(wsId))
        while (entry.waiters.length > 0) {
            const waiter = entry.waiters.shift()
            waiter?.({type: 'close', closeCode: code || 1000, reason: ''})
        }
        try {
            entry.socket.close(code || 1000)
        } catch {
            // ignore
        }
    })
}