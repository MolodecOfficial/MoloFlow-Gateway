// src/plugins/executor.ts
import path from 'node:path'
import vm from 'node:vm'
import {createRequire} from 'node:module'
import {ObjectId} from 'mongodb'
import {type GatewayModuleBundle, getEndpoints, getTenantDb} from '../database/mongo.js'
import {executeGatewayMoloDbOp} from '../routes/molodb.js'
import {extractModuleEnv} from './envParser.js'
import {
    ALLOWED_NODE_BUILTINS,
    BLOCKED_MODULES,
    normalizeRelPath,
    resolveModuleSubfile,
    transformEsmToSandboxCjs
} from './esmTransform.js'
import {getGatewayJsBotStatus, isJsBotCode, startGatewayJsBot, stopGatewayJsBot} from './jsBotManager.js'
import {ensureModuleNpmDeps} from './npmDeps.js'
import {
    getGatewayBotStatus,
    isBotPythonCode,
    loadModuleBundleFromDb,
    mergeBundleWithVendor,
    runPythonScriptOnce,
    startGatewayPythonBot,
    stopGatewayPythonBot
} from './pythonManager.js'

function createGatewayDbClient(enterpriseId: string) {
    const buildCollectionApi = (dbName: string, colName: string) => {
        const target = (t: any) => (typeof t === 'string' ? {id: t} : {filter: t ?? {}})
        const call = (op: string, params: Record<string, any> = {}) =>
            executeGatewayMoloDbOp(enterpriseId, dbName, colName, {op, ...params})

        return {
            find: async (filter: any = {}, o: any = {}) => (await call('find', {filter, ...o, withTotal: false})).items,
            page: async (filter: any = {}, o: any = {}) => await call('find', {filter, ...o}),
            findOne: async (filter: any = {}, o: any = {}) => (await call('findOne', {filter, ...o})).item,
            get: async (id: string) => (await call('get', {id})).item,
            count: async (filter: any = {}) => (await call('count', {filter})).count,
            insert: async (doc: any) => (await call('insert', {doc})).item,
            insertMany: async (docs: any[]) => (await call('insertMany', {docs})).items,
            update: async (t: any, patch: any = {}, o: any = {}) => await call('update', {...target(t), patch, ...o}),
            delete: async (t: any, o: any = {}) => await call('delete', {...target(t), ...o})
        }
    }

    return (dbName: string) => {
        const collection = (name: string) => buildCollectionApi(dbName, name)
        return new Proxy({collection} as Record<string, any>, {
            get: (t, prop: string) => (prop in t ? t[prop] : typeof prop === 'string' ? collection(prop) : undefined)
        })
    }
}

async function syncGatewayEndpointState(
    enterpriseId: string,
    slug: string,
    moduleId: string,
    bundle: GatewayModuleBundle,
    enabled: boolean
) {
    try {
        const endpointsCol = await getEndpoints()
        const cleanSlug = slug || bundle.fileName
        await endpointsCol.updateOne(
            {enterpriseId, slug: cleanSlug},
            {
                $set: {
                    enterpriseId,
                    slug: cleanSlug,
                    moduleId,
                    format: bundle.format,
                    isBot: true,
                    enabled,
                    updatedAt: new Date(),
                },
                $setOnInsert: {
                    endpointId: `${enterpriseId}_${cleanSlug}`,
                    name: bundle.name,
                    createdAt: new Date(),
                },
            },
            {upsert: true}
        )
    } catch {
        // non-critical
    }
}

export {transformEsmToSandboxCjs}

export async function executeTenantEndpointModule(params: {
    enterpriseId: string
    moduleId: string
    file?: string
    slug?: string
    moduleBundle?: any
    context: Record<string, any>
}): Promise<{ executed: boolean; status?: number; headers?: Record<string, string>; data?: any }> {
    const {enterpriseId, moduleId, file, slug, moduleBundle, context} = params
    if (!enterpriseId || !moduleId || !/^[a-f0-9]{24}$/i.test(moduleId)) {
        return {executed: false}
    }

    const quickAction = String(context?.query?.action || context?.body?.action || '').toLowerCase()
    if (!quickAction) {
        const runningPyBot = getGatewayBotStatus(enterpriseId, moduleId)
        if (runningPyBot?.running) {
            return {
                executed: true,
                status: 200,
                data: {
                    type: 'python_bot_daemon',
                    ...runningPyBot,
                }
            }
        }
        const runningJsBot = getGatewayJsBotStatus(enterpriseId, moduleId)
        if (runningJsBot?.running) {
            return {
                executed: true,
                status: 200,
                data: {
                    type: 'js_bot_daemon',
                    ...runningJsBot,
                }
            }
        }
    }

    const tenantDb = await getTenantDb(enterpriseId)
    const moduleDoc: any = await tenantDb.collection('modules').findOne({
        _id: new ObjectId(moduleId),
        isActive: {$ne: false}
    })

    const format = moduleDoc?.format || moduleBundle?.format
    if (!format) return {executed: false}

    // ── ВЫПОЛНЕНИЕ PYTHON-СКРИПТОВ И БОТОВ НА GATEWAY ──
    if (format === 'py') {
        const fresh = await loadModuleBundleFromDb(enterpriseId, moduleId)
        const bundle = mergeBundleWithVendor(fresh, moduleBundle)
        if (!bundle) return {executed: false}

        const action = String(context?.query?.action || context?.body?.action || '').toLowerCase()
        const isBot = isBotPythonCode(bundle.code, bundle.files)
        const resolvedSlug = slug || bundle.fileName

        if (isBot) {
            if (action === 'stop') {
                await stopGatewayPythonBot(enterpriseId, moduleId)
                await syncGatewayEndpointState(enterpriseId, resolvedSlug, moduleId, bundle, false)
                return {executed: true, status: 200, data: {status: 'stopped', module: bundle.name}}
            }
            if (action === 'restart') {
                await syncGatewayEndpointState(enterpriseId, resolvedSlug, moduleId, bundle, true)
                const p = startGatewayPythonBot(bundle, resolvedSlug, file)
                p.catch(() => {
                })
                await Promise.race([p, new Promise(r => setTimeout(r, 3000))])
                const st = getGatewayBotStatus(enterpriseId, moduleId)
                return {
                    executed: true,
                    status: 200,
                    data: {
                        type: 'python_bot_daemon',
                        ...st,
                        module: bundle.name,
                    }
                }
            }

            let status = getGatewayBotStatus(enterpriseId, moduleId)
            if (!status || !status.running) {
                await syncGatewayEndpointState(enterpriseId, resolvedSlug, moduleId, bundle, true)
                const p = startGatewayPythonBot(bundle, resolvedSlug, file)
                p.catch(() => {
                })
                await Promise.race([p, new Promise(r => setTimeout(r, 3000))])
                status = getGatewayBotStatus(enterpriseId, moduleId)
            }

            return {
                executed: true,
                status: 200,
                data: {
                    type: 'python_bot_daemon',
                    ...status
                }
            }
        }

        const pyRes = await runPythonScriptOnce(bundle, context, file)
        if (!pyRes.ok) {
            return {
                executed: true,
                status: 500,
                data: {error: pyRes.error, logs: pyRes.logs}
            }
        }
        return {
            executed: true,
            status: 200,
            data: pyRes.result ?? {ok: true, logs: pyRes.logs}
        }
    }

    if (format !== 'js' && format !== 'ts') {
        return {executed: false}
    }

    // ── ВЫПОЛНЕНИЕ JS / TS МОДУЛЕЙ ──
    const moduleFiles: any[] = Array.isArray(moduleDoc?.files)
        ? moduleDoc.files
        : (Array.isArray(moduleBundle?.files) ? moduleBundle.files : [])

    let rawCode = ''
    let entryPath = 'index.js'
    if (file && moduleFiles.length) {
        const matchByName = (f: any) =>
            f.name === file || f.path === file || f.name === `${file}.ts` || f.name === `${file}.js`
        const foundFile =
            moduleFiles.find((f: any) => f.isServerFile && matchByName(f)) ||
            moduleFiles.find(matchByName)
        if (foundFile?.code) {
            rawCode = String(foundFile.code)
            entryPath = normalizeRelPath(foundFile.path || foundFile.name || 'index.js')
        }
    }

    if (!rawCode && moduleDoc?.code) {
        rawCode = String(moduleDoc.code)
    }

    if (!rawCode.trim()) {
        return {executed: false}
    }

    // ── ДОЛГОЖИВУЩИЕ JS / TS БОТЫ В WORKER THREADS ──
    if (isJsBotCode(rawCode, moduleFiles)) {
        const fresh = await loadModuleBundleFromDb(enterpriseId, moduleId)
        const bundle = mergeBundleWithVendor(fresh, moduleBundle)
        if (bundle) {
            const resolvedSlug = slug || bundle.fileName
            const action = String(context?.query?.action || context?.body?.action || '').toLowerCase()
            if (action === 'stop') {
                await stopGatewayJsBot(enterpriseId, moduleId)
                await syncGatewayEndpointState(enterpriseId, resolvedSlug, moduleId, bundle, false)
                return {executed: true, status: 200, data: {status: 'stopped', module: bundle.name}}
            }
            if (action === 'restart') {
                await syncGatewayEndpointState(enterpriseId, resolvedSlug, moduleId, bundle, true)
                const p = startGatewayJsBot(bundle, resolvedSlug, file)
                p.catch(() => {})
                await Promise.race([p, new Promise(r => setTimeout(r, 2000))])
                const st = getGatewayJsBotStatus(enterpriseId, moduleId)
                return {
                    executed: true,
                    status: 200,
                    data: {type: 'js_bot_daemon', ...st, module: bundle.name}
                }
            }

            let status = getGatewayJsBotStatus(enterpriseId, moduleId)
            if (!status || !status.running) {
                await syncGatewayEndpointState(enterpriseId, resolvedSlug, moduleId, bundle, true)
                const p = startGatewayJsBot(bundle, resolvedSlug, file)
                p.catch(() => {})
                await Promise.race([p, new Promise(r => setTimeout(r, 2000))])
                status = getGatewayJsBotStatus(enterpriseId, moduleId)
            }
            return {
                executed: true,
                status: 200,
                data: {type: 'js_bot_daemon', ...status}
            }
        }
    }

    const code = transformEsmToSandboxCjs(rawCode)
    const depsDir = await ensureModuleNpmDeps(
        `${enterpriseId}_${moduleId}`,
        moduleDoc?.dependencies || moduleBundle?.dependencies,
        false
    )
    const moduleEnv = extractModuleEnv(moduleFiles)
    const sandboxProcess = {env: {...moduleEnv}}
    const dotenvStub = {config: () => ({parsed: {...moduleEnv}})}
    const db = createGatewayDbClient(enterpriseId)
    const useMoloDb = (name: string) => db(name)
    const noop = () => {}
    const noopLogger = () => ({addLog: noop, info: noop, success: noop, warn: noop, warning: noop, error: noop, debug: noop})

    const hostRequire = createRequire(import.meta.url)
    const modRequire = depsDir ? createRequire(path.join(depsDir, 'package.json')) : null
    const localCache = new Map<string, any>()

    const buildRequire = (currentFile: string) => {
        const req = (mod: string): any => {
            const rawMod = String(mod || '').trim()
            if (rawMod === 'dotenv' || rawMod === 'dotenv/config') return dotenvStub

            if (rawMod.startsWith('./') || rawMod.startsWith('../')) {
                const sub = resolveModuleSubfile(rawMod, currentFile, moduleFiles)
                if (!sub) throw new Error(`Файл модуля не найден: ${rawMod}`)
                const subKey = normalizeRelPath(sub.path || sub.name)
                if (localCache.has(subKey)) return localCache.get(subKey).exports

                if (sub.format === 'json' || subKey.endsWith('.json')) {
                    const parsed = JSON.parse(String(sub.code || '{}'))
                    localCache.set(subKey, {exports: parsed})
                    return parsed
                }

                const subMod: {exports: Record<string, any>} = {exports: {}}
                localCache.set(subKey, subMod)
                const subCode = transformEsmToSandboxCjs(String(sub.code || ''))
                const subFn = new vm.Script(`(function(exports, require, module, process, dotenv, env, db, useMoloDb, console, fetch, Buffer) {\n${subCode}\n})`).runInThisContext()
                subFn(subMod.exports, buildRequire(subKey), subMod, sandboxProcess, dotenvStub, {...moduleEnv}, db, useMoloDb, console, fetch, Buffer)
                return subMod.exports
            }

            const cleanMod = rawMod.replace(/^node:/, '')
            if (BLOCKED_MODULES.has(cleanMod) || rawMod.startsWith('/')) {
                throw new Error(`Module ${rawMod} is not allowed in gateway sandbox`)
            }
            if (ALLOWED_NODE_BUILTINS.has(cleanMod)) {
                return hostRequire(rawMod)
            }
            if (modRequire) {
                try {
                    return modRequire(rawMod)
                } catch (err: any) {
                    if (err?.code !== 'MODULE_NOT_FOUND') throw err
                }
            }
            return hostRequire(rawMod)
        }
        return req
    }

    const hasSelfCall = (fnName: string) =>
        new RegExp(`^[ \\t]{0,2}(await\\s+)?${fnName}\\s*\\([^)]*\\)\\s*;?\\s*$`, 'm').test(code)
    const skipHandler = hasSelfCall('handler')
    const skipMain = hasSelfCall('main')
    const skipRun = hasSelfCall('run')

    const exportsObj: Record<string, any> = {}
    const moduleObj: {exports: any} = {exports: exportsObj}
    const wrappedCode = `
      (async function(exports, require, module, context, moduleData, console, useLogger, useWindowManager, useNotifications, fetch, Buffer, setTimeout, clearTimeout, db, useMoloDb, process, dotenv, env) {
        ${code}
        const exportedDefault = module.exports && typeof module.exports === 'object' && 'default' in module.exports ? module.exports.default : undefined;
        if (!${skipHandler} && typeof handler === 'function') return await handler(context);
        if (!${skipMain} && typeof main === 'function') return await main(context);
        if (!${skipRun} && typeof run === 'function') return await run(context);
        if (typeof exportedDefault === 'function') return await exportedDefault(context);
        return Object.keys(module.exports || {}).length ? module.exports : exports;
      })
    `

    const script = new vm.Script(wrappedCode)
    let timeoutHandle: ReturnType<typeof setTimeout> | null = null
    let rawResult: any
    try {
        rawResult = await Promise.race([
            script.runInThisContext()(
                exportsObj,
                buildRequire(entryPath),
                moduleObj,
                context,
                context,
                console,
                noopLogger,
                () => ({openWindow: noop}),
                () => ({info: noop, success: noop, warning: noop, error: noop}),
                fetch,
                Buffer,
                setTimeout,
                clearTimeout,
                db,
                useMoloDb,
                sandboxProcess,
                dotenvStub,
                {...moduleEnv}
            ),
            new Promise<never>((_, reject) => {
                timeoutHandle = setTimeout(() => reject(new Error('Script execution timeout (25s)')), 25_000)
            })
        ])
    } finally {
        if (timeoutHandle) clearTimeout(timeoutHandle)
    }

    if (typeof Response !== 'undefined' && rawResult instanceof Response) {
        const text = await rawResult.text()
        const headers = Object.fromEntries(rawResult.headers.entries())
        const ct = String(headers['content-type'] || '')
        let data: any = text
        if (ct.includes('application/json')) {
            try { data = JSON.parse(text) } catch {}
        }
        return {
            executed: true,
            status: rawResult.status,
            headers,
            data
        }
    }

    if (rawResult && typeof rawResult === 'object' && 'body' in rawResult) {
        return {
            executed: true,
            status: typeof rawResult.status === 'number' ? rawResult.status : 200,
            headers: rawResult.headers,
            data: rawResult.body
        }
    }

    return {
        executed: true,
        status: 200,
        data: rawResult
    }
}