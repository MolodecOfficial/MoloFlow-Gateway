// src/plugins/executor.ts
import vm from 'node:vm'
import {ObjectId} from 'mongodb'
import {getTenantDb} from '../database/mongo.js'
import {executeGatewayMoloDbOp} from '../routes/molodb.js'
import {extractModuleEnv} from './envParser.js'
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

function stripExportsAndImports(rawCode: string): string {
    return rawCode
        .replace(/^\s*import\s+[^;\n]*?from\s+['"][^'"]*['"]\s*;?\s*$/gm, '')
        .replace(/^\s*import\s+['"][^'"]*['"]\s*;?\s*$/gm, '')
        .replace(/^\s*export\s+default\s+/gm, '')
        .replace(/^\s*export\s+(async\s+function|function|class|const|let|var)/gm, '$1')
        .replace(/^\s*export\s*\{[^}]*\}\s*;?\s*$/gm, '')
}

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
        const runningBot = getGatewayBotStatus(enterpriseId, moduleId)
        if (runningBot?.running) {
            return {
                executed: true,
                status: 200,
                data: {
                    type: 'python_bot_daemon',
                    ...runningBot,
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

        if (isBot) {
            if (action === 'stop') {
                await stopGatewayPythonBot(enterpriseId, moduleId)
                return {executed: true, status: 200, data: {status: 'stopped', module: bundle.name}}
            }
            if (action === 'restart') {
                const p = startGatewayPythonBot(bundle, slug || bundle.fileName, file)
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
                const p = startGatewayPythonBot(bundle, slug || bundle.fileName, file)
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
    let rawCode = ''
    if (file && Array.isArray(moduleDoc?.files)) {
        const foundFile = moduleDoc.files.find(
            (f: any) => f.isServerFile && (f.name === file || f.path === file || f.name === `${file}.ts` || f.name === `${file}.js`)
        )
        if (foundFile?.code) rawCode = String(foundFile.code)
    }

    if (!rawCode && moduleDoc?.code) {
        rawCode = String(moduleDoc.code)
    }

    if (!rawCode.trim()) {
        return {executed: false}
    }

    const code = stripExportsAndImports(rawCode)
    const moduleEnv = extractModuleEnv(moduleDoc?.files || moduleBundle?.files || [])
    const sandboxProcess = {env: {...moduleEnv}}
    const dotenvStub = {config: () => ({parsed: {...moduleEnv}})}
    const db = createGatewayDbClient(enterpriseId)
    const useMoloDb = (name: string) => db(name)
    const noop = () => {}
    const noopLogger = () => ({addLog: noop, info: noop, success: noop, warn: noop, warning: noop, error: noop, debug: noop})

    const exportsObj: Record<string, any> = {}
    const wrappedCode = `
      (async function(exports, module, context, moduleData, console, useLogger, useWindowManager, useNotifications, fetch, Buffer, setTimeout, clearTimeout, db, useMoloDb, process, dotenv, env) {
        ${code}
        if (typeof handler === 'function') return await handler(context);
        if (typeof main === 'function') return await main(context);
        if (typeof run === 'function') return await run(context);
        return exports;
      })
    `

    const script = new vm.Script(wrappedCode)
    const fn = script.runInThisContext()

    const rawResult = await fn(
        exportsObj,
        {exports: exportsObj},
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
    )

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
