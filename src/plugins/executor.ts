// src/plugins/executor.ts
import vm from 'node:vm'
import {ObjectId} from 'mongodb'
import {getTenantDb} from '../database/mongo.js'
import {executeGatewayMoloDbOp} from '../routes/molodb.js'
import {isGatewayLeader} from './clusterManager.js'
import {
    getGatewayBotStatus,
    isBotPythonCode,
    loadModuleBundleFromDb,
    mergeBundleWithVendor,
    runPythonScriptOnce,
    startGatewayPythonBot,
    stopGatewayPythonBot
} from './pythonManager.js'

const stripSuccess = ({success, ...rest}: any) => rest

function createGatewayDbClient(enterpriseId: string) {
    const buildCollectionApi = (dbName: string, colName: string) => {
        const cleanCol = colName.replace(/^dir_/, '')

        const runOp = async (op: string, params: any = {}) => {
            const res: any = await executeGatewayMoloDbOp(enterpriseId, dbName, cleanCol, {
                op,
                ...params,
            })
            if (res && res.success === false) {
                throw new Error(res.message || `MoloDB error on ${dbName}.${cleanCol}.${op}`)
            }
            return res || {}
        }

        const target = (t: any) => (typeof t === 'string' ? {id: t} : {filter: t ?? {}})

        return {
            find: async (filter: any = {}, o: any = {}) => (await runOp('find', {
                filter,
                ...o,
                withTotal: false,
            })).items ?? [],
            page: async (filter: any = {}, o: any = {}) => stripSuccess(await runOp('find', {filter, ...o})),
            findOne: async (filter: any = {}, o: any = {}) => (await runOp('findOne', {filter, ...o})).item ?? null,
            get: async (id: string) => (await runOp('get', {id})).item ?? null,
            count: async (filter: any = {}) => (await runOp('count', {filter})).count ?? 0,
            insert: async (doc: any) => (await runOp('insert', {doc})).item ?? null,
            insertMany: async (docs: any[]) => (await runOp('insertMany', {docs})).items ?? [],
            update: async (t: any, patch: any = {}, o: any = {}) =>
                stripSuccess(await runOp('update', {...target(t), patch, ...o})),
            delete: async (t: any, o: any = {}) =>
                stripSuccess(await runOp('delete', {...target(t), ...o})),
            clear: async () =>
                stripSuccess(await runOp('delete', {filter: {}, many: true, all: true})),
        }
    }

    return (dbName: string) => {
        const collection = (name: string) => buildCollectionApi(dbName, name)
        return new Proxy({collection} as Record<string, any>, {
            get: (t, prop: string) => (prop in t ? t[prop] : typeof prop === 'string' ? collection(prop) : undefined),
        })
    }
}

function stripExportsAndImports(rawCode: string): string {
    return rawCode
        .replace(/^\s*import\s+[^;\n]*?from\s+['"][^'"]*['"]\s*;?\s*$/gm, '')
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

    const tenantDb = await getTenantDb(enterpriseId)
    const moduleDoc: any = await tenantDb.collection('modules').findOne({
        _id: new ObjectId(moduleId),
        isActive: {$ne: false},
    })

    const format = moduleDoc?.format || moduleBundle?.format
    if (!format) return {executed: false}

    // ── ВЫПОЛНЕНИЕ PYTHON-СКРИПТОВ И БОТОВ НА GATEWAY ──
    if (format === 'py') {
        const freshBundle = await loadModuleBundleFromDb(enterpriseId, moduleId)
        const bundle = mergeBundleWithVendor(freshBundle, moduleBundle)
        if (!bundle) return {executed: false}

        const action = String(context?.query?.action || context?.body?.action || '').toLowerCase()
        const isBot = isBotPythonCode(bundle.code, bundle.files)

        if (isBot) {
            if (action === 'stop') {
                await stopGatewayPythonBot(enterpriseId, moduleId)
                return {executed: true, status: 200, data: {status: 'stopped', module: bundle.name}}
            }

            if (action === 'restart') {
                if (!isGatewayLeader()) {
                    return {executed: true, status: 503, data: {error: 'Gateway node is in standby mode'}}
                }
                const st = await startGatewayPythonBot(bundle, slug || bundle.fileName, file, {isRestart: true})
                return {
                    executed: true,
                    status: 200,
                    data: {status: st.status, pid: st.pid, module: bundle.name, logs: st.logs.slice(-30)},
                }
            }

            let status = getGatewayBotStatus(enterpriseId, moduleId)
            if (!status || !status.running) {
                if (!isGatewayLeader()) {
                    return {executed: true, status: 503, data: {error: 'Gateway node is in standby mode'}}
                }
                await startGatewayPythonBot(bundle, slug || bundle.fileName, file)
                status = getGatewayBotStatus(enterpriseId, moduleId)
            }

            return {
                executed: true,
                status: 200,
                data: {
                    type: 'python_bot_daemon',
                    ...status,
                },
            }
        }

        // Обычный запрос-ответный Python-скрипт
        const pyRes = await runPythonScriptOnce(bundle, context, file)
        if (!pyRes.ok) {
            return {
                executed: true,
                status: 500,
                data: {error: pyRes.error, logs: pyRes.logs},
            }
        }
        return {
            executed: true,
            status: 200,
            data: pyRes.result ?? {ok: true, logs: pyRes.logs},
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
    const db = createGatewayDbClient(enterpriseId)
    const useMoloDb = (name: string) => db(name)
    const noopLogger = () => ({
        addLog: () => {
        },
        info: () => {
        },
        success: () => {
        },
        warn: () => {
        },
        warning: () => {
        },
        error: () => {
        },
        debug: () => {
        },
    })

    const exportsObj: Record<string, any> = {}
    const wrappedCode = `
      (async function(exports, module, context, moduleData, console, useLogger, useWindowManager, useNotifications, fetch, Buffer, setTimeout, clearTimeout, db, useMoloDb) {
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
        () => ({
            openWindow: () => {
            }
        }),
        () => ({
            info: () => {
            }, success: () => {
            }, warning: () => {
            }, error: () => {
            }
        }),
        fetch,
        Buffer,
        setTimeout,
        clearTimeout,
        db,
        useMoloDb
    )

    if (rawResult && typeof rawResult === 'object' && 'body' in rawResult) {
        return {
            executed: true,
            status: typeof rawResult.status === 'number' ? rawResult.status : 200,
            headers: rawResult.headers,
            data: rawResult.body,
        }
    }

    return {
        executed: true,
        status: 200,
        data: rawResult,
    }
}