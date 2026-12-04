// src/plugins/executor.ts
import vm from 'node:vm'
import {type Db, ObjectId} from 'mongodb'
import {getTenantDb} from '../database/mongo.js'
import {
    getGatewayBotStatus,
    isBotPythonCode,
    loadModuleBundleFromDb,
    mergeBundleWithVendor,
    runPythonScriptOnce,
    startGatewayPythonBot,
    stopGatewayPythonBot
} from './pythonManager.js'

const DIRECTORY_ROOT_KEYS = new Set([
    '_id', 'id', 'title', 'code', 'description',
    'parentId', 'directorySlug', 'enterpriseId',
    'createdAt', 'updatedAt', 'departmentKey'
])

function flattenDirectoryItem(doc: any) {
    if (!doc) return null
    const attrs = doc.attributes && typeof doc.attributes === 'object' ? doc.attributes : {}
    return {
        ...doc,
        ...attrs,
        _id: String(doc._id),
        title: doc.title || '',
        code: doc.code || '',
        description: doc.description || '',
        createdAt: doc.createdAt,
        updatedAt: doc.updatedAt
    }
}

function flattenMoloRecord(doc: any) {
    if (!doc) return null
    return {
        _id: String(doc._id),
        ...(doc.data || {}),
        createdAt: doc.createdAt,
        updatedAt: doc.updatedAt
    }
}

function toId(val: any) {
    if (typeof val === 'string' && /^[a-f0-9]{24}$/i.test(val)) {
        return new ObjectId(val)
    }
    return val
}

function createGatewayDbClient(tenantDb: Db, enterpriseId: string) {
    const buildCollectionApi = (dbName: string, colName: string) => {
        const cleanCol = colName.replace(/^dir_/, '')

        const runOp = async (op: string, params: any = {}) => {
            const limit = Math.min(Math.max(Number(params.limit) || 50, 1), 10000)
            const skip = Math.max(Number(params.skip) || 0, 0)

            // 1. Справочники предприятия (db('directories').departments и т.д.)
            if (dbName === 'directories') {
                const isDefs = cleanCol === 'directory_definitions'
                const collection = tenantDb.collection(isDefs ? 'directory_definitions' : 'directory_items')

                const filter: Record<string, any> = isDefs ? {} : {directorySlug: cleanCol}
                const rawFilter = params.filter && typeof params.filter === 'object' ? params.filter : {}

                for (const [k, v] of Object.entries(rawFilter)) {
                    if (k === '_id') filter._id = toId(v)
                    else if (!isDefs && !DIRECTORY_ROOT_KEYS.has(k) && !k.startsWith('attributes.')) {
                        filter[`attributes.${k}`] = v
                    } else {
                        filter[k] = v
                    }
                }

                if (params.search && typeof params.search === 'string' && params.search.trim()) {
                    const rx = {$regex: params.search.trim().replace(/[.*+?^${}()|[\]\\]/g, '\\$&'), $options: 'i'}
                    filter.$or = [
                        {title: rx},
                        {code: rx},
                        {description: rx},
                        {'attributes.phone': rx},
                        {'attributes.role': rx},
                        {'attributes.department': rx}
                    ]
                }

                const sortRaw = String(params.sort || '-createdAt')
                const desc = sortRaw.startsWith('-')
                const sortField = desc ? sortRaw.slice(1) : sortRaw
                const actualSortKey = !isDefs && !DIRECTORY_ROOT_KEYS.has(sortField)
                    ? `attributes.${sortField}`
                    : (sortField || 'createdAt')
                const sort: Record<string, 1 | -1> = {[actualSortKey]: desc ? -1 : 1}

                if (op === 'find') {
                    const docs = await collection.find(filter).sort(sort).skip(skip).limit(limit).toArray()
                    const items = docs.map(d => isDefs ? {...d, _id: String(d._id)} : flattenDirectoryItem(d))
                    const total = params.withTotal === false ? undefined : await collection.countDocuments(filter)
                    return {items, total, limit, skip}
                }
                if (op === 'findOne') {
                    const doc = await collection.findOne(filter, {sort})
                    return {item: doc ? (isDefs ? {...doc, _id: String(doc._id)} : flattenDirectoryItem(doc)) : null}
                }
                if (op === 'get') {
                    const doc = await collection.findOne({...filter, _id: toId(params.id)})
                    return {item: doc ? (isDefs ? {...doc, _id: String(doc._id)} : flattenDirectoryItem(doc)) : null}
                }
                if (op === 'count') {
                    return {count: await collection.countDocuments(filter)}
                }
                if (op === 'insert') {
                    const input = {...(params.doc || {})}
                    delete input._id
                    const attrs: Record<string, any> = input.attributes && typeof input.attributes === 'object' ? {...input.attributes} : {}
                    for (const [k, v] of Object.entries(input)) {
                        if (!DIRECTORY_ROOT_KEYS.has(k) && k !== 'attributes') {
                            attrs[k] = v
                            delete input[k]
                        }
                    }
                    const now = new Date()
                    const docToInsert = {
                        _id: new ObjectId(),
                        enterpriseId,
                        directorySlug: cleanCol,
                        title: input.title || '',
                        code: input.code || '',
                        description: input.description || '',
                        attributes: attrs,
                        createdAt: now,
                        updatedAt: now
                    }
                    await collection.insertOne(docToInsert)
                    return {item: flattenDirectoryItem(docToInsert)}
                }
            }

            // 2. Пространство файлов (db('workspace'))
            if (dbName === 'workspace' && ['workspace_documents', 'workspace_folders', 'workspace_versions'].includes(cleanCol)) {
                const collection = tenantDb.collection(cleanCol)
                const filter: Record<string, any> = {...(params.filter || {})}
                if (filter._id) filter._id = toId(filter._id)

                if (op === 'find') {
                    const docs = await collection.find(filter).skip(skip).limit(limit).toArray()
                    return {items: docs.map(d => ({...d, _id: String(d._id)})), limit, skip}
                }
                if (op === 'findOne') {
                    const doc = await collection.findOne(filter)
                    return {item: doc ? {...doc, _id: String(doc._id)} : null}
                }
                if (op === 'get') {
                    const doc = await collection.findOne({_id: toId(params.id)})
                    return {item: doc ? {...doc, _id: String(doc._id)} : null}
                }
                if (op === 'count') {
                    return {count: await collection.countDocuments(filter)}
                }
            }

            // 3. Системная коллекция модулей (db('company').modules)
            if (dbName === 'company' && cleanCol === 'modules') {
                const collection = tenantDb.collection('modules')
                const filter: Record<string, any> = {...(params.filter || {})}
                if (filter._id) filter._id = toId(filter._id)

                if (op === 'find') {
                    const docs = await collection.find(filter).skip(skip).limit(limit).toArray()
                    return {items: docs.map(d => ({...d, _id: String(d._id)})), limit, skip}
                }
                if (op === 'findOne' || op === 'get') {
                    const q = op === 'get' ? {_id: toId(params.id)} : filter
                    const doc = await collection.findOne(q)
                    return {item: doc ? {...doc, _id: String(doc._id)} : null}
                }
                if (op === 'count') {
                    return {count: await collection.countDocuments(filter)}
                }
            }

            // 4. Пользовательские таблицы MoloDB (molo_records)
            const recordsCol = tenantDb.collection('molo_records')
            const baseFilter: Record<string, any> = {enterpriseId, db: dbName, col: cleanCol}
            const rawFilter = params.filter && typeof params.filter === 'object' ? params.filter : {}

            for (const [k, v] of Object.entries(rawFilter)) {
                if (k === '_id') baseFilter._id = toId(v)
                else if (k === 'createdAt' || k === 'updatedAt') baseFilter[k] = v
                else baseFilter[`data.${k}`] = v
            }

            const sortRaw = String(params.sort || '-createdAt')
            const desc = sortRaw.startsWith('-')
            const sortField = desc ? sortRaw.slice(1) : sortRaw
            const sortKey = ['_id', 'createdAt', 'updatedAt'].includes(sortField) ? sortField : `data.${sortField}`
            const sort: Record<string, 1 | -1> = {[sortKey]: desc ? -1 : 1}

            if (op === 'find') {
                const docs = await recordsCol.find(baseFilter).sort(sort).skip(skip).limit(limit).toArray()
                const total = params.withTotal === false ? undefined : await recordsCol.countDocuments(baseFilter)
                return {items: docs.map(flattenMoloRecord), total, limit, skip}
            }
            if (op === 'findOne') {
                const doc = await recordsCol.findOne(baseFilter, {sort})
                return {item: flattenMoloRecord(doc)}
            }
            if (op === 'get') {
                const doc = await recordsCol.findOne({...baseFilter, _id: toId(params.id)})
                return {item: flattenMoloRecord(doc)}
            }
            if (op === 'count') {
                return {count: await recordsCol.countDocuments(baseFilter)}
            }
            if (op === 'insert') {
                const now = new Date()
                const doc = {
                    _id: new ObjectId(),
                    enterpriseId,
                    db: dbName,
                    col: cleanCol,
                    data: params.doc || {},
                    createdAt: now,
                    updatedAt: now
                }
                await recordsCol.insertOne(doc)
                return {item: flattenMoloRecord(doc)}
            }

            return {items: []}
        }

        const target = (t: any) => (typeof t === 'string' ? {id: t} : {filter: t ?? {}})

        return {
            find: async (filter: any = {}, o: any = {}) => (await runOp('find', {
                filter, ...o,
                withTotal: false
            })).items,
            page: async (filter: any = {}, o: any = {}) => await runOp('find', {filter, ...o}),
            findOne: async (filter: any = {}, o: any = {}) => (await runOp('findOne', {filter, ...o})).item,
            get: async (id: string) => (await runOp('get', {id})).item,
            count: async (filter: any = {}) => (await runOp('count', {filter})).count,
            insert: async (doc: any) => (await runOp('insert', {doc})).item,
            update: async (t: any, patch: any = {}, o: any = {}) => await runOp('update', {...target(t), patch, ...o}),
            delete: async (t: any, o: any = {}) => await runOp('delete', {...target(t), ...o})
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

        // Обычный запрос-ответный Python-скрипт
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
    const db = createGatewayDbClient(tenantDb, enterpriseId)
    const useMoloDb = (name: string) => db(name)
    const noopLogger = () => ({
        addLog: () => {
        }, info: () => {
        }, success: () => {
        },
        warn: () => {
        }, warning: () => {
        }, error: () => {
        }, debug: () => {
        }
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
            data: rawResult.body
        }
    }

    return {
        executed: true,
        status: 200,
        data: rawResult
    }
}