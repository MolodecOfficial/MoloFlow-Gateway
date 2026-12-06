// src/routes/molodb.ts
import type {FastifyInstance, FastifyReply, FastifyRequest} from 'fastify'
import {ObjectId} from 'mongodb'
import crypto from 'node:crypto'
import {getTenantDb} from '../database/mongo.js'
import {env} from '../config/env.js'

const DIRECTORY_ROOT_KEYS = new Set([
    '_id', 'id', 'title', 'code', 'description',
    'parentId', 'directorySlug', 'enterpriseId',
    'createdAt', 'updatedAt', 'departmentKey'
])

export function createInternalDbToken(enterpriseId: string, moduleId = 'gateway'): string {
    const payload = `${enterpriseId}.${moduleId}`
    const sig = crypto.createHmac('sha256', env.GATEWAY_PUBLISH_KEY).update(payload).digest('hex')
    return `${payload}.${sig}`
}

export function verifyInternalDbToken(token: string | undefined, enterpriseId: string): boolean {
    if (!token) return false
    if (token === env.GATEWAY_PUBLISH_KEY) return true
    const parts = token.split('.')
    if (parts.length !== 3) return false
    const [entId, modId, sig] = parts
    if (entId !== enterpriseId) return false
    const expected = crypto.createHmac('sha256', env.GATEWAY_PUBLISH_KEY).update(`${entId}.${modId}`).digest('hex')
    try {
        return crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(expected))
    } catch {
        return false
    }
}

function toId(val: any) {
    if (typeof val === 'string' && /^[a-f0-9]{24}$/i.test(val)) {
        return new ObjectId(val)
    }
    return val
}

function flattenDirectoryItem(doc: any) {
    if (!doc) return null
    const rawAttrs = doc.attributes && typeof doc.attributes === 'object' ? doc.attributes : {}
    const attrs: Record<string, any> = {}
    for (const [k, v] of Object.entries(rawAttrs)) {
        if (k !== 'attributes' && k !== '__v') attrs[k] = v
    }
    return {
        ...doc,
        ...attrs,
        attributes: attrs,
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

function inferFieldType(val: any): string {
    if (typeof val === 'boolean') return 'boolean'
    if (typeof val === 'number') return 'number'
    if (val && typeof val === 'object') return 'json'
    return 'string'
}

function escapeRegex(text: string): string {
    return text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
}

async function resolveGatewayDepartmentPair(
    tenantDb: any,
    rawDept: any,
    rawKey?: any
): Promise<{ name: string; key: string }> {
    const cleanDept = String(rawDept || '').trim()
    const cleanKey = String(rawKey || '').trim()
    const orConds: any[] = []
    if (cleanKey) {
        orConds.push({key: new RegExp(`^${escapeRegex(cleanKey)}$`, 'i')})
    }
    if (cleanDept) {
        orConds.push({key: new RegExp(`^${escapeRegex(cleanDept)}$`, 'i')})
        orConds.push({name: new RegExp(`^${escapeRegex(cleanDept)}$`, 'i')})
    }
    if (orConds.length) {
        const dept: any = await tenantDb.collection('directory_departments').findOne({$or: orConds})
        if (dept?.name && dept?.key) {
            return {name: String(dept.name), key: String(dept.key)}
        }
    }
    return {name: cleanDept, key: cleanKey}
}

async function ensureMoloDatabaseSchema(tenantDb: any, enterpriseId: string, dbName: string, colName: string, sampleDoc?: Record<string, any>) {
    if (['company', 'workspace', 'directories'].includes(dbName)) return
    const moloDbs = tenantDb.collection('molodatabases')
    const existing: any = await moloDbs.findOne({name: dbName})

    const newFields = sampleDoc && typeof sampleDoc === 'object'
        ? Object.entries(sampleDoc)
            .filter(([k]) => !['_id', 'id', 'createdAt', 'updatedAt'].includes(k))
            .map(([k, v]) => ({name: k, label: k, type: inferFieldType(v), required: false}))
        : []

    if (!existing) {
        await moloDbs.insertOne({
            enterpriseId,
            name: dbName,
            title: dbName,
            description: 'Создано автоматически Python-модулем',
            collections: [{
                name: colName,
                title: colName,
                strict: false,
                fields: newFields
            }],
            createdBy: {_id: 'system', name: 'Python Bot'},
            createdAt: new Date(),
            updatedAt: new Date()
        })
        return
    }

    const cols: any[] = Array.isArray(existing.collections) ? [...existing.collections] : []
    const colIdx = cols.findIndex((c: any) => c.name === colName)
    if (colIdx === -1) {
        cols.push({
            name: colName,
            title: colName,
            strict: false,
            fields: newFields
        })
        await moloDbs.updateOne({_id: existing._id}, {$set: {collections: cols, updatedAt: new Date()}})
    } else if (newFields.length) {
        const curFields: any[] = Array.isArray(cols[colIdx].fields) ? [...cols[colIdx].fields] : []
        const known = new Set(curFields.map((f: any) => f.name))
        let changed = false
        for (const nf of newFields) {
            if (!known.has(nf.name)) {
                curFields.push(nf)
                known.add(nf.name)
                changed = true
            }
        }
        if (changed) {
            cols[colIdx] = {...cols[colIdx], fields: curFields}
            await moloDbs.updateOne({_id: existing._id}, {$set: {collections: cols, updatedAt: new Date()}})
        }
    }
}

export async function executeGatewayMoloDbOp(
    enterpriseId: string,
    dbName: string,
    colName: string,
    body: any
) {
    const tenantDb = await getTenantDb(enterpriseId)
    const op = String(body?.op || 'find')
    const cleanCol = colName.replace(/^dir_/, '')
    const limit = Math.min(Math.max(Number(body?.limit) || 50, 1), 10000)
    const skip = Math.max(Number(body?.skip) || 0, 0)

    // 1. База справочников (directories)
    if (dbName === 'directories') {
        const isDefs = cleanCol === 'directory_definitions'
        const isDepts = cleanCol === 'directory_departments'
        const isSystemMeta = isDefs || isDepts
        const collection = tenantDb.collection(
            isDefs ? 'directory_definitions' : (isDepts ? 'directory_departments' : 'directory_items')
        )

        const filter: Record<string, any> = isSystemMeta ? {} : {directorySlug: cleanCol}
        const rawFilter = body?.filter && typeof body.filter === 'object' ? body.filter : {}

        for (const [k, v] of Object.entries(rawFilter)) {
            if (k === '_id') filter._id = toId(v)
            else if (!isSystemMeta && !DIRECTORY_ROOT_KEYS.has(k) && !k.startsWith('attributes.')) {
                filter[`attributes.${k}`] = v
            } else {
                filter[k] = v
            }
        }

        if (body?.search && typeof body.search === 'string' && body.search.trim()) {
            const rx = {$regex: body.search.trim().replace(/[.*+?^${}()|[\]\\]/g, '\\$&'), $options: 'i'}
            filter.$or = [
                {title: rx},
                {code: rx},
                {description: rx},
                {'attributes.phone': rx},
                {'attributes.role': rx},
                {'attributes.department': rx}
            ]
        }

        const sortRaw = String(body?.sort || (isDepts ? 'name' : '-createdAt'))
        const desc = sortRaw.startsWith('-')
        const sortField = desc ? sortRaw.slice(1) : sortRaw
        const actualSortKey = !isSystemMeta && !DIRECTORY_ROOT_KEYS.has(sortField)
            ? `attributes.${sortField}`
            : (sortField || 'createdAt')
        const sort: Record<string, 1 | -1> = {[actualSortKey]: desc ? -1 : 1}

        if (op === 'find') {
            const docs = await collection.find(filter).sort(sort).skip(skip).limit(limit).toArray()
            const items = docs.map(d => isSystemMeta ? {...d, _id: String(d._id)} : flattenDirectoryItem(d))
            const total = body?.withTotal === false ? undefined : await collection.countDocuments(filter)
            return {success: true, items, total, limit, skip}
        }
        if (op === 'findOne') {
            const doc = await collection.findOne(filter, {sort})
            return {
                success: true,
                item: doc ? (isSystemMeta ? {...doc, _id: String(doc._id)} : flattenDirectoryItem(doc)) : null
            }
        }
        if (op === 'get') {
            const doc = await collection.findOne({...filter, _id: toId(body?.id)})
            return {
                success: true,
                item: doc ? (isSystemMeta ? {...doc, _id: String(doc._id)} : flattenDirectoryItem(doc)) : null
            }
        }
        if (op === 'count') {
            return {success: true, count: await collection.countDocuments(filter)}
        }
        if (op === 'insert') {
            const input = {...(body?.doc || {})}
            delete input._id
            const rawAttrs = input.attributes && typeof input.attributes === 'object' ? input.attributes : {}
            const attrs: Record<string, any> = {}
            for (const [k, v] of Object.entries(rawAttrs)) {
                if (k !== 'attributes' && k !== '__v') attrs[k] = v
            }
            for (const [k, v] of Object.entries(input)) {
                if (!DIRECTORY_ROOT_KEYS.has(k) && k !== 'attributes' && k !== '__v') {
                    attrs[k] = v
                    delete input[k]
                }
            }
            const now = new Date()
            if (cleanCol === 'departments' && (attrs.department || input.departmentKey || attrs.departmentKey)) {
                const pair = await resolveGatewayDepartmentPair(
                    tenantDb,
                    attrs.department,
                    attrs.departmentKey || input.departmentKey
                )
                if (pair.name) attrs.department = pair.name
                if (pair.key) {
                    input.departmentKey = pair.key
                    attrs.departmentKey = pair.key
                }
            }
            const docToInsert = {
                _id: new ObjectId(),
                enterpriseId,
                directorySlug: cleanCol,
                title: input.title || '',
                code: input.code || '',
                description: input.description || '',
                ...(input.departmentKey !== undefined ? {departmentKey: input.departmentKey} : {}),
                attributes: attrs,
                createdAt: now,
                updatedAt: now
            }
            await collection.insertOne(docToInsert)
            return {success: true, item: flattenDirectoryItem(docToInsert)}
        }
        if (op === 'update') {
            const targetFilter = body?.id ? {_id: toId(body.id)} : filter
            const patch = {...(body?.patch || {})}
            delete patch._id
            const $set: Record<string, any> = {updatedAt: new Date()}
            for (const [k, v] of Object.entries(patch)) {
                if (k === '__v') continue
                if (isSystemMeta || DIRECTORY_ROOT_KEYS.has(k)) {
                    $set[k] = v
                } else if (k === 'attributes' && v && typeof v === 'object' && !Array.isArray(v)) {
                    for (const [ak, av] of Object.entries(v)) {
                        if (ak === 'attributes' || ak === '__v') continue
                        $set[`attributes.${ak}`] = av
                    }
                } else {
                    $set[`attributes.${k}`] = v
                }
            }
            if (cleanCol === 'departments') {
                const nextDept = $set['attributes.department'] ?? patch.department ?? patch.attributes?.department
                const nextKey = $set['attributes.departmentKey'] ?? $set['departmentKey'] ?? patch.departmentKey ?? patch.attributes?.departmentKey
                if (nextDept !== undefined || nextKey !== undefined) {
                    if (!nextDept && !nextKey) {
                        $set['departmentKey'] = ''
                        $set['attributes.departmentKey'] = ''
                        if (nextDept !== undefined) $set['attributes.department'] = ''
                    } else {
                        const pair = await resolveGatewayDepartmentPair(tenantDb, nextDept, nextKey)
                        if (pair.name) $set['attributes.department'] = pair.name
                        if (pair.key) {
                            $set['departmentKey'] = pair.key
                            $set['attributes.departmentKey'] = pair.key
                        }
                    }
                }
            }
            const updateDoc: Record<string, any> = {$set}
            if (!isSystemMeta) {
                updateDoc.$unset = {'attributes.attributes': '', 'attributes.__v': ''}
            }
            const res = await collection.findOneAndUpdate(targetFilter, updateDoc, {returnDocument: 'after'})
            return {
                success: true,
                matched: res ? 1 : 0,
                modified: res ? 1 : 0,
                item: isSystemMeta ? (res ? {...res, _id: String(res._id)} : null) : flattenDirectoryItem(res)
            }
        }
        if (op === 'delete') {
            const targetFilter = body?.id ? {...filter, _id: toId(body.id)} : filter
            const res = body?.many ? await collection.deleteMany(targetFilter) : await collection.deleteOne(targetFilter)
            return {success: true, deleted: res.deletedCount || 0}
        }
    }

    // 2. Пространство файлов (db('workspace')) — только чтение
    if (dbName === 'workspace' && ['workspace_documents', 'workspace_folders', 'workspace_versions'].includes(cleanCol)) {
        const collection = tenantDb.collection(cleanCol)
        const filter: Record<string, any> = {...(body?.filter || {})}
        if (filter._id) filter._id = toId(filter._id)
        if (op === 'find') {
            const docs = await collection.find(filter).skip(skip).limit(limit).toArray()
            return {success: true, items: docs.map(d => ({...d, _id: String(d._id)})), limit, skip}
        }
        if (op === 'findOne' || op === 'get') {
            const doc = await collection.findOne(op === 'get' ? {_id: toId(body?.id)} : filter)
            return {success: true, item: doc ? {...doc, _id: String(doc._id)} : null}
        }
        if (op === 'count') {
            return {success: true, count: await collection.countDocuments(filter)}
        }
    }

    // 3. Системная коллекция модулей (db('company').modules) — только чтение
    if (dbName === 'company' && cleanCol === 'modules') {
        const collection = tenantDb.collection('modules')
        const filter: Record<string, any> = {...(body?.filter || {})}
        if (filter._id) filter._id = toId(filter._id)
        if (op === 'find') {
            const docs = await collection.find(filter).skip(skip).limit(limit).toArray()
            return {success: true, items: docs.map(d => ({...d, _id: String(d._id)})), limit, skip}
        }
        if (op === 'findOne' || op === 'get') {
            const doc = await collection.findOne(op === 'get' ? {_id: toId(body?.id)} : filter)
            return {success: true, item: doc ? {...doc, _id: String(doc._id)} : null}
        }
        if (op === 'count') {
            return {success: true, count: await collection.countDocuments(filter)}
        }
    }

    // 4. Пользовательские базы MoloDB (molo_records), например bot_db
    const recordsCol = tenantDb.collection('molo_records')
    const baseFilter: Record<string, any> = {enterpriseId, db: dbName, col: cleanCol}
    const rawFilter = body?.filter && typeof body.filter === 'object' ? body.filter : {}

    for (const [k, v] of Object.entries(rawFilter)) {
        if (k === '_id') baseFilter._id = toId(v)
        else if (k === 'createdAt' || k === 'updatedAt') baseFilter[k] = v
        else baseFilter[`data.${k}`] = v
    }

    if (body?.id) {
        baseFilter._id = toId(body.id)
    }

    const sortRaw = String(body?.sort || '-createdAt')
    const desc = sortRaw.startsWith('-')
    const sortField = desc ? sortRaw.slice(1) : sortRaw
    const sortKey = ['_id', 'createdAt', 'updatedAt'].includes(sortField) ? sortField : `data.${sortField}`
    const sort: Record<string, 1 | -1> = {[sortKey]: desc ? -1 : 1}

    if (op === 'find') {
        const docs = await recordsCol.find(baseFilter).sort(sort).skip(skip).limit(limit).toArray()
        const total = body?.withTotal === false ? undefined : await recordsCol.countDocuments(baseFilter)
        return {success: true, items: docs.map(flattenMoloRecord), total, limit, skip}
    }
    if (op === 'findOne' || op === 'get') {
        const doc = await recordsCol.findOne(baseFilter, {sort})
        return {success: true, item: flattenMoloRecord(doc)}
    }
    if (op === 'count') {
        return {success: true, count: await recordsCol.countDocuments(baseFilter)}
    }
    if (op === 'insert') {
        const docData = body?.doc && typeof body.doc === 'object' ? body.doc : {}
        await ensureMoloDatabaseSchema(tenantDb, enterpriseId, dbName, cleanCol, docData)
        const now = new Date()
        const doc = {
            _id: new ObjectId(),
            enterpriseId,
            db: dbName,
            col: cleanCol,
            data: docData,
            createdAt: now,
            updatedAt: now
        }
        await recordsCol.insertOne(doc)
        return {success: true, item: flattenMoloRecord(doc)}
    }
    if (op === 'insertMany') {
        const docsInput: any[] = Array.isArray(body?.docs) ? body.docs : []
        if (docsInput.length) {
            await ensureMoloDatabaseSchema(tenantDb, enterpriseId, dbName, cleanCol, docsInput[0])
        }
        const now = new Date()
        const docs = docsInput.map((d) => ({
            _id: new ObjectId(),
            enterpriseId,
            db: dbName,
            col: cleanCol,
            data: d || {},
            createdAt: now,
            updatedAt: now
        }))
        if (docs.length) await recordsCol.insertMany(docs)
        return {success: true, items: docs.map(flattenMoloRecord)}
    }
    if (op === 'update') {
        const patch = body?.patch && typeof body.patch === 'object' ? body.patch : {}
        await ensureMoloDatabaseSchema(tenantDb, enterpriseId, dbName, cleanCol, patch)
        const $set: Record<string, any> = {updatedAt: new Date()}
        for (const [k, v] of Object.entries(patch)) {
            $set[`data.${k}`] = v
        }
        if (body?.many) {
            const res = await recordsCol.updateMany(baseFilter, {$set})
            return {success: true, matched: res.matchedCount, modified: res.modifiedCount}
        }
        const updated = await recordsCol.findOneAndUpdate(baseFilter, {$set}, {returnDocument: 'after'})
        return {
            success: true,
            matched: updated ? 1 : 0,
            modified: updated ? 1 : 0,
            item: flattenMoloRecord(updated)
        }
    }
    if (op === 'delete') {
        const res = body?.many || body?.all
            ? await recordsCol.deleteMany(baseFilter)
            : await recordsCol.deleteOne(baseFilter)
        return {success: true, deleted: res.deletedCount || 0}
    }

    return {success: true, items: []}
}

export async function molodbRoutes(app: FastifyInstance) {
    const handler = async (request: FastifyRequest, reply: FastifyReply) => {
        const {enterpriseId, db, col} = request.params as { enterpriseId: string; db: string; col: string }
        const token = (request.headers['x-molo-db-token'] as string) || ''

        if (!verifyInternalDbToken(token, enterpriseId)) {
            return reply.code(401).send({success: false, message: 'Недействительный токен MoloDB'})
        }

        try {
            return await executeGatewayMoloDbOp(enterpriseId, db, col, request.body || {})
        } catch (err: any) {
            return reply.code(500).send({
                success: false,
                message: err?.message || 'Ошибка выполнения операции MoloDB на шлюзе'
            })
        }
    }

    // Совместимо со стандартным путем moloflow_db.py
    app.post('/api/enterprises/:enterpriseId/moloDb/:db/:col', handler)
    app.post('/api/v1/internal/molodb/:enterpriseId/:db/:col', handler)
}