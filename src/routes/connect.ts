import type { FastifyPluginAsync } from 'fastify'
import {
    findSnapshot,
    hashMoloKey,
    safeCompareHash,
    normalizeRoute,
    touchSnapshotHit
} from '../services/connect.js'
import { getTenantDb } from '../database/mongo.js'

const connectRoutes: FastifyPluginAsync = async (app) => {
    // GET /v1/:tenant/* — Получение данных по X-Molo-Key
    app.get<{
        Params: { tenant: string; '*': string }
        Querystring: { key?: string; live?: string }
    }>('/v1/:tenant/*', async (request, reply) => {
        const { tenant } = request.params
        const route = normalizeRoute(request.params['*'])

        // 1. Поиск опубликованного снепшота Connect
        const snapshot = await findSnapshot(tenant, route)

        if (snapshot) {
            // Проверка X-Molo-Key
            if (snapshot.auth?.enabled !== false) {
                const headerKey = request.headers['x-molo-key'] || request.headers['authorization']
                let rawKey = typeof headerKey === 'string' ? headerKey.replace(/^Bearer\s+/i, '').trim() : ''

                // Разрешаем также передачу через query (?key=...)
                if (!rawKey && typeof request.query.key === 'string') {
                    rawKey = request.query.key.trim()
                }

                if (!rawKey) {
                    return reply.code(401).send({
                        success: false,
                        error: 'UNAUTHORIZED',
                        message: 'Требуется заголовок X-Molo-Key',
                    })
                }

                const clientHash = hashMoloKey(rawKey)
                const isValid = safeCompareHash(clientHash, snapshot.auth.keyHash)

                if (!isValid) {
                    return reply.code(401).send({
                        success: false,
                        error: 'FORBIDDEN',
                        message: 'Недействительный X-Molo-Key',
                    })
                }
            }

            // Статистика
            touchSnapshotHit(tenant, route)

            // ETag и кеширование
            reply.header('ETag', snapshot.etag)
            reply.header('Cache-Control', 'private, no-store')
            reply.header('Pragma', 'no-cache')
            reply.header('X-Content-Type-Options', 'nosniff')

            const ifNoneMatch = request.headers['if-none-match']
            if (ifNoneMatch && ifNoneMatch === snapshot.etag) {
                return reply.code(304).send()
            }

            // Возврат данных в оригинальном формате
            return snapshot.data
        }

        // 2. LIVE FALLBACK: Если снепшот не найден, проверяем прямое обращение к справочникам или MoloDB
        try {
            const tenantDb = getTenantDb(tenant)

            // Проверяем ключ авторизации для живого доступа
            const headerKey = request.headers['x-molo-key'] || request.headers['authorization']
            const rawKey = typeof headerKey === 'string' ? headerKey.replace(/^Bearer\s+/i, '').trim() : ''

            if (!rawKey) {
                return reply.code(404).send({
                    success: false,
                    error: 'NOT_FOUND',
                    message: `Эндпоинт "${route}" не найден или не опубликован`,
                })
            }

            // Живой доступ к справочникам (например, /v1/:tenant/directories/:slug)
            if (route.startsWith('directories/')) {
                const slug = route.replace('directories/', '').toLowerCase()
                const items = await tenantDb.collection('directory_items')
                    .find({ directorySlug: slug })
                    .sort({ createdAt: -1 })
                    .limit(500)
                    .toArray()

                return items.map(doc => ({
                    id: doc._id.toString(),
                    code: doc.code,
                    title: doc.title,
                    description: doc.description,
                    attributes: doc.attributes || {},
                }))
            }

            // Живой доступ к документам пространства (например, /v1/:tenant/workspace/documents)
            if (route === 'workspace/documents') {
                const docs = await tenantDb.collection('workspace_documents')
                    .find({}, { projection: { content: 0 } })
                    .sort({ updatedAt: -1 })
                    .toArray()

                return docs.map(d => ({
                    id: d._id.toString(),
                    name: d.name,
                    type: d.type,
                    size: d.size,
                    updatedAt: d.updatedAt,
                }))
            }
        } catch {
            // Если базы нет или запрос некорректный
        }

        return reply.code(404).send({
            success: false,
            error: 'NOT_FOUND',
            message: `Эндпоинт "${route}" не найден`,
        })
    })
}

export default connectRoutes