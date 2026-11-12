import type { FastifyPluginAsync } from 'fastify'
import { env } from '../config/env.js'
import { saveSnapshot, updateSnapshot, deleteSnapshot, normalizeRoute } from '../services/connect.js'

const adminRoutes: FastifyPluginAsync = async (app) => {
    // Middleware проверки токена публикации
    app.addHook('preHandler', async (request, reply) => {
        if (!request.url.startsWith('/_admin/')) return

        const authHeader = request.headers['authorization'] || ''
        const token = authHeader.replace(/^Bearer\s+/i, '').trim()

        if (!token || token !== env.PUBLISH_TOKEN) {
            return reply.code(401).send({
                success: false,
                error: 'UNAUTHORIZED_ADMIN',
                message: 'Недействительный токен публикации MOLOFLOW_CONNECT_PUBLISH_KEY',
            })
        }
    })

    // POST /_admin/v1/:tenant/* — Публикация или обновление снепшота
    app.post<{
        Params: { tenant: string; '*': string }
        Body: {
            data: any
            auth: { enabled: boolean; keyHash: string }
            status?: string
            moduleBundle?: any
        }
    }>('/_admin/v1/:tenant/*', async (request, reply) => {
        const { tenant } = request.params
        const route = normalizeRoute(request.params['*'])
        const body = request.body || ({} as any)

        if (!tenant || !route) {
            return reply.code(400).send({
                success: false,
                error: 'INVALID_PARAMS',
                message: 'Требуется tenant и путь эндпоинта',
            })
        }

        try {
            const saved = await saveSnapshot({
                tenant,
                route,
                data: body.data,
                auth: body.auth,
                status: body.status,
                moduleBundle: body.moduleBundle,
            })

            return reply.code(200).send({
                success: true,
                publicUrl: saved.publicUrl,
                updatedAt: saved.updatedAt.toISOString(),
            })
        } catch (err: any) {
            request.log.error(err)
            return reply.code(500).send({
                success: false,
                error: 'PUBLISH_FAILED',
                message: err?.message || 'Ошибка сохранения снепшота',
            })
        }
    })

    // PUT /_admin/v1/:tenant/* — Изменение авторизации или статуса
    app.put<{
        Params: { tenant: string; '*': string }
        Body: Record<string, any>
    }>('/_admin/v1/:tenant/*', async (request, reply) => {
        const { tenant } = request.params
        const route = normalizeRoute(request.params['*'])

        const ok = await updateSnapshot(tenant, route, request.body || {})
        if (!ok) {
            return reply.code(404).send({
                success: false,
                error: 'NOT_FOUND',
                message: 'Снепшот не найден для обновления',
            })
        }

        return {
            success: true,
            updatedAt: new Date().toISOString(),
        }
    })

    // DELETE /_admin/v1/:tenant/* — Снятие публикации
    app.delete<{
        Params: { tenant: string; '*': string }
    }>('/_admin/v1/:tenant/*', async (request, reply) => {
        const { tenant } = request.params
        const route = normalizeRoute(request.params['*'])

        await deleteSnapshot(tenant, route)

        return {
            success: true,
            message: 'Публикация успешно удалена',
        }
    })
}

export default adminRoutes