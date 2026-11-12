import type {FastifyInstance, FastifyReply, FastifyRequest} from 'fastify'
import {getEndpoints} from '../database/mongo.js'
import {authorizeEndpoint} from '../plugins/auth.js'

export async function publicRoutes(app: FastifyInstance) {
    // Основной публичный маршрут шлюза: /v1/:enterpriseId/:slug (поддерживает и вложенные слэши)
    const handleGatewayRequest = async (request: FastifyRequest, reply: FastifyReply) => {
        const params = request.params as any
        const enterpriseId = params.enterpriseId
        const slug = String(params['*'] || params.slug || '').replace(/^\/+|\/+$/g, '')

        if (!enterpriseId || !slug) {
            return reply.code(400).send({
                success: false,
                error: 'Не указан enterpriseId или slug эндпоинта',
            })
        }

        const endpoint = await authorizeEndpoint(request, {
            enterpriseId,
            slug,
        })

        if (!endpoint) {
            return reply.code(401).send({
                success: false,
                error: 'Неверный или отсутствующий X-Molo-Key (или эндпоинт отключён)',
            })
        }

        return {
            success: true,
            endpoint: {
                id: endpoint.endpointId,
                name: endpoint.name,
                slug: endpoint.slug,
                updatedAt: endpoint.updatedAt,
            },
            data: endpoint.data,
        }
    }

    // Регистрация маршрутов под формат вызова MoloFlow
    app.get('/v1/:enterpriseId', handleGatewayRequest)
    app.get('/v1/:enterpriseId/:slug', handleGatewayRequest)
    app.get('/v1/:enterpriseId/*', handleGatewayRequest)

    // Обратная совместимость с запросами по endpointId
    app.get('/api/v1/data/:endpointId', async (request, reply) => {
        const {endpointId} = request.params as { endpointId: string }
        const endpoint = await authorizeEndpoint(request, {endpointId})

        if (!endpoint) {
            return reply.code(401).send({
                success: false,
                error: 'Invalid Molo-Key or endpoint disabled',
            })
        }

        return {
            success: true,
            endpoint: {
                id: endpoint.endpointId,
                name: endpoint.name,
                updatedAt: endpoint.updatedAt,
            },
            data: endpoint.data,
        }
    })

    // Мета-информация
    app.get('/v1/:enterpriseId/:slug/info', async (request, reply) => {
        const params = request.params as any
        const enterpriseId = params.enterpriseId
        const slug = String(params.slug || '').replace(/^\/+|\/+$/g, '')

        const endpoints = await getEndpoints()
        const endpoint = await endpoints.findOne({
            enterpriseId,
            slug,
            enabled: true,
        })

        if (!endpoint) {
            return reply.code(404).send({
                success: false,
                error: 'Endpoint not found',
            })
        }

        return {
            success: true,
            name: endpoint.name,
            updatedAt: endpoint.updatedAt,
        }
    })
}