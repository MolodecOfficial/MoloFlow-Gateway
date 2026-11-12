import type {FastifyInstance, FastifyReply, FastifyRequest} from 'fastify'
import {authorizeEndpoint} from '../plugins/auth.js'

export async function publicRoutes(app: FastifyInstance) {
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

        // Если в MOLOFLOW_API_URL указан адрес самого MoloFlow,
        // шлюз может спросить актуальные данные прямо с сервера MoloFlow:
        const moloflowUrl = process.env.MOLOFLOW_API_URL
        if (moloflowUrl) {
            try {
                const liveRes = await fetch(`${moloflowUrl.replace(/\/+$/, '')}/api/x/${enterpriseId}/${slug}`, {
                    headers: {
                        'x-molo-key': (request.headers['x-molo-key'] as string) || (request.query as any)?.key || ''
                    }
                })
                if (liveRes.ok) {
                    const liveData = await liveRes.json()
                    return {
                        success: true,
                        endpoint: {
                            id: endpoint.endpointId,
                            name: endpoint.name,
                            slug: endpoint.slug,
                            updatedAt: new Date(),
                        },
                        data: liveData
                    }
                }
            } catch (proxyErr) {
                // Если MoloFlow не ответил, отдаем кэшированные данные из data
            }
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

    app.get('/v1/:enterpriseId', handleGatewayRequest)
    app.get('/v1/:enterpriseId/:slug', handleGatewayRequest)
    app.get('/v1/:enterpriseId/*', handleGatewayRequest)

    app.get('/api/v1/data/:endpointId', async (request, reply) => {
        const {endpointId} = request.params as { endpointId: string }
        const endpoint = await authorizeEndpoint(request, {endpointId})

        if (!endpoint) {
            return reply.code(401).send({success: false, error: 'Invalid Molo-Key'})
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
}