// src/routes/public.ts
import type {FastifyInstance, FastifyReply, FastifyRequest} from 'fastify'
import {authorizeEndpoint} from '../plugins/auth.js'
import {executeTenantEndpointModule} from '../plugins/executor.js'

export async function publicRoutes(app: FastifyInstance) {
    const handleGatewayRequest = async (request: FastifyRequest, reply: FastifyReply) => {
        const params = request.params as any
        const enterpriseId = String(params.enterpriseId || '').trim()
        const slug = String(params['*'] || params.slug || '').replace(/^\/+|\/+$/g, '')

        if (!enterpriseId || !slug) {
            return reply.code(400).send({
                success: false,
                error: 'Не указан enterpriseId или slug эндпоинта'
            })
        }

        const endpoint: any = await authorizeEndpoint(request, {enterpriseId, slug})
        if (!endpoint) {
            return reply.code(401).send({
                success: false,
                error: 'Неверный или отсутствующий X-Molo-Key (или эндпоинт отключён)'
            })
        }

        const method = request.method.toUpperCase()
        if (Array.isArray(endpoint.methods) && endpoint.methods.length > 0 && !endpoint.methods.includes(method)) {
            return reply.code(405).send({
                success: false,
                error: `Метод ${method} не разрешён для этого эндпоинта`
            })
        }

        if (endpoint.moduleId) {
            try {
                const execResult = await executeTenantEndpointModule({
                    enterpriseId,
                    moduleId: String(endpoint.moduleId),
                    file: endpoint.file || '',
                    slug: endpoint.slug || slug,
                    moduleBundle: endpoint.moduleBundle || undefined,
                    context: {
                        method,
                        path: slug,
                        query: request.query || {},
                        body: request.body ?? null,
                        headers: request.headers || {}
                    }
                })

                if (execResult.executed) {
                    if (execResult.status && execResult.status !== 200) {
                        reply.code(execResult.status)
                    }
                    return {
                        success: true,
                        endpoint: {
                            id: endpoint.endpointId,
                            name: endpoint.name,
                            slug: endpoint.slug,
                            updatedAt: new Date()
                        },
                        data: execResult.data
                    }
                }
            } catch (execErr: any) {
                request.log.error(execErr, 'Ошибка выполнения модуля эндпоинта в шлюзе')
                if (endpoint.data === undefined) {
                    return reply.code(500).send({
                        success: false,
                        error: `Ошибка выполнения обработчика: ${execErr?.message || String(execErr)}`
                    })
                }
            }
        }

        return {
            success: true,
            endpoint: {
                id: endpoint.endpointId,
                name: endpoint.name,
                slug: endpoint.slug,
                updatedAt: endpoint.updatedAt
            },
            data: endpoint.data ?? null
        }
    }

    app.all('/v1/:enterpriseId/:slug', handleGatewayRequest)
    app.all('/v1/:enterpriseId/*', handleGatewayRequest)
}
