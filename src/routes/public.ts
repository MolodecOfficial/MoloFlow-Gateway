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

        const endpoint = await authorizeEndpoint(request, {
            enterpriseId,
            slug
        })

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

        // 1. Если задан внешний MOLOFLOW_API_URL, пробуем проксировать запрос напрямую на сервер MoloFlow
        const moloflowUrl = process.env.MOLOFLOW_API_URL
        if (moloflowUrl) {
            try {
                const liveRes = await fetch(`${moloflowUrl.replace(/\/+$/, '')}/api/x/${enterpriseId}/${slug}`, {
                    method,
                    headers: {
                        'content-type': 'application/json',
                        'x-molo-key': (request.headers['x-molo-key'] as string) || (request.query as any)?.key || ''
                    },
                    body: method !== 'GET' && method !== 'HEAD' && request.body ? JSON.stringify(request.body) : undefined
                })
                if (liveRes.ok) {
                    const liveData = await liveRes.json()
                    return {
                        success: true,
                        endpoint: {
                            id: endpoint.endpointId,
                            name: endpoint.name,
                            slug: endpoint.slug,
                            updatedAt: new Date()
                        },
                        data: liveData
                    }
                }
            } catch {
                // Переходим к прямому выполнению скрипта в самом шлюзе
            }
        }

        // 2. Выполняем скрипт модуля напрямую над БД предприятия molo_ent_<enterpriseId>
        if (endpoint.moduleId) {
            try {
                const execResult = await executeTenantEndpointModule({
                    enterpriseId,
                    moduleId: String(endpoint.moduleId),
                    file: endpoint.file || '',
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

        // 3. Отдаём сохранённый снимок данных (если скрипт не привязан или вернул кэш)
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

    app.get('/api/v1/data/:endpointId', async (request, reply) => {
        const {endpointId} = request.params as { endpointId: string }
        const endpoint = await authorizeEndpoint(request, {endpointId})

        if (!endpoint) {
            return reply.code(401).send({success: false, error: 'Invalid Molo-Key'})
        }

        if (endpoint.enterpriseId && endpoint.moduleId) {
            try {
                const execResult = await executeTenantEndpointModule({
                    enterpriseId: String(endpoint.enterpriseId),
                    moduleId: String(endpoint.moduleId),
                    file: endpoint.file || '',
                    context: {
                        method: 'GET',
                        path: endpoint.slug || '',
                        query: request.query || {},
                        body: null,
                        headers: request.headers || {}
                    }
                })
                if (execResult.executed) {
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
            } catch {
                // Фолбэк на сохранённый снимок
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
    })
}