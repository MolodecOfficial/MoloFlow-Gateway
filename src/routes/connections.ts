import type { FastifyPluginAsync } from 'fastify'
import { z } from 'zod'

import { connectEnterprise } from '../services/enterprise-connection.js'

const schema = z.object({
    inn: z.string().trim().regex(/^\d{10}(\d{2})?$/),
    keypass: z.string().min(1).max(256),
    integrationName: z.string().trim().min(1).max(100).optional(),
})

const routes: FastifyPluginAsync = async (app) => {
    app.post('/connections', {
        config: {
            rateLimit: {
                max: 5,
                timeWindow: '15 minutes',
            },
        },
    }, async (request, reply) => {
        const parsed = schema.safeParse(request.body)

        if (!parsed.success) {
            return reply.code(400).send({
                success: false,
                error: 'INVALID_INPUT',
                message: 'Проверьте ИНН, код доступа и название интеграции',
            })
        }

        try {
            const result = await connectEnterprise(parsed.data)

            return reply.code(201).send({
                success: true,
                message: 'Предприятие успешно подключено',
                ...result,
            })
        } catch (error) {
            const err = error as Error & { statusCode?: number }
            const status = err.statusCode ?? 500

            request.log.error(
                { statusCode: status },
                'Enterprise connection failed',
            )

            return reply.code(status).send({
                success: false,
                error: status === 401
                    ? 'AUTHENTICATION_FAILED'
                    : status === 409
                        ? 'ENTERPRISE_NOT_READY'
                        : status === 400
                            ? 'INVALID_INPUT'
                            : 'CONNECTION_FAILED',

                message: status >= 500
                    ? 'Не удалось подключить предприятие'
                    : err.message,
            })
        }
    })
}

export default routes