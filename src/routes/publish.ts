import type {FastifyInstance} from 'fastify'
import {getEndpoints} from '../database/mongo.js'
import {hashKey} from '../plugins/auth.js'
import {env} from '../config/env.js'

export async function publishRoutes(app: FastifyInstance) {
    app.post('/api/v1/publish', async (request, reply) => {
        const token = request.headers['x-gateway-publish-key']

        if (
            typeof token !== 'string' ||
            token.length !== env.GATEWAY_PUBLISH_KEY.length ||
            !require('node:crypto').timingSafeEqual(
                Buffer.from(token),
                Buffer.from(env.GATEWAY_PUBLISH_KEY)
            )
        ) {
            return reply.code(401).send({
                success: false,
                error: 'Unauthorized',
            })
        }

        const body = request.body as {
            endpointId: string
            enterpriseId: string
            name: string
            slug: string
            data: unknown
            moloKey?: string
        }

        if (
            !body ||
            !body.endpointId ||
            !body.enterpriseId ||
            !body.slug ||
            body.data === undefined
        ) {
            return reply.code(400).send({
                success: false,
                error: 'Invalid payload',
            })
        }

        const endpoints = await getEndpoints()

        const update: Record<string, unknown> = {
            enterpriseId: body.enterpriseId,
            name: body.name,
            slug: body.slug,
            data: body.data,
            enabled: true,
            updatedAt: new Date(),
        }

        if (body.moloKey) {
            update.keyHash = hashKey(body.moloKey)
        }

        await endpoints.updateOne(
            {endpointId: body.endpointId},
            {
                $set: update,
                $setOnInsert: {
                    createdAt: new Date(),
                },
            },
            {upsert: true}
        )

        return {
            success: true,
            endpointId: body.endpointId,
            updated: true,
        }
    })
}
