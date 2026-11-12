import type {FastifyInstance} from 'fastify'
import {getEndpoints} from '../database/mongo.js'
import {authorizeEndpoint} from '../plugins/auth.js'


export async function publicRoutes(app: FastifyInstance) {
    app.get('/api/v1/data/:endpointId', async (request, reply) => {
        const {endpointId} = request.params as {
            endpointId: string
        }

        const endpoint = await authorizeEndpoint(
            request,
            endpointId
        )

        if (!endpoint) {
            return reply.code(401).send({
                success: false,
                error: 'Invalid Molo-Key',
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

    app.get('/api/v1/endpoints/:endpointId/info', async (request, reply) => {
        const {endpointId} = request.params as {
            endpointId: string
        }

        const endpoints = await getEndpoints()

        const endpoint = await endpoints.findOne({
            endpointId,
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
