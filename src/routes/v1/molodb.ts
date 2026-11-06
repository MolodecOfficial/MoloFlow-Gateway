// src/routes/v1/molodb.ts
import type { FastifyPluginAsync } from 'fastify'

const routes: FastifyPluginAsync = async (app) => {
    app.post<{
        Params: { db: string; collection: string }
        Body: {
            filter?: Record<string, any>
            limit?: number
            skip?: number
            sort?: Record<string, 1 | -1>
        }
    }>('/v1/molodb/:db/:collection/query', async (request, reply) => {
        const { db, collection } = request.params
        const { filter = {}, limit = 50, skip = 0, sort = { createdAt: -1 } } = request.body || {}

        const tenantDb = request.tenant.db

        const query = {
            db,
            col: collection,
            ...filter,
        }

        const recordsCol = tenantDb.collection('molo_records')

        const [items, total] = await Promise.all([
            recordsCol
                .find(query)
                .sort(sort)
                .skip(Math.min(skip, 10000))
                .limit(Math.min(limit, 500))
                .toArray(),
            recordsCol.countDocuments(query),
        ])

        return {
            success: true,
            database: db,
            collection,
            total,
            items: items.map((i) => ({
                id: i._id.toString(),
                ...(i.data || {}),
                createdAt: i.createdAt,
                updatedAt: i.updatedAt,
            })),
        }
    })
}

export default routes