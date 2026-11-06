// src/routes/v1/directories.ts
import type { FastifyPluginAsync } from 'fastify'
import { z } from 'zod'

const querySchema = z.object({
    search: z.string().optional(),
    limit: z.coerce.number().min(1).max(500).default(50),
    skip: z.coerce.number().min(0).default(0),
    code: z.string().optional(),
})

const routes: FastifyPluginAsync = async (app) => {
    // GET /v1/directories/:slug (например: departments, nomenclature, counterparties, etc.)
    app.get<{
        Params: { slug: string }
    }>('/v1/directories/:slug', async (request, reply) => {
        const { slug } = request.params
        const parse = querySchema.safeParse(request.query)

        if (!parse.success) {
            return reply.code(400).send({ success: false, error: 'INVALID_QUERY', details: parse.error.flatten() })
        }

        const { search, limit, skip, code } = parse.data
        const tenantDb = request.tenant.db

        const filter: Record<string, any> = {
            directorySlug: slug.toLowerCase().trim(),
        }

        if (code) {
            filter.code = code
        }

        if (search) {
            const rx = new RegExp(search.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'), 'i')
            filter.$or = [
                { title: rx },
                { code: rx },
                { description: rx },
                { 'attributes.inn': rx },
                { 'attributes.phone': rx },
                { 'attributes.article': rx },
            ]
        }

        const collection = tenantDb.collection('directory_items')

        const [items, total] = await Promise.all([
            collection
                .find(filter)
                .sort({ createdAt: -1 })
                .skip(skip)
                .limit(limit)
                .toArray(),
            collection.countDocuments(filter),
        ])

        // Приводим к чистому виду
        const mapped = items.map((doc) => ({
            id: doc._id.toString(),
            code: doc.code,
            title: doc.title,
            description: doc.description,
            attributes: doc.attributes || {},
            createdAt: doc.createdAt,
            updatedAt: doc.updatedAt,
        }))

        return {
            success: true,
            directory: slug,
            pagination: {
                total,
                limit,
                skip,
                hasMore: skip + items.length < total,
            },
            data: mapped,
        }
    })

    // GET /v1/directories - Список всех определенных справочников в предприятии
    app.get('/v1/directories', async (request) => {
        const tenantDb = request.tenant.db
        const defs = await tenantDb.collection('directory_definitions').find().toArray()

        return {
            success: true,
            directories: defs.map((d) => ({
                slug: d.slug,
                title: d.title,
                description: d.description,
                fields: d.fields,
            })),
        }
    })
}

export default routes