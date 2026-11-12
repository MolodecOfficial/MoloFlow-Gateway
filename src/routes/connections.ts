import type { FastifyPluginAsync } from 'fastify'
import { z } from 'zod'
import bcrypt from 'bcrypt'
import { getMainDb, getTenantDb, getControlDb } from '../database/mongo.js'
import { generateMoloKey } from '../services/connect.js'

const schema = z.object({
    inn: z.string().trim().regex(/^\d{10}(\d{2})?$/),
    keypass: z.string().min(1).max(256),
    integrationName: z.string().trim().min(1).max(100).optional(),
})

const routes: FastifyPluginAsync = async (app) => {
    // POST /connections — Быстрый выпуск X-Molo-Key по ИНН и ключу предприятия
    app.post('/connections', async (request, reply) => {
        const parsed = schema.safeParse(request.body)

        if (!parsed.success) {
            return reply.code(400).send({
                success: false,
                error: 'INVALID_INPUT',
                message: 'Проверьте ИНН и код доступа предприятия',
            })
        }

        const { inn, keypass, integrationName } = parsed.data
        const mainDb = getMainDb()

        const enterprise: any = await mainDb.collection('enterprises').findOne({ inn })
        if (!enterprise) {
            return reply.code(401).send({
                success: false,
                error: 'AUTHENTICATION_FAILED',
                message: 'Предприятие с таким ИНН не найдено',
            })
        }

        const valid = await bcrypt.compare(keypass, enterprise.keypass)
        if (!valid) {
            return reply.code(401).send({
                success: false,
                error: 'AUTHENTICATION_FAILED',
                message: 'Неверный код доступа предприятия',
            })
        }

        const enterpriseId = enterprise._id.toString()
        const tenantDb = getTenantDb(enterpriseId)
        await tenantDb.command({ ping: 1 })

        // Генерируем Molo-Key
        const { key, keyHash } = generateMoloKey()

        const controlDb = getControlDb()
        await controlDb.collection('api_credentials').insertOne({
            enterpriseId,
            keyHash,
            name: integrationName || 'Внешняя интеграция',
            createdAt: new Date(),
            lastUsedAt: null,
        })

        return reply.code(201).send({
            success: true,
            message: 'Ключ успешно создан',
            enterprise: {
                id: enterpriseId,
                name: enterprise.enterpriseName,
                inn: enterprise.inn,
            },
            moloKey: key,
            headersExample: {
                'X-Molo-Key': key,
            },
        })
    })
}

export default routes