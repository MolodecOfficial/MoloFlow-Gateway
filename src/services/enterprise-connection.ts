import bcrypt from 'bcrypt'
import { ObjectId } from 'mongodb'
import {
    createHmac,
    randomBytes,
    randomUUID,
} from 'node:crypto'

import { env } from '../config/env.js'
import {
    getMainDb,
    getControlDb,
    getTenantDb,
} from '../database/mongo.js'

interface EnterpriseDocument {
    _id: ObjectId
    enterpriseName: string
    inn: string
    keypass: string
    ownershipForm?: string
    status?: 'provisioning' | 'active' | 'deleting'
}

interface ConnectInput {
    inn: string
    keypass: string
    integrationName?: string
}

function createApiKey() {
    const keyId = randomUUID()
    const secret = randomBytes(32).toString('base64url')

    return {
        keyId,
        secret,
        apiKey: `mf_live_${keyId}_${secret}`,
    }
}

function hashApiKey(secret: string): string {
    return createHmac('sha256', env.GATEWAY_KEY_PEPPER)
        .update(secret)
        .digest('hex')
}

export async function connectEnterprise(input: ConnectInput) {
    const inn = input.inn.trim()
    const keypass = input.keypass

    if (!/^\d{10}(\d{2})?$/.test(inn)) {
        throw Object.assign(new Error('Некорректный ИНН'), {
            statusCode: 400,
        })
    }

    if (!keypass || keypass.length > 256) {
        throw Object.assign(new Error('Некорректный код доступа'), {
            statusCode: 400,
        })
    }

    // 1. Находим предприятие в центральной БД MoloFlow
    const mainDb = getMainDb()

    const enterprise = await mainDb
        .collection<EnterpriseDocument>('enterprises')
        .findOne({ inn })

    if (!enterprise) {
        throw Object.assign(
            new Error('Предприятие с таким ИНН не найдено'),
            { statusCode: 401 },
        )
    }

    // 2. Проверяем статус
    if (enterprise.status && enterprise.status !== 'active') {
        throw Object.assign(
            new Error('Предприятие ещё не готово к работе'),
            { statusCode: 409 },
        )
    }

    // 3. Проверяем существующий bcrypt-хеш
    const validKey = await bcrypt.compare(
        keypass,
        enterprise.keypass,
    )

    if (!validKey) {
        throw Object.assign(
            new Error('Неверный код доступа'),
            { statusCode: 401 },
        )
    }

    const enterpriseId = enterprise._id.toString()

    // 4. Получаем базу предприятия
    const tenantDb = getTenantDb(enterpriseId)

    // Проверяем доступ к базе предприятия
    await tenantDb.command({ ping: 1 })

    // 5. Регистрируем предприятие в Gateway
    const controlDb = getControlDb()

    await controlDb.collection('enterprise_connections').updateOne(
        { enterpriseId },
        {
            $set: {
                enterpriseId,
                enterpriseName: enterprise.enterpriseName,
                inn: enterprise.inn,
                status: 'active',
                lastVerifiedAt: new Date(),
                updatedAt: new Date(),
            },
            $setOnInsert: {
                createdAt: new Date(),
            },
        },
        { upsert: true },
    )

    // 6. Создаём отдельный ключ для интеграции
    const generated = createApiKey()

    const credential = {
        keyId: generated.keyId,
        enterpriseId,
        keyHash: hashApiKey(generated.apiKey),
        name: input.integrationName?.trim() || 'Новая интеграция',
        permissions: ['api:read', 'api:write'],
        status: 'active',
        createdAt: new Date(),
        lastUsedAt: null,
    }

    await controlDb.collection('api_credentials').insertOne(credential)

    // 7. Возвращаем ключ только один раз
    return {
        enterprise: {
            id: enterpriseId,
            name: enterprise.enterpriseName,
            inn: enterprise.inn,
            ownershipForm: enterprise.ownershipForm,
        },

        integration: {
            id: generated.keyId,
            name: credential.name,
        },

        apiKey: generated.apiKey,
        database: `molo_ent_${enterpriseId}`,
        createdAt: credential.createdAt.toISOString(),
    }
}