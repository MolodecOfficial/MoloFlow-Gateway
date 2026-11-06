import { MongoClient, type Db } from 'mongodb'
import { env } from '../config/env.js'

let client: MongoClient | null = null

let mainDb: Db | null = null
let controlDb: Db | null = null

const OBJECT_ID_RE = /^[a-f0-9]{24}$/i

export async function connectMongo(): Promise<void> {
    if (client) return

    client = new MongoClient(env.MONGODB_URI, {
        appName: 'MoloFlow-Gateway',
        serverSelectionTimeoutMS: 10000,
    })

    await client.connect()

    await client.db('admin').command({ ping: 1 })

    mainDb = client.db(env.MONGODB_MAIN_DB)
    controlDb = client.db(env.MONGODB_CONTROL_DB)

    // Проверяем доступ к центральной базе
    await mainDb.command({ ping: 1 })

    // Проверяем служебную базу Gateway
    await controlDb.command({ ping: 1 })

    // Индексы служебных коллекций
    await Promise.all([
        controlDb.collection('enterprise_connections').createIndex(
            { enterpriseId: 1 },
            { unique: true },
        ),

        controlDb.collection('api_credentials').createIndex(
            { keyId: 1 },
            { unique: true },
        ),

        controlDb.collection('api_credentials').createIndex({
            enterpriseId: 1,
            status: 1,
        }),
    ])

    console.log('[MongoDB] Успешно подключено')
    console.log(`[MongoDB] Основная БД : ${env.MONGODB_MAIN_DB}`)
    console.log(`[MongoDB] Управляемая БД: ${env.MONGODB_CONTROL_DB}`)
}

export function getMongoClient(): MongoClient {
    if (!client) {
        throw new Error('[MongoDB] Не подключена')
    }

    return client
}

export function getMainDb(): Db {
    if (!mainDb) {
        throw new Error('Основная БД не подключена')
    }

    return mainDb
}

export function getControlDb(): Db {
    if (!controlDb) {
        throw new Error('Управляемая БД не подключена')
    }

    return controlDb
}

/**
 * Возвращает базу конкретного предприятия.
 * enterpriseId берётся только после авторизации.
 */
export function getTenantDb(enterpriseId: string): Db {
    const id = String(enterpriseId).trim().toLowerCase()

    if (!OBJECT_ID_RE.test(id)) {
        throw new Error('Invalid enterprise ID')
    }

    return getMongoClient().db(`molo_ent_${id}`)
}

export async function closeMongo(): Promise<void> {
    if (client) {
        await client.close()

        client = null
        mainDb = null
        controlDb = null

        console.log('[MongoDB] Подключение закрыто')
    }
}