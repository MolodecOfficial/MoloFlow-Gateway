import { MongoClient, type Db } from 'mongodb'
import { env } from '../config/env.js'

let client: MongoClient | null = null

const OBJECT_ID_RE = /^[a-f0-9]{24}$/i

export async function connectMongo(): Promise<void> {
    if (client) return
    client = new MongoClient(env.MONGODB_URI, {
        appName: 'MoloFlow-Gateway',
        serverSelectionTimeoutMS: 10000,
        maxPoolSize: 10,
    })
    await client.connect()
    await client.db('admin').command({ ping: 1 })
    console.log('[MongoDB] Gateway подключён в режиме read-only')
}

export function getMongoClient(): MongoClient {
    if (!client) throw new Error('[MongoDB] Не подключена')
    return client
}

export function getTenantDb(enterpriseId: string): Db {
    const id = String(enterpriseId || '').trim().toLowerCase()
    if (!OBJECT_ID_RE.test(id)) throw new Error('Invalid enterprise ID')
    return getMongoClient().db(`molo_ent_${id}`)
}

export async function closeMongo(): Promise<void> {
    if (client) {
        await client.close()
        client = null
    }
}
