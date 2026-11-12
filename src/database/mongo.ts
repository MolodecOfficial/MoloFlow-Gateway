import {Collection, Db, MongoClient} from 'mongodb'
import {env} from '../config/env.js'

export interface GatewayEndpoint {
    endpointId: string
    enterpriseId: string
    name: string
    slug: string
    data: unknown
    keyHash: string
    enabled: boolean
    createdAt: Date
    updatedAt: Date
}

let client: MongoClient | null = null
let database: Db | null = null

export async function connectDatabase(): Promise<Db> {
    if (database) return database

    client = new MongoClient(env.MONGODB_URI)
    await client.connect()

    database = client.db()

    await database.collection<GatewayEndpoint>('gateway_endpoints')
        .createIndex(
            {endpointId: 1},
            {unique: true}
        )

    await database.collection<GatewayEndpoint>('gateway_endpoints')
        .createIndex(
            {enterpriseId: 1, slug: 1},
            {unique: true}
        )

    return database
}

export async function getEndpoints(): Promise<Collection<GatewayEndpoint>> {
    const db = await connectDatabase()
    return db.collection<GatewayEndpoint>('gateway_endpoints')
}
