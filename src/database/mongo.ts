// src/database/mongo.ts
import {Collection, Db, MongoClient} from 'mongodb'
import {env} from '../config/env.js'

export interface GatewayModuleFile {
    name: string
    path: string
    format: string
    code: string
    isServerFile?: boolean
}

export interface GatewayModuleBundle {
    moduleId: string
    enterpriseId: string
    name: string
    fileName: string
    format: 'py' | 'js' | 'ts' | 'vue'
    code: string
    files: GatewayModuleFile[]
    dependencies: Record<string, string>
    vendorZipBase64?: string
    pyodidePackages?: string[]
    resolvedDependencies?: Record<string, string>
}

export interface GatewayEndpoint {
    endpointId: string
    enterpriseId: string
    name: string
    slug: string
    moduleId?: string
    file?: string
    format?: 'py' | 'js' | 'ts' | 'vue'
    isBot?: boolean
    moduleBundle?: GatewayModuleBundle | null
    methods?: string[]
    data: unknown
    keyHash: string
    enabled: boolean
    createdAt: Date
    updatedAt: Date
}

let client: MongoClient | null = null
let database: Db | null = null

export async function getMongoClient(): Promise<MongoClient> {
    if (!client) {
        client = new MongoClient(env.MONGODB_URI)
        await client.connect()
    }
    return client
}

export async function connectDatabase(): Promise<Db> {
    if (database) return database

    const mongoClient = await getMongoClient()
    database = mongoClient.db()

    await database.collection<GatewayEndpoint>('gateway_endpoints')
        .createIndex({endpointId: 1}, {unique: true})

    await database.collection<GatewayEndpoint>('gateway_endpoints')
        .createIndex({enterpriseId: 1, slug: 1}, {unique: true})

    return database
}

export async function getTenantDb(enterpriseId: string): Promise<Db> {
    const mongoClient = await getMongoClient()
    return mongoClient.db(`molo_ent_${enterpriseId.trim().toLowerCase()}`)
}

export async function getEndpoints(): Promise<Collection<GatewayEndpoint>> {
    const db = await connectDatabase()
    return db.collection<GatewayEndpoint>('gateway_endpoints')
}