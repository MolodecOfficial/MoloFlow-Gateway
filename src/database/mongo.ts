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
let clientPromise: Promise<MongoClient> | null = null
let database: Db | null = null
let indexesInitialized = false

export async function getMongoClient(): Promise<MongoClient> {
    if (client) return client

    if (!clientPromise) {
        clientPromise = (async () => {
            const c = new MongoClient(env.MONGODB_URI, {
                maxPoolSize: 5,
                minPoolSize: 0,
                maxIdleTimeMS: 60_000,
                serverSelectionTimeoutMS: 8_000,
                connectTimeoutMS: 10_000,
                socketTimeoutMS: 30_000,
                retryWrites: true,
                retryReads: true,
            })

            c.on('topologyClosed', () => {
                if (client === c) {
                    client = null
                    clientPromise = null
                    database = null
                    indexesInitialized = false
                }
            })

            await c.connect()
            client = c
            return c
        })().catch((err) => {
            client = null
            clientPromise = null
            database = null
            throw err
        })
    }

    return clientPromise
}

export async function connectDatabase(): Promise<Db> {
    const mongoClient = await getMongoClient()
    if (!database) {
        database = mongoClient.db()
    }

    if (!indexesInitialized) {
        indexesInitialized = true
        try {
            await database.collection<GatewayEndpoint>('gateway_endpoints')
                .createIndex({endpointId: 1}, {unique: true})
            await database.collection<GatewayEndpoint>('gateway_endpoints')
                .createIndex({enterpriseId: 1, slug: 1}, {unique: true})
        } catch (err) {
            indexesInitialized = false
            throw err
        }
    }

    return database
}

export async function checkMongoHealth(): Promise<{ connected: boolean; latencyMs?: number; error?: string }> {
    const started = Date.now()
    try {
        const db = await connectDatabase()
        await db.command({ping: 1})
        return {connected: true, latencyMs: Date.now() - started}
    } catch (err: any) {
        return {connected: false, latencyMs: Date.now() - started, error: err?.message || String(err)}
    }
}

export async function closeDatabase(): Promise<void> {
    const c = client
    client = null
    clientPromise = null
    database = null
    indexesInitialized = false
    if (c) {
        try {
            await c.close(false)
        } catch {
        }
    }
}

export async function getTenantDb(enterpriseId: string): Promise<Db> {
    const mongoClient = await getMongoClient()
    return mongoClient.db(`molo_ent_${enterpriseId.trim().toLowerCase()}`)
}

export async function getEndpoints(): Promise<Collection<GatewayEndpoint>> {
    const db = await connectDatabase()
    return db.collection<GatewayEndpoint>('gateway_endpoints')
}
