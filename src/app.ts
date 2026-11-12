import Fastify from 'fastify'
import cors from '@fastify/cors'
import { closeMongo, connectMongo } from './database/mongo.js'
import publicRoutes from './routes/public.js'

export async function createApp() {
    const app = Fastify({ logger: true, bodyLimit: 10 * 1024 * 1024 })
    await app.register(cors, {
        origin: true,
        methods: ['GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS'],
        allowedHeaders: ['Content-Type', 'X-Molo-Key', 'Authorization'],
    })

    await connectMongo()
    app.get('/health', async () => ({ status: 'ok', service: 'MoloFlow Gateway', mode: 'read-only-proxy', timestamp: new Date().toISOString() }))
    await app.register(publicRoutes)
    app.addHook('onClose', async () => { await closeMongo() })
    return app
}
