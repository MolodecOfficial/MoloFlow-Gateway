// src/app.ts
import Fastify from 'fastify'
import cors from '@fastify/cors'
import { closeMongo, connectMongo } from './database/mongo.js'
import { authPlugin } from './plugins/auth.js'
import connectionRoutes from './routes/connections.js'
import directoryRoutes from './routes/v1/directories.js'
import workspaceRoutes from './routes/v1/workspace.js'
import molodbRoutes from './routes/v1/molodb.js'

export async function createApp() {
    const app = Fastify({
        logger: true,
    })

    // Разрешаем любые запросы с сайтов и любые заголовки (включая x-api-key)
    await app.register(cors, {
        origin: true,
        methods: ['GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS'],
        allowedHeaders: ['Content-Type', 'Authorization', 'X-API-Key'],
    })

    await connectMongo()

    app.get('/health', async () => ({
        status: 'ok',
        service: 'MoloFlow Gateway',
        timestamp: new Date().toISOString(),
    }))

    await app.register(connectionRoutes)
    await app.register(authPlugin)
    await app.register(directoryRoutes)
    await app.register(workspaceRoutes)
    await app.register(molodbRoutes)

    app.addHook('onClose', async () => {
        await closeMongo()
    })

    return app
}