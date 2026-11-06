// src/app.ts
import Fastify from 'fastify'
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

    await connectMongo()

    // Проверка здоровья
    app.get('/health', async () => ({
        status: 'ok',
        service: 'MoloFlow Gateway',
        timestamp: new Date().toISOString(),
    }))

    // Роут подключения (публичный, выдает apiKey)
    await app.register(connectionRoutes)

    // Плагин авторизации для всех защищенных API
    await app.register(authPlugin)

    // Версионированные роуты данных
    await app.register(directoryRoutes)
    await app.register(workspaceRoutes)
    await app.register(molodbRoutes)

    app.addHook('onClose', async () => {
        await closeMongo()
    })

    return app
}