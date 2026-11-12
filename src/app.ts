import Fastify from 'fastify'
import cors from '@fastify/cors'
import { closeMongo, connectMongo } from './database/mongo.js'
import adminRoutes from './routes/admin.js'
import connectRoutes from './routes/connect.js'
import connectionRoutes from './routes/connections.js'

export async function createApp() {
    const app = Fastify({
        logger: true,
    })

    // Разрешаем любые запросы с фронтендов и доступ к заголовкам X-Molo-Key и ETag
    await app.register(cors, {
        origin: true,
        methods: ['GET', 'POST', 'PUT', 'DELETE', 'OPTIONS'],
        allowedHeaders: [
            'Content-Type',
            'Authorization',
            'X-Molo-Key',
            'x-molo-key',
            'If-None-Match',
        ],
        exposedHeaders: ['ETag'],
    })

    await connectMongo()

    // Проверка жизнеспособности
    app.get('/health', async () => ({
        status: 'ok',
        service: 'MoloFlow Gateway (Connect Engine)',
        timestamp: new Date().toISOString(),
    }))

    // Регистрация роутов Connect
    await app.register(adminRoutes)
    await app.register(connectRoutes)
    await app.register(connectionRoutes)

    app.addHook('onClose', async () => {
        await closeMongo()
    })

    return app
}