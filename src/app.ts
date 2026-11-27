import Fastify from 'fastify'
import cors from '@fastify/cors'
import {publishRoutes} from './routes/publish.js'
import {publicRoutes} from './routes/public.js'
import {molodbRoutes} from './routes/molodb.js'
import {ensureGatewayBotsAlive, getAllGatewayBotsSummary} from './plugins/pythonManager.js'

export async function createApp() {
    const app = Fastify({
        logger: true,
        bodyLimit: 10 * 1024 * 1024,
    })

    await app.register(cors, {
        origin: true,
        methods: ['GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS'],
        allowedHeaders: ['Content-Type', 'Authorization', 'X-Molo-Key', 'X-Api-Key', 'x-molo-db-token'],
    })

    await app.register(molodbRoutes)
    await app.register(publishRoutes)
    await app.register(publicRoutes)

    app.get('/health', async () => {
        // Не блокируем healthcheck хостинга — оживление ботов идёт в фоне с троттлингом
        void ensureGatewayBotsAlive()
        return {
            success: true,
            service: 'MoloFlow Gateway',
            uptime: Math.floor(process.uptime()),
            bots: getAllGatewayBotsSummary(),
        }
    })

    return app
}