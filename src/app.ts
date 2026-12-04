import Fastify from 'fastify'
import cors from '@fastify/cors'
import {publishRoutes} from './routes/publish.js'
import {publicRoutes} from './routes/public.js'
import {molodbRoutes} from './routes/molodb.js'
import {timingSafeEqual} from 'node:crypto'
import {env} from './config/env.js'
import {ensureGatewayBotsAlive, getAllGatewayBotsSummary} from './plugins/pythonManager.js'
import {getClusterInfo, getSupervisorInfo} from './plugins/supervisor.js'

function hasPublishKey(token: unknown): boolean {
    if (typeof token !== 'string') return false
    const a = Buffer.from(token)
    const b = Buffer.from(env.GATEWAY_PUBLISH_KEY)
    return a.length === b.length && a.length > 0 && timingSafeEqual(a, b)
}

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
        const sup = getSupervisorInfo()
        return {
            success: true,
            service: 'MoloFlow Gateway',
            uptime: Math.floor(process.uptime()),
            instance: sup.name,
            role: sup.leader ? 'leader' : 'standby',
            bots: getAllGatewayBotsSummary(),
        }
    })

    // Диагностика кластера: кто лидер, кто жив, сколько памяти, почему умерли прошлые запуски.
    app.get('/health/cluster', async (request, reply) => {
        if (!hasPublishKey(request.headers['x-gateway-publish-key'])) {
            return reply.code(401).send({success: false, error: 'Unauthorized'})
        }
        return {success: true, self: getSupervisorInfo(), ...(await getClusterInfo())}
    })

    return app
}