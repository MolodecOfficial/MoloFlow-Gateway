import Fastify from 'fastify'
import cors from '@fastify/cors'
import {timingSafeEqual} from 'node:crypto'
import {env} from './config/env.js'
import {publishRoutes} from './routes/publish.js'
import {publicRoutes} from './routes/public.js'
import {molodbRoutes} from './routes/molodb.js'
import {gwLog} from './plugins/logger.js'
import {ensureGatewayBotsAlive, getAllGatewayBotsSummary} from './plugins/pythonManager.js'
import {getDiagnosticsReport, getSupervisorInfo} from './plugins/supervisor.js'

function hasPublishKey(token: unknown): boolean {
    if (typeof token !== 'string') return false
    const a = Buffer.from(token)
    const b = Buffer.from(env.GATEWAY_PUBLISH_KEY)
    return a.length === b.length && a.length > 0 && timingSafeEqual(a, b)
}

export async function createApp() {
    const app = Fastify({
        logger: false,
        bodyLimit: 10 * 1024 * 1024,
    })

    app.setErrorHandler((error: any, request, reply) => {
        const status = Number(error?.statusCode) || 500
        gwLog(
            status >= 500 ? 'ERROR' : 'WARN',
            'HTTP',
            `${request.method} ${request.url} -> ${status}: ${error?.message || error}`
        )
        reply.status(status).send({
            success: false,
            error: error?.message || 'Internal Server Error',
        })
    })

    await app.register(cors, {
        origin: true,
        methods: ['GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS'],
        allowedHeaders: ['Content-Type', 'Authorization', 'X-Molo-Key', 'X-Api-Key', 'x-molo-db-token', 'x-gateway-publish-key'],
    })

    await app.register(molodbRoutes)
    await app.register(publishRoutes)
    await app.register(publicRoutes)

    // Публичный пинг для cron-job.org / UptimeRobot: будит хостинг и в фоне сверяет, что все боты живы
    app.get('/health', async () => {
        void ensureGatewayBotsAlive()
        const sup = getSupervisorInfo()
        return {
            success: true,
            service: 'MoloFlow Gateway',
            uptime: Math.floor(process.uptime()),
            instance: sup.name,
            role: sup.role,
            memory: sup.memory,
            bots: getAllGatewayBotsSummary(),
        }
    })

    // Полная диагностика: логи каждого бота, память, события перезапусков (по ключу публикации)
    const handleDiagnostics = async (request: any, reply: any) => {
        const key = request.headers['x-gateway-publish-key'] || request.query?.key
        if (!hasPublishKey(key)) {
            return reply.code(401).send({success: false, error: 'Unauthorized'})
        }
        return {success: true, ...(await getDiagnosticsReport())}
    }

    app.get('/health/diagnostics', handleDiagnostics)
    app.get('/health/cluster', handleDiagnostics)

    return app
}
