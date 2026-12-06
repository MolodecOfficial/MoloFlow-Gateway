import Fastify from 'fastify'
import cors from '@fastify/cors'
import {publishRoutes} from './routes/publish.js'
import {publicRoutes} from './routes/public.js'
import {molodbRoutes} from './routes/molodb.js'
import {verifyPublishKey} from './plugins/auth.js'
import {gwLog} from './plugins/logger.js'
import {ensureGatewayJsBotsAlive} from './plugins/jsBotManager.js'
import {ensureGatewayBotsAlive} from './plugins/pythonManager.js'
import {getCombinedBotsSummary, getDiagnosticsReport, getSupervisorInfo} from './plugins/supervisor.js'

export async function createApp(options: { allowBotRuntime?: boolean } = {}) {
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
    await publishRoutes(app, {allowBotRuntime: options.allowBotRuntime !== false})
    await app.register(publicRoutes)

    // Публичный пинг для cron-job.org / UptimeRobot: будит хостинг и в фоне сверяет, что все боты живы
    app.get('/health', async () => {
        if (options.allowBotRuntime !== false) {
            void ensureGatewayBotsAlive()
            void ensureGatewayJsBotsAlive()
        }
        const sup = getSupervisorInfo()
        return {
            success: true,
            service: 'MoloFlow Gateway',
            uptime: Math.floor(process.uptime()),
            instance: sup.name,
            role: sup.role,
            memory: sup.memory,
            bots: getCombinedBotsSummary(),
        }
    })

    // Полная диагностика: логи каждого бота, память, события перезапусков (по ключу публикации)
    const handleDiagnostics = async (request: any, reply: any) => {
        const key = request.headers['x-gateway-publish-key'] || request.query?.key
        if (!verifyPublishKey(key)) {
            return reply.code(401).send({success: false, error: 'Unauthorized'})
        }
        return {success: true, ...(await getDiagnosticsReport())}
    }

    app.get('/health/diagnostics', handleDiagnostics)
    app.get('/health/cluster', handleDiagnostics)

    return app
}
