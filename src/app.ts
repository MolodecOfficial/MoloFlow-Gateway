// src/app.ts
import Fastify from 'fastify'
import cors from '@fastify/cors'
import {checkMongoHealth} from './database/mongo.js'
import {verifyPublishKey} from './plugins/auth.js'
import {ensureGatewayJsBotsAlive} from './plugins/jsBotManager.js'
import {isBotLeader} from './plugins/leader.js'
import {isInitialBootCompleted, triggerBackgroundReconcile} from './plugins/pythonManager.js'
import {getCombinedBotsSummary, getDiagnosticsReport, getSupervisorInfo} from './plugins/supervisor.js'
import {molodbRoutes} from './routes/molodb.js'
import {publicRoutes} from './routes/public.js'
import {publishRoutes} from './routes/publish.js'

export interface CreateAppOptions {
    allowBotRuntime?: boolean
}

export async function createApp(options: CreateAppOptions = {}) {
    const allowBotRuntime = options.allowBotRuntime !== false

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
    await app.register(publishRoutes, {allowBotRuntime})
    await app.register(publicRoutes)

    app.get('/health', async (_req, reply) => {
        if (allowBotRuntime && isBotLeader()) {
            triggerBackgroundReconcile()
            void ensureGatewayJsBotsAlive(false)
        }

        const mongo = await checkMongoHealth()
        const supervisor = getSupervisorInfo()
        const bots = getCombinedBotsSummary()
        const bootCompleted = isInitialBootCompleted()

        const hasBotFailure =
            allowBotRuntime &&
            supervisor.role === 'leader' &&
            bootCompleted &&
            bots.total > 0 &&
            bots.running === 0 &&
            bots.starting === 0

        const memUsage = supervisor.memory.usagePercent ?? 0
        const memCritical = memUsage >= 97
        const healthy = mongo.connected && !hasBotFailure && !memCritical

        const status = !mongo.connected
            ? 'db_error'
            : memCritical
                ? 'memory_critical'
                : allowBotRuntime && !bootCompleted && supervisor.role === 'leader'
                    ? 'starting'
                    : hasBotFailure
                        ? 'degraded'
                        : 'ok'

        return reply.code(healthy ? 200 : 503).send({
            success: healthy,
            status,
            service: 'MoloFlow Gateway',
            uptime: Math.floor(process.uptime()),
            instance: supervisor.instanceId,
            role: supervisor.role,
            supervisor,
            mongo,
            bots,
        })
    })

    app.get('/health/diagnostics', async (request, reply) => {
        const token = request.headers['x-gateway-publish-key']
        if (!verifyPublishKey(token)) {
            return reply.code(401).send({success: false, error: 'Unauthorized'})
        }
        return {
            success: true,
            ...(await getDiagnosticsReport()),
        }
    })

    return app
}
