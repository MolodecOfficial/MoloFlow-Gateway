import Fastify from 'fastify'
import cors from '@fastify/cors'
import {publishRoutes} from './routes/publish.js'
import {publicRoutes} from './routes/public.js'
import {molodbRoutes} from './routes/molodb.js'
import {checkMongoHealth} from './database/mongo.js'
import {getClusterState, isGatewayLeader} from './plugins/clusterManager.js'
import {getMemorySnapshot} from './plugins/memoryMonitor.js'
import {isInitialBootCompleted, listGatewayBotsSummary, triggerBackgroundReconcile,} from './plugins/pythonManager.js'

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

    app.get('/health', async (_req, reply) => {
        // Не блокируем HTTP-ответ запуском Pyodide: сверяем ботов в фоне через mutex
        if (isGatewayLeader()) {
            triggerBackgroundReconcile()
        }

        const [mongo, memory] = await Promise.all([
            checkMongoHealth(),
            Promise.resolve(getMemorySnapshot()),
        ])

        const cluster = getClusterState()
        const bots = listGatewayBotsSummary()
        const bootCompleted = isInitialBootCompleted()

        // Честная диагностика статуса: не маскируем падение БД или всех ботов под healthy
        const hasBotFailure = cluster.role === 'leader' && bootCompleted && bots.total > 0 && bots.running === 0
        const healthy = mongo.connected && !hasBotFailure && memory.pressure !== 'critical'

        const status = !mongo.connected
            ? 'db_error'
            : memory.pressure === 'critical'
                ? 'memory_critical'
                : !bootCompleted && cluster.role === 'leader'
                    ? 'starting'
                    : hasBotFailure
                        ? 'degraded'
                        : 'ok'

        return reply.code(healthy ? 200 : 503).send({
            success: healthy,
            status,
            service: 'MoloFlow Gateway',
            uptime: Math.floor(process.uptime()),
            instance: cluster.instanceId,
            role: cluster.role,
            cluster,
            mongo,
            memory,
            bots,
        })
    })

    return app
}