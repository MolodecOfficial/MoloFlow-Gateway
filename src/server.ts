import {createApp} from './app.js'
import {env} from './config/env.js'
import {closeDatabase, connectDatabase} from './database/mongo.js'
import {startClusterElection, stopClusterElection} from './plugins/clusterManager.js'
import {initGatewayPythonBots, shutdownAllBots, startGatewayKeepAlive,} from './plugins/pythonManager.js'

let shuttingDown = false

async function start() {
    await connectDatabase()
    const app = await createApp()

    const gracefulShutdown = async (signal: string) => {
        if (shuttingDown) return
        shuttingDown = true
        console.log(`[Gateway] Received ${signal}, starting graceful shutdown...`)

        const forceTimer = setTimeout(() => {
            console.error('[Gateway] Graceful shutdown timed out, forcing exit')
            process.exit(1)
        }, 12_000)
        forceTimer.unref?.()

        try {
            await shutdownAllBots()
            await stopClusterElection()
            await app.close()
            await closeDatabase()
            clearTimeout(forceTimer)
            console.log('[Gateway] Clean shutdown complete')
            process.exit(0)
        } catch (err) {
            console.error('[Gateway] Error during shutdown:', err)
            process.exit(1)
        }
    }

    process.on('SIGTERM', () => {
        void gracefulShutdown('SIGTERM')
    })
    process.on('SIGINT', () => {
        void gracefulShutdown('SIGINT')
    })

    process.on('unhandledRejection', (reason) => {
        console.error('[Gateway] Unhandled Promise Rejection:', reason)
    })
    process.on('uncaughtException', (err) => {
        console.error('[Gateway] Uncaught Exception:', err)
        void gracefulShutdown('uncaughtException')
    })

    await app.listen({
        port: env.PORT,
        host: env.HOST,
    })

    console.log(`MoloFlow Gateway listening on ${env.HOST}:${env.PORT} (mode=${env.GATEWAY_CLUSTER_MODE})`)

    await startClusterElection({
        onBecomeLeader: async () => {
            await initGatewayPythonBots()
            startGatewayKeepAlive(env.GATEWAY_PUBLIC_URL)
        },
        onLoseLeader: async () => {
            await shutdownAllBots()
        },
    })
}

start().catch((error) => {
    console.error('Gateway startup error:', error)
    process.exit(1)
})