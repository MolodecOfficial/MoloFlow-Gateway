// src/server.ts
import {createApp} from './app.js'
import {env} from './config/env.js'
import {closeDatabase, connectDatabase} from './database/mongo.js'
import {gwEvent} from './plugins/logger.js'
import {startGatewayKeepAlive} from './plugins/pythonManager.js'
import {gracefulShutdown, startSupervisor} from './plugins/supervisor.js'

process.on('unhandledRejection', (reason: any) => {
    gwEvent({
        level: 'ERROR',
        scope: 'Gateway',
        event: 'unhandled_rejection',
        message: `UnhandledRejection: ${reason?.stack || reason}`,
    })
})

process.on('uncaughtException', (err: any) => {
    gwEvent({
        level: 'ERROR',
        scope: 'Gateway',
        event: 'uncaught_exception',
        message: `UncaughtException: ${err?.stack || err}`,
        alert: true,
    })
    void gracefulShutdown('uncaughtException', 1)
})

async function start() {
    await connectDatabase()

    const app = await createApp({allowBotRuntime: true})

    await app.listen({
        port: env.PORT,
        host: env.HOST,
    })

    await startSupervisor({
        closeServer: async () => {
            await app.close()
            await closeDatabase()
        },
    })

    startGatewayKeepAlive(env.GATEWAY_PUBLIC_URL)
}

start().catch((error) => {
    console.error('Gateway startup error:', error)
    process.exit(1)
})
