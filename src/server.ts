import {createApp} from './app.js'
import {env} from './config/env.js'
import {connectDatabase} from './database/mongo.js'
import {gwEvent} from './plugins/logger.js'
import {startGatewayKeepAlive} from './plugins/pythonManager.js'
import {gracefulShutdown, startSupervisor} from './plugins/supervisor.js'

const fatalErrors: number[] = []

function onFatal(kind: string, error: unknown) {
    const message = error instanceof Error ? `${error.message}\n${error.stack || ''}` : String(error)
    gwEvent({
        level: 'ERROR',
        scope: 'Gateway',
        event: kind,
        message: `${kind}: ${message.slice(0, 1200)}`,
        alert: true,
    })

    const now = Date.now()
    fatalErrors.push(now)
    while (fatalErrors.length && now - fatalErrors[0] > 60_000) {
        fatalErrors.shift()
    }
    // Защита от зависания процесса при лавине фатальных сбоев
    if (fatalErrors.length >= 25) {
        void gracefulShutdown(`${fatalErrors.length} фатальных ошибок за минуту`, 1)
    }
}

process.on('unhandledRejection', (reason) => onFatal('unhandled_rejection', reason))
process.on('uncaughtException', (error) => onFatal('uncaught_exception', error))

async function start() {
    await connectDatabase()

    const app = await createApp()

    await app.listen({
        port: env.PORT,
        host: env.HOST,
    })

    startGatewayKeepAlive(env.GATEWAY_PUBLIC_URL)
    await startSupervisor({closeServer: () => app.close()})
}

start().catch(error => {
    console.error('[Gateway] Критическая ошибка запуска:', error)
    process.exit(1)
})
