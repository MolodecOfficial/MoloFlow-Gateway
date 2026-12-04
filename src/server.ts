import {createApp} from './app.js'
import {env} from './config/env.js'
import {connectDatabase} from './database/mongo.js'
import {startGatewayKeepAlive} from './plugins/pythonManager.js'
import {gracefulShutdown, recordEvent, startSupervisor} from './plugins/supervisor.js'

// Защита процесса от падения из-за единичных ошибок в пользовательских ботах.
// Но если ошибки сыплются лавиной — процесс, скорее всего, в битом состоянии: перезапускаемся
// (под docker restart / systemd / pm2 это даёт чистый рестарт вместо «зомби», который отвечает 503).
const fatalErrors: number[] = []

function onFatal(kind: string, error: unknown) {
    console.error(`[Gateway] ${kind} (процесс защищён):`, error)
    const message = error instanceof Error ? `${error.message}\n${error.stack || ''}` : String(error)
    try {
        recordEvent(kind, message.slice(0, 1500))
    } catch {
        // ignore
    }
    const now = Date.now()
    fatalErrors.push(now)
    while (fatalErrors.length && now - fatalErrors[0] > 60_000) fatalErrors.shift()
    if (fatalErrors.length >= 20) {
        void gracefulShutdown(`${fatalErrors.length} критических ошибок за минуту`, 1)
    }
}

process.on('unhandledRejection', (reason) => onFatal('unhandledRejection', reason))
process.on('uncaughtException', (error) => onFatal('uncaughtException', error))

async function start() {
    await connectDatabase()

    const app = await createApp()

    await app.listen({
        port: env.PORT,
        host: env.HOST,
    })

    console.log('MoloFlow Gateway started on port', env.PORT)
    startGatewayKeepAlive(env.GATEWAY_PUBLIC_URL)

    // Супервизор сам решает, запускать ли ботов: только инстанс-лидер кластера поднимает ботов,
    // резервные ждут и подхватывают, если лидер умер.
    await startSupervisor({closeServer: () => app.close()})
}

start().catch(error => {
    console.error('Gateway startup error:', error)
    process.exit(1)
})
