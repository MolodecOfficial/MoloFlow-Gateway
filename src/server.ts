import {createApp} from './app.js'
import {env} from './config/env.js'
import {connectDatabase} from './database/mongo.js'
import {initGatewayPythonBots, startGatewayKeepAlive} from './plugins/pythonManager.js'

process.on('unhandledRejection', (reason) => {
    console.error('[Gateway] Unhandled Promise Rejection (процесс защищён):', reason)
})

process.on('uncaughtException', (error) => {
    console.error('[Gateway] Uncaught Exception (процесс защищён):', error)
})

async function start() {
    await connectDatabase()

    const app = await createApp()

    await app.listen({
        port: env.PORT,
        host: env.HOST,
    })

    console.log('MoloFlow Gateway started on port', env.PORT)
    startGatewayKeepAlive(env.GATEWAY_PUBLIC_URL)

    // Запускаем ботов асинхронно, чтобы сервер сразу принимал /health и API-запросы
    void initGatewayPythonBots().catch((err) => {
        console.error('[Gateway] Ошибка фоновой инициализации ботов:', err)
    })
}

start().catch(error => {
    console.error('Gateway startup error:', error)
    process.exit(1)
})