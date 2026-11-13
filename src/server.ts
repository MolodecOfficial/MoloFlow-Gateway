// src/server.ts
import {createApp} from './app.js'
import {env} from './config/env.js'
import {connectDatabase} from './database/mongo.js'
import {initGatewayPythonBots, startGatewayKeepAlive} from './plugins/pythonManager.js'

async function start() {
    await connectDatabase()

    const app = await createApp()

    await app.listen({
        port: env.PORT,
        host: env.HOST,
    })

    console.log('MoloFlow Gateway started on port', env.PORT)
    await initGatewayPythonBots()
    startGatewayKeepAlive(env.GATEWAY_PUBLIC_URL)
}

start().catch(error => {
    console.error('Gateway startup error:', error)
    process.exit(1)
})