import {createApp} from './app.js'
import {env} from './config/env.js'
import {connectDatabase} from './database/mongo.js'

async function start() {
    await connectDatabase()

    const app = await createApp()

    await app.listen({
        port: env.PORT,
        host: env.HOST,
    })

    console.log('MoloFlow Gateway started')
}

start().catch(error => {
    console.error('Gateway startup error:', error)
    process.exit(1)
})
