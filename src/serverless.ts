// src/serverless.ts
import {createApp} from './app.js'
import {connectDatabase} from './database/mongo.js'

let appPromise: ReturnType<typeof createApp> | null = null

async function getApp() {
    if (!appPromise) {
        appPromise = (async () => {
            await connectDatabase()
            const app = await createApp({allowBotRuntime: false})
            await app.ready()
            return app
        })().catch((err) => {
            appPromise = null
            throw err
        })
    }
    return appPromise
}

export default async function handler(req: any, res: any) {
    const app = await getApp()
    app.server.emit('request', req, res)
}
