// src/server.ts
import { createApp } from './app.js'
import { env } from './config/env.js'

let appPromise: any = null

async function getApp() {
    if (!appPromise) {
        appPromise = createApp().then(async (app) => {
            await app.ready()
            return app
        })
    }
    return appPromise
}

// Запуск локально
if (process.env.NODE_ENV !== 'production' || !process.env.VERCEL) {
    const app = await createApp()
    try {
        await app.listen({
            port: env.PORT,
            host: env.HOST,
        })
        console.log('--------------------------------')
        console.log(' MoloFlow Gateway')
        console.log(` http://localhost:${env.PORT}`)
        console.log('--------------------------------')
    } catch (error) {
        app.log.error(error)
        await app.close()
        process.exit(1)
    }
}

// Экспорт для Vercel Serverless
export default async function handler(req: any, res: any) {
    const app = await getApp()
    app.server.emit('request', req, res)
}