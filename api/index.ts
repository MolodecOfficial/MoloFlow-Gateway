// api/index.ts
import type { VercelRequest, VercelResponse } from '@vercel/node'
import { createApp } from '../src/app.js'

let appPromise: ReturnType<typeof createApp> | null = null

export default async function handler(req: VercelRequest, res: VercelResponse) {
    if (!appPromise) {
        appPromise = createApp().then(async (app) => {
            await app.ready()
            return app
        })
    }

    const app = await appPromise

    // Прокидываем запрос в Fastify
    app.server.emit('request', req, res)
}