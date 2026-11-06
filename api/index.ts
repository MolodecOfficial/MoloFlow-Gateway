// api/index.ts
import { createApp } from '../src/app.js'

let appPromise: any = null

export default async function handler(req: any, res: any) {
    if (!appPromise) {
        appPromise = createApp().then(async (app) => {
            await app.ready()
            return app
        })
    }

    const app = await appPromise
    app.server.emit('request', req, res)
}