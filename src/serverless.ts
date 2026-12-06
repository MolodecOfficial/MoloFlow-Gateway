import type {FastifyInstance} from 'fastify'
import {createApp} from './app.js'

let app: FastifyInstance | null = null

export default async function handler(req: any, res: any) {
    if (!app) {
        app = await createApp({allowBotRuntime: false})
        await app.ready()
    }
    app.server.emit('request', req, res)
}
