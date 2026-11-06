import type { FastifyInstance } from 'fastify'
import { createApp } from './app.js'

let app: FastifyInstance | null = null

export default async function handler(req: any, res: any) {
    if (!app) {
        app = await createApp()
        await app.ready()
    }

    // Передаем запрос из Vercel Serverless Function внутрь Fastify
    app.server.emit('request', req, res)
}