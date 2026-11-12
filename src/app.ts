import Fastify from 'fastify'
import cors from '@fastify/cors'
import {publishRoutes} from './routes/publish.js'
import {publicRoutes} from './routes/public.js'

export async function createApp() {
    const app = Fastify({
        logger: true,
        bodyLimit: 10 * 1024 * 1024,
    })

    await app.register(cors, {
        origin: false,
    })

    await app.register(publishRoutes)
    await app.register(publicRoutes)

    app.get('/health', async () => ({
        success: true,
        service: 'MoloFlow Gateway',
    }))

    return app
}
