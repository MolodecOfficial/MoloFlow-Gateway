// src/server.ts
import { createApp } from './app.js'
import { env } from './config/env.js'

async function start() {
    const app = await createApp()

    // Render автоматически передает свой порт в process.env.PORT
    const port = Number(process.env.PORT) || env.PORT
    const host = '0.0.0.0' // Обязательно для внешних подключений!

    try {
        await app.listen({
            port,
            host,
        })

        console.log('--------------------------------')
        console.log(' MoloFlow Gateway запущен')
        console.log(` Порт: ${port}`)
        console.log(` Хост: ${host}`)
        console.log('--------------------------------')
    } catch (error) {
        app.log.error(error)
        await app.close()
        process.exit(1)
    }
}

start()