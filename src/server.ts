import { createApp } from './app.js'
import { env } from './config/env.js'

async function start() {
    const app = await createApp()

    // Render и другие хостинги передают порт через process.env.PORT
    const port = Number(process.env.PORT) || env.PORT
    const host = '0.0.0.0'

    try {
        await app.listen({ port, host })
        console.log('====================================')
        console.log(' MoloFlow Gateway (Connect Style)')
        console.log(` Хост: ${host}`)
        console.log(` Порт: ${port}`)
        console.log(` URL : ${env.BASE_URL}`)
        console.log('====================================')
    } catch (error) {
        app.log.error(error)
        await app.close()
        process.exit(1)
    }
}

start()