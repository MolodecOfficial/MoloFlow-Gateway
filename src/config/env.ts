import 'dotenv/config'
import { z } from 'zod'

const schema = z.object({
    PORT: z.coerce.number().default(4000),
    HOST: z.string().default('0.0.0.0'),

    MONGODB_URI: z.string().min(1, 'MONGODB_URI обязателен'),
    MONGODB_MAIN_DB: z.string().default('MoloFlowDB'),
    MONGODB_CONTROL_DB: z.string().default('MoloFlow_Gateway'),

    // Секретный токен администратора для публикации из MoloFlow
    // Поддерживаются обе переменные для совместимости
    PUBLISH_TOKEN: z.string().min(8).default('Y7Uy-54rtUGbERdqoK5uXPrORZTBXF4wI9s3kphSsaOspdxIbhptUhxTUCgf5N60'),
    MOLOFLOW_CONNECT_PUBLISH_KEY: z.string().optional(),

    // Публичный URL этого Gateway (для генерации ссылок)
    BASE_URL: z.string().default('http://localhost:4000'),

    GATEWAY_KEY_PEPPER: z.string().default('moloflow_gateway_secret_pepper_key_32chars'),
})

const parsed = schema.safeParse(process.env)

if (!parsed.success) {
    console.error('❌ Ошибка конфигурации переменных окружения:')
    console.error(parsed.error.flatten().fieldErrors)
    process.exit(1)
}

// Приоритет переменной из Connect
const publishKey = parsed.data.MOLOFLOW_CONNECT_PUBLISH_KEY || parsed.data.PUBLISH_TOKEN

export const env = {
    ...parsed.data,
    PUBLISH_TOKEN: publishKey,
}