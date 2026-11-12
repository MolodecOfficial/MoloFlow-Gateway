
import dotenv from 'dotenv'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { z } from 'zod'

const currentDir = path.dirname(fileURLToPath(import.meta.url))

// src/config/env.ts → корень проекта
const envPath = path.resolve(currentDir, '../../.env')

const dotenvResult = dotenv.config({ path: envPath })

if (dotenvResult.error) {
    console.error('Не удалось загрузить .env:', dotenvResult.error.message)
}

const schema = z.object({
    PORT: z.coerce.number().default(4000),
    HOST: z.string().default('0.0.0.0'),
    MONGODB_URI: z.string().min(1),
    MOLOFLOW_ORIGIN_URL: z.string().url(),
})

const result = schema.safeParse(process.env)

if (!result.success) {
    console.error('Invalid environment configuration:')
    console.error(result.error.flatten().fieldErrors)
    process.exit(1)
}

export const env = result.data
