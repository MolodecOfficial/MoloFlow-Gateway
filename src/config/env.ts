import dotenv from 'dotenv'
import path from 'node:path'
import {fileURLToPath} from 'node:url'
import {z} from 'zod'

const currentDir = path.dirname(fileURLToPath(import.meta.url))

// src/config/env.ts -> корень проекта
const envPath = path.resolve(currentDir, '../../.env')

const loaded = dotenv.config({
    path: envPath,
    override: false,
})

console.log('ENV PATH:', envPath)
console.log('ENV LOADED:', !loaded.error)

if (loaded.error) {
    console.error('ENV LOAD ERROR:', loaded.error.message)
}

const schema = z.object({
    PORT: z.coerce.number().default(4000),
    HOST: z.string().default('0.0.0.0'),
    MONGODB_URI: z.string().min(1),
    GATEWAY_PUBLISH_KEY: z.string().min(32),
})

const result = schema.safeParse(process.env)

if (!result.success) {
    console.error('Invalid environment configuration:')
    console.error(result.error.flatten().fieldErrors)
    process.exit(1)
}

export const env = result.data
