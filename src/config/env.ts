import dotenv from 'dotenv'
import path from 'node:path'
import {fileURLToPath} from 'node:url'
import {z} from 'zod'

const currentDir = path.dirname(fileURLToPath(import.meta.url))
const envPath = path.resolve(currentDir, '../../.env')

dotenv.config({
    path: envPath,
    override: false,
})

const schema = z.object({
    PORT: z.coerce.number().int().positive().default(4000),
    HOST: z.string().default('0.0.0.0'),
    MONGODB_URI: z.string().min(1),
    GATEWAY_PUBLISH_KEY: z.string().min(32),
    GATEWAY_PUBLIC_URL: z.string().url().optional(),

    // Кластер и лидерство: для 1 контейнера Enzonic используйте 'single'
    GATEWAY_CLUSTER_MODE: z.enum(['single', 'cluster']).default('single'),
    GATEWAY_PRIORITY: z.coerce.number().int().default(100),
    GATEWAY_LEASE_TTL_SEC: z.coerce.number().int().min(15).max(300).default(45),

    // Управление движком и памятью (512 MB cgroup)
    GATEWAY_PYTHON_ENGINE: z.enum(['auto', 'native', 'pyodide']).default('auto'),
    GATEWAY_MEMORY_LIMIT_MB: z.coerce.number().int().min(128).default(512),
    GATEWAY_MEMORY_SOFT_RATIO: z.coerce.number().min(0.5).max(0.95).default(0.84),
    GATEWAY_MEMORY_HARD_RATIO: z.coerce.number().min(0.6).max(0.98).default(0.92),

    // Watchdog и восстановление ботов
    GATEWAY_SUPERVISOR_INTERVAL_MS: z.coerce.number().int().min(5000).default(15000),
    GATEWAY_BOT_STALL_TIMEOUT_SEC: z.coerce.number().int().min(30).default(150),
    GATEWAY_BOT_MAX_RESTARTS_WINDOW: z.coerce.number().int().min(1).default(5),
    GATEWAY_HOT_RELOAD_INTERVAL_MS: z.coerce.number().int().min(5000).default(15000),
    GATEWAY_ENABLE_SELF_PING: z.coerce.boolean().default(false),
})

const result = schema.safeParse(process.env)

if (!result.success) {
    console.error('Invalid environment configuration:')
    console.error(result.error.flatten().fieldErrors)
    process.exit(1)
}

export const env = result.data