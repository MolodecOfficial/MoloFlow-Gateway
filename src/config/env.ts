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

// Корректный парсер булевых ENV (избегает бага z.coerce.boolean(), где "false" === true)
const boolFromEnv = (defaultVal: boolean) =>
    z.preprocess((val) => {
        if (val === undefined || val === null || val === '') return defaultVal
        if (typeof val === 'boolean') return val
        const s = String(val).trim().toLowerCase()
        if (['1', 'true', 'yes', 'on', 'cluster'].includes(s)) return true
        if (['0', 'false', 'no', 'off', 'single', 'standalone'].includes(s)) return false
        return defaultVal
    }, z.boolean())

const optionalUrlFromEnv = z.preprocess(
    (val) => (typeof val === 'string' && val.trim() === '' ? undefined : val),
    z.string().url().optional()
)

const schema = z.object({
    PORT: z.coerce.number().int().positive().default(4000),
    HOST: z.string().default('0.0.0.0'),
    MONGODB_URI: z.string().min(1),
    GATEWAY_PUBLISH_KEY: z.string().min(32),
    GATEWAY_PUBLIC_URL: optionalUrlFromEnv,
    GATEWAY_INSTANCE_NAME: z.string().optional().default(''),

    // Кластер и лидерство (false = standalone для 1 контейнера Enzonic)
    GATEWAY_CLUSTER_MODE: boolFromEnv(false),
    GATEWAY_PRIORITY: z.coerce.number().int().default(100),
    GATEWAY_LEASE_TTL_SEC: z.coerce.number().int().min(15).max(300).default(45),
    GATEWAY_BOTS_ENABLED: boolFromEnv(true),

    // Движок и память (0 = автоопределение лимита из cgroup)
    GATEWAY_PYTHON_ENGINE: z.enum(['auto', 'native', 'pyodide']).default('auto'),
    GATEWAY_MEMORY_LIMIT_MB: z.coerce.number().int().min(0).default(0),
    GATEWAY_EXIT_ON_MEMORY: boolFromEnv(false),

    // Watchdog и восстановление ботов
    GATEWAY_BOT_STALL_TIMEOUT_SEC: z.coerce.number().int().min(30).default(180),
    GATEWAY_BOT_MAX_RESTARTS_WINDOW: z.coerce.number().int().min(1).default(5),
    GATEWAY_HOT_RELOAD_INTERVAL_MS: z.coerce.number().int().min(5000).default(20_000),
    GATEWAY_ENABLE_SELF_PING: boolFromEnv(false),

    // Логи в БД и алерты Telegram (используются в logger.ts)
    GATEWAY_DB_EVENT_LOGS: boolFromEnv(true),
    GATEWAY_ALERT_TG_TOKEN: z.string().optional().default(''),
    GATEWAY_ALERT_TG_CHAT: z.string().optional().default(''),
    GATEWAY_ALERT_TG_API_BASE: z.string().default('https://api.telegram.org'),
})

const result = schema.safeParse(process.env)

if (!result.success) {
    console.error('Invalid environment configuration:')
    console.error(result.error.flatten().fieldErrors)
    process.exit(1)
}

export const env = result.data
