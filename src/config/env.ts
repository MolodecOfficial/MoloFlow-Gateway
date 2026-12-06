// src/config/env.ts
import dotenv from 'dotenv'
import path from 'node:path'
import {fileURLToPath} from 'node:url'
import {z} from 'zod'

const currentDir = path.dirname(fileURLToPath(import.meta.url))
const envPath = path.resolve(currentDir, '../../.env')

dotenv.config({
    path: envPath,
    override: false,
    quiet: true,
})

const bool = (def: boolean) => z
    .union([z.boolean(), z.string()])
    .optional()
    .transform(v => {
        if (v === undefined || v === '') return def
        if (typeof v === 'boolean') return v
        return ['1', 'true', 'yes', 'on'].includes(v.trim().toLowerCase())
    })

const schema = z.object({
    PORT: z.coerce.number().default(4000),
    HOST: z.string().default('0.0.0.0'),
    MONGODB_URI: z.string().min(1),
    GATEWAY_PUBLISH_KEY: z.string().min(32),
    GATEWAY_PUBLIC_URL: z.string().url().optional(),

    // Имя инстанса для логов и уведомлений (например: enzonic, vps)
    GATEWAY_INSTANCE_NAME: z.string().default(''),
    // false — шлюз обслуживает только HTTP API и не запускает ботов
    GATEWAY_BOTS_ENABLED: bool(true),

    // ── Контроль памяти и самовосстановление ──
    // Лимит RAM контейнера в МБ. 0 — определить автоматически из cgroup контейнера (Docker / Enzonic)
    GATEWAY_MEMORY_LIMIT_MB: z.coerce.number().default(0),
    // Лимит RAM на один процесс Python-бота в МБ (при превышении перезапускается только этот бот)
    BOT_MAX_MEMORY_MB: z.coerce.number().default(300),
    // true — при критической нехватке памяти завершить процесс (только если Docker/хостинг сам поднимает контейнер)
    GATEWAY_EXIT_ON_MEMORY: bool(false),

    // ── Логирование важных событий ──
    // Писать в MongoDB (gateway_events) ТОЛЬКО важные события: старт, падение/подъём бота, остановка (без периодического спама)
    GATEWAY_DB_EVENT_LOGS: bool(true),

    // ── Кластер из нескольких хостингов (по умолчанию выключен — без лишних запросов к БД) ──
    GATEWAY_CLUSTER_MODE: bool(false),
    GATEWAY_PRIORITY: z.coerce.number().int().default(0),
    GATEWAY_LEASE_TTL_SEC: z.coerce.number().int().min(30).max(600).default(90),

    // ── Уведомления в Telegram о сбоях и перезапусках (опционально) ──
    GATEWAY_ALERT_TG_TOKEN: z.string().default(''),
    GATEWAY_ALERT_TG_CHAT: z.string().default(''),
    GATEWAY_ALERT_TG_API_BASE: z.string().default('https://api.telegram.org'),
})

const result = schema.safeParse(process.env)

if (!result.success) {
    console.error('Invalid environment configuration:')
    console.error(result.error.flatten().fieldErrors)
    process.exit(1)
}

export const env = result.data
