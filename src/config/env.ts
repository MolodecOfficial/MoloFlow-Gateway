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

    // ── Отказоустойчивость / кластер ──
    // Человекочитаемое имя инстанса (например "oracle", "enzonic"). Видно в логах, алертах и /health.
    GATEWAY_INSTANCE_NAME: z.string().default(''),
    // false — инстанс обслуживает только HTTP API и никогда не запускает ботов.
    GATEWAY_BOTS_ENABLED: bool(true),
    // Приоритет на лидерство. Инстанс с бОльшим приоритетом мягко забирает ботов у меньшего.
    GATEWAY_PRIORITY: z.coerce.number().int().default(0),
    // Время жизни лиза лидера. Если лидер умер — резерв подхватит ботов не позже чем через это время.
    GATEWAY_LEASE_TTL_SEC: z.coerce.number().int().min(15).max(600).default(60),

    // ── Сторож памяти ──
    // Лимит RAM контейнера в МБ (0 — выключено). При превышении 90% — предупреждение/алерт.
    GATEWAY_MEMORY_LIMIT_MB: z.coerce.number().default(0),
    // true — при превышении лимита корректно перезапуститься (нужен супервизор: docker restart / systemd / pm2).
    GATEWAY_EXIT_ON_MEMORY: bool(false),

    // ── Алерты в Telegram (опционально) ──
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
