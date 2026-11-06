import 'dotenv/config'
import { z } from 'zod'

const schema = z.object({
    PORT: z.coerce.number().default(4000),
    HOST: z.string().default('0.0.0.0'),

    MONGODB_URI: z.string().min(1),
    MONGODB_MAIN_DB: z.string().default('MoloFlowDB'),
    MONGODB_CONTROL_DB: z.string().default('moloflow_gateway'),

    GATEWAY_KEY_PEPPER: z.string().min(32),
})

const result = schema.safeParse(process.env)

if (!result.success) {
    console.error('Invalid environment configuration:')
    console.error(result.error.flatten().fieldErrors)
    process.exit(1)
}

export const env = result.data