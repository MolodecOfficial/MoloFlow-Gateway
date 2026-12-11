// src/routes/publish.ts
import type {FastifyInstance} from 'fastify'
import {type GatewayModuleBundle, getEndpoints} from '../database/mongo.js'
import {hashKey, verifyPublishKey} from '../plugins/auth.js'
import {
    ensureGatewayJsBotsAlive,
    getAllGatewayJsBotsDetails,
    getGatewayJsBotStatus,
    isJsBotCode,
    restartGatewayJsBot,
    startGatewayJsBot,
    stopGatewayJsBot
} from '../plugins/jsBotManager.js'
import {
    ensureGatewayBotsAlive,
    getAllGatewayBotsDetails,
    getGatewayBotStatus,
    isBotPythonCode,
    loadModuleBundleFromDb,
    mergeBundleWithVendor,
    restartGatewayPythonBot,
    startGatewayPythonBot,
    stopGatewayPythonBot
} from '../plugins/pythonManager.js'

async function startBotWithQuickWait(bundle: GatewayModuleBundle, slug: string, file?: string) {
    const isJs = bundle.format === 'js' || bundle.format === 'ts'
    const startPromise = isJs
        ? startGatewayJsBot(bundle, slug, file)
        : startGatewayPythonBot(bundle, slug, file)
    startPromise.catch(() => {
    })
    await Promise.race([
        startPromise,
        new Promise((resolve) => setTimeout(resolve, 3000)),
    ])
    return isJs
        ? getGatewayJsBotStatus(bundle.enterpriseId, bundle.moduleId)
        : getGatewayBotStatus(bundle.enterpriseId, bundle.moduleId)
}

export async function publishRoutes(app: FastifyInstance, options: { allowBotRuntime?: boolean } = {}) {
    const allowBotRuntime = options.allowBotRuntime !== false
    app.post('/api/v1/publish', async (request, reply) => {
        const token = request.headers['x-gateway-publish-key']
        if (!verifyPublishKey(token)) {
            return reply.code(401).send({success: false, error: 'Unauthorized'})
        }

        const body = request.body as {
            endpointId?: string
            enterpriseId: string
            name?: string
            slug: string
            moduleId?: string
            file?: string
            format?: 'py' | 'js' | 'ts' | 'vue'
            isBot?: boolean
            moduleBundle?: GatewayModuleBundle
            methods?: string[]
            data: unknown
            keyHash?: string
            moloKey?: string
        }

        if (!body || !body.enterpriseId || !body.slug || body.data === undefined) {
            return reply.code(400).send({
                success: false,
                error: 'Invalid payload: enterpriseId, slug and data are required'
            })
        }

        const endpoints = await getEndpoints()
        const endpointId = body.endpointId || `${body.enterpriseId}_${body.slug}`

        const fresh = body.moduleId
            ? await loadModuleBundleFromDb(body.enterpriseId, body.moduleId)
            : null
        const bundle = mergeBundleWithVendor(fresh, body.moduleBundle)

        const format = body.format || bundle?.format || 'js'
        const isBot = body.isBot ?? (bundle
            ? (format === 'py' ? isBotPythonCode(bundle.code, bundle.files) : (format === 'js' || format === 'ts') ? isJsBotCode(bundle.code, bundle.files) : false)
            : false)

        const update: Record<string, unknown> = {
            endpointId,
            enterpriseId: body.enterpriseId,
            name: body.name || body.slug,
            slug: body.slug,
            moduleId: body.moduleId || '',
            file: body.file || '',
            format,
            isBot,
            moduleBundle: bundle,
            methods: Array.isArray(body.methods) ? body.methods : ['GET'],
            data: body.data,
            enabled: true,
            updatedAt: new Date()
        }

        if (body.keyHash) {
            update.keyHash = body.keyHash.toLowerCase()
        } else if (body.moloKey) {
            update.keyHash = hashKey(body.moloKey)
        }

        await endpoints.updateOne(
            {enterpriseId: body.enterpriseId, slug: body.slug},
            {
                $set: update,
                $setOnInsert: {createdAt: new Date()}
            },
            {upsert: true}
        )

        let botStatus = null
        if (allowBotRuntime && (format === 'py' || format === 'js' || format === 'ts') && isBot && bundle) {
            const st = await startBotWithQuickWait(bundle, body.slug, body.file)
            botStatus = {status: st?.status || 'starting', pid: st?.pid}
        }

        return {
            success: true,
            endpointId,
            slug: body.slug,
            updated: true,
            bot: botStatus
        }
    })

    app.post('/api/v1/unpublish', async (request, reply) => {
        const token = request.headers['x-gateway-publish-key']
        if (!verifyPublishKey(token)) {
            return reply.code(401).send({success: false, error: 'Unauthorized'})
        }

        const body = request.body as { enterpriseId: string; slug: string; moduleId?: string }
        if (!body?.enterpriseId || !body?.slug) {
            return reply.code(400).send({success: false, error: 'enterpriseId and slug are required'})
        }

        const endpoints = await getEndpoints()
        const ep = await endpoints.findOne({enterpriseId: body.enterpriseId, slug: body.slug})
        const modId = body.moduleId || ep?.moduleId
        if (modId) {
            await Promise.all([
                stopGatewayPythonBot(body.enterpriseId, String(modId)),
                stopGatewayJsBot(body.enterpriseId, String(modId))
            ])
        }

        await endpoints.updateOne(
            {enterpriseId: body.enterpriseId, slug: body.slug},
            {$set: {enabled: false, updatedAt: new Date()}}
        )

        return {success: true, unpublished: true}
    })

    app.get('/api/v1/bots', async (request, reply) => {
        const token = request.headers['x-gateway-publish-key']
        if (!verifyPublishKey(token)) {
            return reply.code(401).send({success: false, error: 'Unauthorized'})
        }
        return {
            success: true,
            bots: [...getAllGatewayBotsDetails(true), ...getAllGatewayJsBotsDetails(true)],
        }
    })

    app.post('/api/v1/bots', async (request, reply) => {
        const token = request.headers['x-gateway-publish-key']
        if (!verifyPublishKey(token)) {
            return reply.code(401).send({success: false, error: 'Unauthorized'})
        }

        const body = request.body as {
            action: 'start' | 'restart' | 'stop' | 'status' | 'revive_all'
            enterpriseId: string
            moduleId: string
            slug?: string
            moduleBundle?: GatewayModuleBundle
        }

        if (!allowBotRuntime && body.action !== 'status') {
            return reply.code(503).send({
                success: false,
                error: 'Bot runtime is disabled in serverless mode. Run bots on the persistent Gateway server.',
            })
        }

        if (body.action === 'revive_all') {
            const [pyRes, jsRes] = await Promise.all([
                ensureGatewayBotsAlive(true),
                ensureGatewayJsBotsAlive(true),
            ])
            return {
                success: true,
                checked: pyRes.checked + jsRes.checked,
                revived: pyRes.revived + jsRes.revived,
                bots: [...getAllGatewayBotsDetails(false), ...getAllGatewayJsBotsDetails(false)],
            }
        }

        if (body.action === 'stop') {
            await Promise.all([
                stopGatewayPythonBot(body.enterpriseId, body.moduleId),
                stopGatewayJsBot(body.enterpriseId, body.moduleId),
            ])
            return {success: true, running: false}
        }

        if (body.action === 'status') {
            const st = getGatewayJsBotStatus(body.enterpriseId, body.moduleId) || getGatewayBotStatus(body.enterpriseId, body.moduleId)
            return {success: true, status: st}
        }

        if (body.action === 'restart') {
            const ok = (await restartGatewayJsBot(body.enterpriseId, body.moduleId, 'ручной перезапуск через API')) ||
                (await restartGatewayPythonBot(body.enterpriseId, body.moduleId, 'ручной перезапуск через API'))
            if (ok) {
                const st = getGatewayJsBotStatus(body.enterpriseId, body.moduleId) || getGatewayBotStatus(body.enterpriseId, body.moduleId)
                return {success: true, running: st?.running ?? true, status: st?.status || 'running', pid: st?.pid, logs: st?.logs || []}
            }
        }

        const fresh = await loadModuleBundleFromDb(body.enterpriseId, body.moduleId)
        const bundle = mergeBundleWithVendor(fresh, body.moduleBundle)
        if (!bundle) {
            return reply.code(404).send({success: false, error: 'Module bundle not found'})
        }

        const st = await startBotWithQuickWait(bundle, body.slug || `py/${bundle.fileName}`)
        return {
            success: true,
            running: st?.running ?? true,
            status: st?.status || 'starting',
            pid: st?.pid,
            logs: st?.logs || []
        }
    })
}
