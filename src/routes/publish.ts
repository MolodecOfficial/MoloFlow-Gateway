// src/routes/publish.ts
import type {FastifyInstance} from 'fastify'
import {timingSafeEqual} from 'node:crypto'
import {type GatewayModuleBundle, getEndpoints} from '../database/mongo.js'
import {hashKey} from '../plugins/auth.js'
import {env} from '../config/env.js'
import {
    getGatewayBotStatus,
    isBotPythonCode,
    loadModuleBundleFromDb,
    startGatewayPythonBot,
    stopGatewayPythonBot
} from '../plugins/pythonManager.js'

function verifyPublishKey(token: unknown): boolean {
    if (typeof token !== 'string') return false
    const a = Buffer.from(token)
    const b = Buffer.from(env.GATEWAY_PUBLISH_KEY)
    if (a.length !== b.length || a.length === 0) return false
    return timingSafeEqual(a, b)
}

export async function publishRoutes(app: FastifyInstance) {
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

        let bundle = body.moduleBundle || null
        if (!bundle && body.moduleId) {
            bundle = await loadModuleBundleFromDb(body.enterpriseId, body.moduleId)
        }

        const format = body.format || bundle?.format || 'js'
        const isBot = body.isBot ?? (format === 'py' && bundle ? isBotPythonCode(bundle.code, bundle.files) : false)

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
        if (format === 'py' && isBot && bundle) {
            const started = await startGatewayPythonBot(bundle, body.slug, body.file)
            botStatus = {status: started.status, pid: started.pid}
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
            await stopGatewayPythonBot(body.enterpriseId, String(modId))
        }

        await endpoints.updateOne(
            {enterpriseId: body.enterpriseId, slug: body.slug},
            {$set: {enabled: false, updatedAt: new Date()}}
        )

        return {success: true, unpublished: true}
    })

    // Управление Python-ботами с основного сервера MoloFlow
    app.post('/api/v1/bots', async (request, reply) => {
        const token = request.headers['x-gateway-publish-key']
        if (!verifyPublishKey(token)) {
            return reply.code(401).send({success: false, error: 'Unauthorized'})
        }

        const body = request.body as {
            action: 'start' | 'restart' | 'stop' | 'status'
            enterpriseId: string
            moduleId: string
            slug?: string
            moduleBundle?: GatewayModuleBundle
        }

        if (body.action === 'stop') {
            await stopGatewayPythonBot(body.enterpriseId, body.moduleId)
            return {success: true, running: false}
        }

        if (body.action === 'status') {
            return {success: true, status: getGatewayBotStatus(body.enterpriseId, body.moduleId)}
        }

        const bundle = body.moduleBundle || await loadModuleBundleFromDb(body.enterpriseId, body.moduleId)
        if (!bundle) {
            return reply.code(404).send({success: false, error: 'Module bundle not found'})
        }

        const bot = await startGatewayPythonBot(bundle, body.slug || `py/${bundle.fileName}`)
        return {
            success: true,
            running: bot.status === 'running',
            pid: bot.pid,
            logs: bot.logs
        }
    })
}