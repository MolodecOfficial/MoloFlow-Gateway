import crypto from 'node:crypto'
import type {FastifyRequest} from 'fastify'
import {getEndpoints} from '../database/mongo.js'

export function hashKey(key: string): string {
    return crypto.createHash('sha256')
        .update(key)
        .digest('hex')
}

export function safeCompare(a: string, b: string): boolean {
    const first = Buffer.from(a, 'hex')
    const second = Buffer.from(b, 'hex')

    if (first.length !== second.length || first.length === 0) {
        return false
    }

    return crypto.timingSafeEqual(first, second)
}

export async function authorizeEndpoint(
    request: FastifyRequest,
    endpointId: string
) {
    const key = request.headers['x-molo-key']

    if (typeof key !== 'string' || !key) {
        return null
    }

    const endpoints = await getEndpoints()

    const endpoint = await endpoints.findOne({
        endpointId,
        enabled: true,
    })

    if (!endpoint) return null

    const suppliedHash = hashKey(key)

    if (!safeCompare(suppliedHash, endpoint.keyHash)) {
        return null
    }

    return endpoint
}
