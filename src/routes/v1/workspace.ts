// src/routes/v1/workspace.ts
import type { FastifyPluginAsync } from 'fastify'
import { ObjectId } from 'mongodb'

const routes: FastifyPluginAsync = async (app) => {
    // Список папок
    app.get('/v1/workspace/folders', async (request) => {
        const folders = await request.tenant.db.collection('workspace_folders').find().toArray()
        return {
            success: true,
            folders: folders.map((f) => ({
                id: f._id.toString(),
                name: f.name,
                parentId: f.parentId ? f.parentId.toString() : null,
            })),
        }
    })

    // Список документов (метаданные без тяжелого content)
    app.get<{
        Querystring: { folderId?: string; type?: string }
    }>('/v1/workspace/documents', async (request) => {
        const filter: Record<string, any> = {}

        if (request.query.folderId) {
            filter.folderId = new ObjectId(request.query.folderId)
        }
        if (request.query.type) {
            filter.type = request.query.type
        }

        const docs = await request.tenant.db
            .collection('workspace_documents')
            .find(filter, { projection: { content: 0, searchText: 0 } })
            .sort({ updatedAt: -1 })
            .toArray()

        return {
            success: true,
            documents: docs.map((d) => ({
                id: d._id.toString(),
                name: d.name,
                type: d.type,
                folderId: d.folderId ? d.folderId.toString() : null,
                size: d.size,
                updatedAt: d.updatedAt,
            })),
        }
    })

    // Получить конкретный документ вместе с содержимым (JSON таблицы или HTML)
    app.get<{
        Params: { id: string }
    }>('/v1/workspace/documents/:id', async (request, reply) => {
        if (!ObjectId.isValid(request.params.id)) {
            return reply.code(400).send({ success: false, error: 'INVALID_ID' })
        }

        const doc = await request.tenant.db
            .collection('workspace_documents')
            .findOne({ _id: new ObjectId(request.params.id) })

        if (!doc) {
            return reply.code(404).send({ success: false, error: 'DOCUMENT_NOT_FOUND' })
        }

        let parsedContent = doc.content
        if (doc.type === 'excel') {
            try {
                parsedContent = JSON.parse(doc.content || '{}')
            } catch {}
        }

        return {
            success: true,
            document: {
                id: doc._id.toString(),
                name: doc.name,
                type: doc.type,
                content: parsedContent,
                updatedAt: doc.updatedAt,
            },
        }
    })
}

export default routes