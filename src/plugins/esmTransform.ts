// src/plugins/esmTransform.ts
import path from 'node:path'

export const ALLOWED_NODE_BUILTINS = new Set([
    'path', 'crypto', 'url', 'util', 'buffer', 'events',
    'querystring', 'stream', 'http', 'https', 'zlib'
])

export const BLOCKED_MODULES = new Set([
    'fs', 'fs/promises', 'child_process', 'cluster', 'worker_threads',
    'vm', 'module', 'os', 'net', 'dgram', 'tls', 'dns', 'mongoose', 'mongodb'
])

/**
 * Преобразует базовый ESM-синтаксис (import/export) в CommonJS
 * для исполнения в песочнице и изолированных worker_threads.
 */
export function transformEsmToSandboxCjs(rawCode: string): string {
    let seq = 0
    const nextTmp = () => `__molo_imp_${seq++}`

    let out = String(rawCode || '')
        .replace(
            /^\s*import\s+[\s\S]*?\s+from\s+['"][^'"]*(composables|useLogger|useNotifications|useWindowManager|useMoloDb)[^'"]*['"]\s*;?/gm,
            ''
        )
        .replace(/^\s*import\s+['"]([^'"]+)['"]\s*;?/gm, (_, mod) => `require(${JSON.stringify(mod)});`)
        .replace(
            /^\s*import\s+\*\s+as\s+([A-Za-z_$][\w$]*)\s+from\s+['"]([^'"]+)['"]\s*;?/gm,
            (_, id, mod) => `const ${id} = require(${JSON.stringify(mod)});`
        )
        .replace(
            /^\s*import\s+([A-Za-z_$][\w$]*)\s*,\s*\{([\s\S]*?)\}\s+from\s+['"]([^'"]+)['"]\s*;?/gm,
            (_, defId, namedRaw, mod) => {
                const tmp = nextTmp()
                const named = namedRaw.replace(/\s+as\s+/g, ': ')
                return `const ${tmp} = require(${JSON.stringify(mod)}); const ${defId} = (${tmp} && ${tmp}.__esModule && 'default' in ${tmp}) ? ${tmp}.default : (${tmp}?.default ?? ${tmp}); const {${named}} = ${tmp};`
            }
        )
        .replace(
            /^\s*import\s+\{([\s\S]*?)\}\s+from\s+['"]([^'"]+)['"]\s*;?/gm,
            (_, namedRaw, mod) => `const {${namedRaw.replace(/\s+as\s+/g, ': ')}} = require(${JSON.stringify(mod)});`
        )
        .replace(
            /^\s*import\s+([A-Za-z_$][\w$]*)\s+from\s+['"]([^'"]+)['"]\s*;?/gm,
            (_, defId, mod) => {
                const tmp = nextTmp()
                return `const ${tmp} = require(${JSON.stringify(mod)}); const ${defId} = (${tmp} && ${tmp}.__esModule && 'default' in ${tmp}) ? ${tmp}.default : (${tmp}?.default ?? ${tmp});`
            }
        )
        .replace(/^\s*import\s+type\s+[\s\S]*?\s+from\s+['"][^'"]+['"]\s*;?/gm, '')

    const declaredExports: string[] = []
    out = out
        .replace(/^\s*export\s+default\s+/gm, 'module.exports.default = ')
        .replace(
            /^\s*export\s+((?:async\s+function\*?|function\*?|class|const|let|var)\s+([A-Za-z_$][\w$]*))/gm,
            (_, decl, ident) => {
                if (ident) declaredExports.push(ident)
                return decl
            }
        )
        .replace(/^\s*export\s*\{([^}]+)\}\s*;?/gm, (_, body) => {
            const assigns = body
                .split(',')
                .map((s: string) => s.trim())
                .filter(Boolean)
                .map((part: string) => {
                    const m = part.match(/^([A-Za-z_$][\w$]*)(?:\s+as\s+([A-Za-z_$][\w$]*))?$/)
                    if (!m) return ''
                    const localName = m[1]
                    const exportName = m[2] || localName
                    return `exports[${JSON.stringify(exportName)}] = ${localName};`
                })
                .filter(Boolean)
            return assigns.join(' ')
        })

    if (declaredExports.length > 0) {
        const unique = [...new Set(declaredExports)]
        const tail = unique
            .map(name => `if (typeof ${name} !== 'undefined') exports[${JSON.stringify(name)}] = ${name};`)
            .join('\n')
        out = `${out}\n${tail}`
    }

    return out
}

export function normalizeRelPath(p: string): string {
    return String(p || '').replace(/\\/g, '/').replace(/^\.?\/+/, '').replace(/\/+/g, '/')
}

export function resolveModuleSubfile(request: string, fromFile: string, files: any[]): any | null {
    if (!files?.length) return null
    const baseDir = path.posix.dirname(normalizeRelPath(fromFile || 'index.js'))
    const joined = normalizeRelPath(path.posix.join(baseDir === '.' ? '' : baseDir, request))
    const candidates = [
        joined,
        `${joined}.js`,
        `${joined}.ts`,
        `${joined}.mjs`,
        `${joined}.json`,
        `${joined}/index.js`,
        `${joined}/index.ts`
    ]
    return files.find((f: any) => candidates.includes(normalizeRelPath(f?.path || f?.name || ''))) || null
}
