// src/plugins/envParser.ts
// Парсинг .env файлов модулей (без доступа к хостовым секретам Gateway).

export interface ModuleEnvFileLike {
    name?: string
    path?: string
    format?: string
    code?: string
}

const KEY_RE = /^[A-Za-z_][A-Za-z0-9_]*$/

function baseFileName(file: ModuleEnvFileLike): string {
    const raw = String(file.path || file.name || '').trim().replace(/\\/g, '/')
    const last = raw.split('/').pop() || ''
    return last.toLowerCase()
}

export function isEnvFile(file: ModuleEnvFileLike | null | undefined): boolean {
    if (!file) return false
    if (String(file.format || '').trim().toLowerCase() === 'env') return true
    const base = baseFileName(file)
    return base === '.env' || base.startsWith('.env.') || base.endsWith('.env')
}

export function parseEnvContent(raw: string): Record<string, string> {
    const result: Record<string, string> = {}
    if (!raw) return result

    const lines = String(raw).replace(/\r\n?/g, '\n').split('\n')
    for (const rawLine of lines) {
        let line = rawLine.trim()
        if (!line || line.startsWith('#')) continue

        if (line.startsWith('export ')) {
            line = line.slice(7).trim()
        }

        const eqIdx = line.indexOf('=')
        if (eqIdx <= 0) continue

        const key = line.slice(0, eqIdx).trim()
        if (!KEY_RE.test(key)) continue

        let val = line.slice(eqIdx + 1).trim()
        if (!val) {
            result[key] = ''
            continue
        }

        const quote = val[0]
        if (quote === '"' || quote === "'") {
            let endIdx = -1
            for (let i = 1; i < val.length; i++) {
                if (quote === '"' && val[i] === '\\') {
                    i++
                    continue
                }
                if (val[i] === quote) {
                    endIdx = i
                    break
                }
            }
            const inner = endIdx >= 0 ? val.slice(1, endIdx) : val.slice(1)
            result[key] =
                quote === '"'
                    ? inner
                          .replace(/\\n/g, '\n')
                          .replace(/\\r/g, '\r')
                          .replace(/\\t/g, '\t')
                          .replace(/\\"/g, '"')
                          .replace(/\\\\/g, '\\')
                    : inner
        } else {
            const commentIdx = val.search(/\s+#/)
            if (commentIdx >= 0) {
                val = val.slice(0, commentIdx)
            }
            result[key] = val.trim()
        }
    }

    return result
}

export function extractModuleEnv(files?: ModuleEnvFileLike[] | null): Record<string, string> {
    if (!Array.isArray(files) || !files.length) return {}

    const envFiles = files.filter(isEnvFile).sort((a, b) => {
        const ba = baseFileName(a)
        const bb = baseFileName(b)
        if (ba === '.env' && bb !== '.env') return -1
        if (bb === '.env' && ba !== '.env') return 1
        return ba.localeCompare(bb)
    })

    const merged: Record<string, string> = {}
    for (const file of envFiles) {
        Object.assign(merged, parseEnvContent(String(file.code || '')))
    }
    return merged
}
