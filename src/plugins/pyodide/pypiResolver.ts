// src/plugins/pyodide/pypiResolver.ts
import fs from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'

export const PYODIDE_NATIVE_PACKAGES = new Set([
    'pydantic',
    'pydantic-core',
    'numpy',
    'pandas',
    'scipy',
    'matplotlib',
    'pillow',
    'lxml',
    'cryptography',
    'cffi',
    'bcrypt',
    'pynacl',
    'pyyaml',
    'regex',
    'orjson',
    'ujson',
    'markupsafe',
    'msgpack',
    'greenlet',
    'yarl',
    'multidict',
    'frozenlist',
    'propcache',
    'typing-extensions',
    'annotated-types',
    'typing-inspection',
    'idna',
    'certifi',
    'attrs',
])

export const WASM_BRIDGED_PACKAGES = new Set(['aiohttp'])

export const STDLIB_IGNORED = new Set([
    'moloflow-db',
    'audioop-lts',
    'sys',
    'os',
    'asyncio',
    'json',
    'logging',
    'typing',
    're',
    'datetime',
    'time',
    'math',
    'collections',
    'inspect',
    'traceback',
    'dataclasses',
    'pathlib',
    'urllib',
    'http',
    'ssl',
    'socket',
])

export function normalizePkgName(name: string): string {
    return String(name || '')
        .trim()
        .toLowerCase()
        .replace(/[-_.]+/g, '-')
}

export function computeDepsHash(deps: Record<string, string> | undefined | null): string {
    return Object.entries(deps || {})
        .map(([key, val]) => `${normalizePkgName(key)}=${String(val || '').trim()}`)
        .sort()
        .join('|')
}

export function getPyodideLockfilePackages(py: any): Set<string> {
    const out = new Set<string>()
    const raw =
        py?._api?.lockfile_packages ||
        py?._api?.repodata_packages ||
        py?.lockfile?.packages ||
        null

    if (raw && typeof raw === 'object') {
        for (const key of Object.keys(raw)) {
            out.add(normalizePkgName(key))
        }
    }
    return out
}

export function getPyodidePythonVersion(py: any): number[] {
    try {
        const raw = py.runPython('import sys; f"{sys.version_info.major}.{sys.version_info.minor}"')
        const parts = String(raw || '').split('.').map(Number)
        if (parts.length >= 2 && Number.isFinite(parts[0]) && Number.isFinite(parts[1])) {
            return [parts[0], parts[1]]
        }
    } catch {
        // fallback
    }
    return [3, 13]
}

const metaCache = new Map<string, { at: number; data: any }>()
const WHEEL_CACHE_DIR = path.join(os.tmpdir(), 'moloflow_pypi_wheels')
const ramWheelFallback = new Map<string, Uint8Array>()

function parseVersion(ver: string): number[] | null {
    const clean = ver.trim().replace(/^v/i, '')
    if (/(?:a|b|rc|dev|alpha|beta)\d*/i.test(clean)) {
        return null
    }

    const parts = (clean.split(/[+-]/)[0] || '').split('.').map(Number)
    if (!parts.length || parts.some(part => !Number.isFinite(part))) {
        return null
    }
    return parts
}

function compareVersions(a: number[], b: number[]): number {
    const len = Math.max(a.length, b.length)
    for (let i = 0; i < len; i++) {
        const diff = (a[i] ?? 0) - (b[i] ?? 0)
        if (diff !== 0) {
            return diff > 0 ? 1 : -1
        }
    }
    return 0
}

function satisfiesClause(ver: number[], clause: string): boolean {
    const match = clause.match(/^(===|==|!=|<=|>=|~=|~|\^|<|>)\s*(.+)$/)
    if (!match) {
        const exact = parseVersion(clause)
        return exact ? compareVersions(ver, exact) === 0 : true
    }

    const operator = match[1]
    const target = parseVersion(match[2].replace(/\.\*$/, '').trim())
    if (!target) {
        return true
    }

    const cmp = compareVersions(ver, target)

    switch (operator) {
        case '==':
        case '===':
            if (match[2].includes('*')) {
                return target.every((num, idx) => (ver[idx] ?? 0) === num)
            }
            return cmp === 0
        case '!=':
            return cmp !== 0
        case '>=':
            return cmp >= 0
        case '<=':
            return cmp <= 0
        case '>':
            return cmp > 0
        case '<':
            return cmp < 0
        case '^': {
            const upper = [target[0] + 1, 0, 0]
            return cmp >= 0 && compareVersions(ver, upper) < 0
        }
        case '~=':
        case '~': {
            const prefixLen = Math.max(1, target.length - 1)
            const upper = [...target.slice(0, prefixLen)]
            upper[prefixLen - 1] = (upper[prefixLen - 1] ?? 0) + 1
            return cmp >= 0 && compareVersions(ver, upper) < 0
        }
        default:
            return true
    }
}

function satisfiesSpec(verStr: string, spec: string): boolean {
    const clean = String(spec || '').trim()
    if (!clean || clean === 'latest' || clean === '*') {
        return true
    }

    const ver = parseVersion(verStr)
    if (!ver) {
        return false
    }

    return clean
        .split(',')
        .map(item => item.trim())
        .filter(Boolean)
        .every(clause => satisfiesClause(ver, clause))
}

function shouldSkipMarker(
    markerRaw: string,
    pyVersion: number[] = [3, 13],
    activeExtras: Set<string> = new Set()
): boolean {
    const marker = markerRaw.toLowerCase().trim()
    if (!marker) {
        return false
    }

    // Если маркер требует extra — включаем только если этот extra явно запрошен пользователем
    const extraMatch = marker.match(/\bextra\s*==\s*['"]([^'"]+)['"]/)
    if (extraMatch) {
        const reqExtra = normalizePkgName(extraMatch[1])
        if (!activeExtras.has(reqExtra)) return true
    } else if (/\bextra\s+in\b/.test(marker)) {
        return true
    }

    if (/(?:sys_platform|platform_system|os_name)\s*==\s*['"](?:win32|cygwin|windows|nt|darwin|freebsd|sunos)['"]/.test(marker)) {
        return true
    }
    if (/implementation_name\s*==\s*['"]pypy['"]/.test(marker)) {
        return true
    }
    if (/platform_python_implementation\s*==\s*['"]pypy['"]/.test(marker)) {
        return true
    }

    const pyChecks = marker.matchAll(/python_version\s*(<=|>=|==|!=|<|>)\s*['"](\d+\.\d+)['"]/g)
    for (const m of pyChecks) {
        const op = m[1]
        const req = parseVersion(m[2])
        if (!req) continue
        const cmp = compareVersions(pyVersion, req)
        const ok =
            op === '<' ? cmp < 0 :
                op === '<=' ? cmp <= 0 :
                    op === '>' ? cmp > 0 :
                        op === '>=' ? cmp >= 0 :
                            op === '==' ? cmp === 0 :
                                op === '!=' ? cmp !== 0 : true
        if (!ok) {
            return true
        }
    }

    return false
}

function splitNameAndExtras(rawName: string): { name: string; extras: string[] } {
    const m = String(rawName || '').trim().match(/^([A-Za-z0-9][A-Za-z0-9._-]*)(?:\[([^\]]*)\])?/)
    if (!m) return {name: normalizePkgName(rawName), extras: []}
    const extras = m[2]
        ? m[2].split(',').map(e => normalizePkgName(e)).filter(Boolean)
        : []
    return {name: normalizePkgName(m[1]), extras}
}

function parseRequiresDist(
    raw: string,
    pyVersion: number[],
    activeExtras: Set<string>
): { name: string; spec: string; extras: string[] } | null {
    const [depPart, markerPart] = String(raw || '').split(';')
    if (markerPart && shouldSkipMarker(markerPart, pyVersion, activeExtras)) {
        return null
    }

    const match = (depPart || '')
        .trim()
        .match(/^([A-Za-z0-9][A-Za-z0-9._-]*)(?:\[([^\]]*)\])?\s*(?:\(([^)]*)\)|(.*))?$/)

    if (!match) {
        return null
    }

    const name = normalizePkgName(match[1])
    if (!name || STDLIB_IGNORED.has(name)) {
        return null
    }

    const extras = match[2]
        ? match[2].split(',').map(e => normalizePkgName(e)).filter(Boolean)
        : []

    return {
        name,
        spec: String(match[3] ?? match[4] ?? '').trim(),
        extras,
    }
}

export function extractRequirementsFromFiles(
    files?: Array<{ path?: string; name?: string; code?: string }> | null
): Record<string, string> {
    const out: Record<string, string> = {}
    if (!Array.isArray(files)) return out

    for (const f of files) {
        const base = String(f?.path || f?.name || '').replace(/\\/g, '/').split('/').pop()?.toLowerCase()
        if (base !== 'requirements.txt') continue
        for (const rawLine of String(f?.code || '').split(/\r?\n/)) {
            const line = rawLine.replace(/\s+#.*$/, '').trim()
            if (!line || line.startsWith('#') || line.startsWith('-')) continue
            const m = line.match(/^([A-Za-z0-9][A-Za-z0-9._-]*(?:\[[^\]]*\])?)\s*(.*)$/)
            if (m) {
                out[m[1].trim()] = (m[2] || 'latest').trim()
            }
        }
    }
    return out
}

async function fetchPypiMeta(pkgName: string, exactVersion?: string): Promise<any | null> {
    const clean = normalizePkgName(pkgName)
    const cacheKey = exactVersion ? `${clean}@${exactVersion}` : clean
    const cached = metaCache.get(cacheKey)

    if (cached && Date.now() - cached.at < 10 * 60 * 1000) {
        return cached.data
    }

    const url = exactVersion
        ? `https://pypi.org/pypi/${encodeURIComponent(clean)}/${encodeURIComponent(exactVersion)}/json`
        : `https://pypi.org/pypi/${encodeURIComponent(clean)}/json`

    try {
        const res = await fetch(url, {
            headers: {'User-Agent': 'MoloFlow-Gateway/2.2'},
            signal: AbortSignal.timeout(12000),
        })
        if (!res.ok) {
            return null
        }

        const raw = await res.json()
        const slimReleases: Record<string, any[]> = {}
        if (raw?.releases && typeof raw.releases === 'object') {
            for (const [ver, files] of Object.entries<any>(raw.releases)) {
                if (Array.isArray(files)) {
                    slimReleases[ver] = files
                        .filter((f: any) => f?.packagetype === 'bdist_wheel')
                        .map((f: any) => ({filename: f.filename, url: f.url, packagetype: f.packagetype, yanked: f.yanked}))
                }
            }
        }
        const data = {
            info: {
                version: raw?.info?.version,
                requires_dist: raw?.info?.requires_dist,
            },
            urls: Array.isArray(raw?.urls)
                ? raw.urls
                    .filter((f: any) => f?.packagetype === 'bdist_wheel')
                    .map((f: any) => ({filename: f.filename, url: f.url, packagetype: f.packagetype, yanked: f.yanked}))
                : [],
            releases: slimReleases,
        }
        if (metaCache.size > 60) {
            const firstKey = metaCache.keys().next().value
            if (firstKey) metaCache.delete(firstKey)
        }
        metaCache.set(cacheKey, {at: Date.now(), data})
        return data
    } catch {
        return null
    }
}

function pickPureWheel(files: any[]): any | null {
    if (!Array.isArray(files)) {
        return null
    }

    const valid = files.filter(
        (file: any) => !file?.yanked && file?.packagetype === 'bdist_wheel' && file?.url && file?.filename
    )

    return (
        valid.find((file: any) => /py3-none-any\.whl$/i.test(file.filename)) ||
        valid.find((file: any) => /none-any\.whl$/i.test(file.filename)) ||
        null
    )
}

async function fetchWheelBytes(filename: string, url: string): Promise<Uint8Array | null> {
    const safeFile = filename.replace(/[^a-zA-Z0-9._-]/g, '_')
    const diskPath = path.join(WHEEL_CACHE_DIR, safeFile)

    try {
        const cached = await fs.readFile(diskPath)
        if (cached.byteLength > 0) {
            return new Uint8Array(cached.buffer, cached.byteOffset, cached.byteLength)
        }
    } catch {
        // cache miss
    }

    const memHit = ramWheelFallback.get(safeFile)
    if (memHit) {
        return memHit
    }

    const res = await fetch(url, {
        headers: {'User-Agent': 'MoloFlow-Gateway/2.2'},
        signal: AbortSignal.timeout(30000),
    })
    if (!res.ok) {
        return null
    }

    const bytes = new Uint8Array(await res.arrayBuffer())

    try {
        await fs.mkdir(WHEEL_CACHE_DIR, {recursive: true})
        await fs.writeFile(diskPath, bytes)
    } catch {
        if (ramWheelFallback.size >= 20) {
            const oldest = ramWheelFallback.keys().next().value
            if (oldest) ramWheelFallback.delete(oldest)
        }
        ramWheelFallback.set(safeFile, bytes)
    }

    return bytes
}

export interface ResolvedWheel {
    name: string
    version: string
    filename: string
    bytes: Uint8Array
}

export function clearPyodideResolverCaches() {
    metaCache.clear()
    ramWheelFallback.clear()
}

export async function resolvePyodideDeps(
    deps: Record<string, string> | undefined | null,
    preResolvedPyodidePkgs: string[] | undefined,
    pushLog: (msg: string) => void,
    options?: {
        pyVersion?: number[]
        lockfilePackages?: Set<string>
        files?: Array<{ path?: string; name?: string; code?: string }>
    }
): Promise<{
    pyodidePackages: string[]
    extraWheels: ResolvedWheel[]
}> {
    const pyVersion = options?.pyVersion || [3, 13]
    const lockfile = options?.lockfilePackages || new Set<string>()
    const pyodidePkgs = new Set<string>(
        (preResolvedPyodidePkgs || [])
            .map(normalizePkgName)
            .filter(p => p && !STDLIB_IGNORED.has(p))
    )
    const extraWheels: ResolvedWheel[] = []

    const mergedDeps: Record<string, string> = {
        ...extractRequirementsFromFiles(options?.files),
        ...(deps || {}),
    }

    const queue = Object.entries(mergedDeps)
        .map(([rawKey, val]) => {
            const {name, extras} = splitNameAndExtras(rawKey)
            return {
                name,
                spec: String(val || 'latest').trim(),
                extras,
            }
        })
        .filter(item => item.name && !STDLIB_IGNORED.has(item.name))

    if (!queue.length) {
        return {
            pyodidePackages: Array.from(pyodidePkgs),
            extraWheels,
        }
    }

    pushLog(`[Gateway] Подготовка зависимостей (Python ${pyVersion.join('.')}): ${queue.map(item => item.name).join(', ')}...`)

    const visited = new Set<string>()

    while (queue.length > 0 && visited.size < 100) {
        const current = queue.shift()!
        if (visited.has(current.name)) {
            continue
        }
        visited.add(current.name)

        const activeExtras = new Set(current.extras || [])

        if (WASM_BRIDGED_PACKAGES.has(current.name)) {
            const bridgedMeta = await fetchPypiMeta(current.name)
            if (bridgedMeta) {
                const bridgedDist: string[] = Array.isArray(bridgedMeta.info?.requires_dist)
                    ? bridgedMeta.info.requires_dist
                    : []
                for (const reqRaw of bridgedDist) {
                    const parsed = parseRequiresDist(reqRaw, pyVersion, activeExtras)
                    if (parsed && !visited.has(parsed.name)) {
                        queue.push(parsed)
                    }
                }
            }
            continue
        }

        const isInLockfile = lockfile.size > 0
            ? lockfile.has(current.name)
            : PYODIDE_NATIVE_PACKAGES.has(current.name)

        if (isInLockfile) {
            pyodidePkgs.add(current.name)
            continue
        }

        const root = await fetchPypiMeta(current.name)
        if (!root) {
            pushLog(`[Gateway] Пакет «${current.name}» не найден в PyPI`)
            continue
        }

        const releases = root.releases || {}
        const latest = String(root.info?.version || '')
        let targetVersion = latest
        let targetFiles: any[] = root.urls || releases[latest] || []
        let requiresDist: string[] = Array.isArray(root.info?.requires_dist) ? root.info.requires_dist : []

        if (current.spec && current.spec !== 'latest' && current.spec !== '*') {
            const candidates = Object.keys(releases)
                .filter(ver => satisfiesSpec(ver, current.spec))
                .map(ver => ({ver, tuple: parseVersion(ver)!}))
                .filter(item => item.tuple !== null)
                .sort((a, b) => compareVersions(b.tuple, a.tuple))

            const picked = candidates.find(item => pickPureWheel(releases[item.ver])) || candidates[0]
            if (picked && picked.ver !== latest) {
                targetVersion = picked.ver
                targetFiles = releases[targetVersion] || []
                const meta = await fetchPypiMeta(current.name, targetVersion)
                requiresDist = Array.isArray(meta?.info?.requires_dist) ? meta.info.requires_dist : []
            }
        }

        const wheel = pickPureWheel(targetFiles)
        if (!wheel) {
            if (lockfile.has(current.name) || PYODIDE_NATIVE_PACKAGES.has(current.name)) {
                pyodidePkgs.add(current.name)
            } else {
                pushLog(
                    `[Gateway] Пропуск нативного пакета «${current.name}» в Pyodide WASM ` +
                    `(для C/Rust-пакетов нужен деплой с Dockerfile / native-python)`
                )
            }
            continue
        }

        for (const reqRaw of requiresDist) {
            const parsed = parseRequiresDist(reqRaw, pyVersion, activeExtras)
            if (parsed && !visited.has(parsed.name)) {
                queue.push(parsed)
            }
        }

        try {
            const bytes = await fetchWheelBytes(wheel.filename, wheel.url)
            if (bytes) {
                extraWheels.push({
                    name: current.name,
                    version: targetVersion,
                    filename: wheel.filename,
                    bytes,
                })
            }
        } catch (err: any) {
            pushLog(`[Gateway] Не удалось скачать ${wheel.filename}: ${err?.message || err}`)
        }
    }

    return {
        pyodidePackages: Array.from(pyodidePkgs),
        extraWheels,
    }
}