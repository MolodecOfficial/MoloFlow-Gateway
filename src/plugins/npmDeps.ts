// src/plugins/npmDeps.ts
// Изолированная установка и кэширование npm-зависимостей для JS/TS-модулей на шлюзе.
import {spawn} from 'node:child_process'
import crypto from 'node:crypto'
import fs from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'

const installedHashes = new Map<string, string>()
const inflight = new Map<string, Promise<string | null>>()

function normalizeDeps(raw: Record<string, string> | Map<string, string> | null | undefined): Record<string, string> {
    if (!raw) return {}
    const entries = raw instanceof Map ? Array.from(raw.entries()) : Object.entries(raw)
    const out: Record<string, string> = {}
    for (const [k, v] of entries) {
        const pkg = String(k || '').trim()
        if (!pkg || pkg === 'dotenv' || pkg === 'dotenv/config') continue
        const ver = String(v || '').trim()
        out[pkg] = !ver || ver === 'latest' ? 'latest' : ver
    }
    return out
}

function hashDeps(deps: Record<string, string>): string {
    const sorted = Object.entries(deps)
        .sort(([a], [b]) => a.localeCompare(b))
        .map(([k, v]) => `${k}=${v}`)
        .join('|')
    return crypto.createHash('sha256').update(sorted).digest('hex')
}

async function runNpmInstall(cwd: string): Promise<void> {
    const cmd = process.platform === 'win32' ? 'npm.cmd' : 'npm'
    await new Promise<void>((resolve, reject) => {
        const child = spawn(
            cmd,
            ['install', '--no-audit', '--no-fund', '--omit=dev', '--loglevel=error'],
            {
                cwd,
                shell: process.platform === 'win32',
                stdio: ['ignore', 'pipe', 'pipe']
            }
        )

        let stderr = ''
        child.stderr.on('data', (d) => { stderr += String(d) })

        const timer = setTimeout(() => {
            try { child.kill('SIGKILL') } catch {}
            reject(new Error('npm install timeout (120s)'))
        }, 120_000)

        child.on('error', (err) => {
            clearTimeout(timer)
            reject(err)
        })
        child.on('close', (code) => {
            clearTimeout(timer)
            if (code === 0) resolve()
            else reject(new Error(`npm install завершился с кодом ${code}${stderr ? ': ' + stderr.trim() : ''}`))
        })
    })
}

export async function ensureModuleNpmDeps(
    cacheKey: string,
    rawDeps: Record<string, string> | Map<string, string> | null | undefined,
    forceReinstall = false
): Promise<string | null> {
    const deps = normalizeDeps(rawDeps)
    const keys = Object.keys(deps)
    if (!keys.length) return null

    const safeKey = String(cacheKey || 'default').replace(/[^a-zA-Z0-9_-]/g, '_')
    const dir = path.join(os.tmpdir(), 'moloflow_gateway_npm', safeKey)
    const depsHash = hashDeps(deps)

    if (!forceReinstall) {
        if (installedHashes.get(safeKey) === depsHash) {
            return dir
        }
        try {
            const [savedHash, nmStat] = await Promise.all([
                fs.readFile(path.join(dir, '.deps-hash'), 'utf8'),
                fs.stat(path.join(dir, 'node_modules'))
            ])
            if (savedHash.trim() === depsHash && nmStat.isDirectory()) {
                installedHashes.set(safeKey, depsHash)
                return dir
            }
        } catch {
            // cache miss -> install
        }
    }

    const running = inflight.get(safeKey)
    if (running && !forceReinstall) return running

    const job = (async () => {
        if (forceReinstall) {
            await fs.rm(path.join(dir, 'node_modules'), {recursive: true, force: true}).catch(() => {})
        }
        await fs.mkdir(dir, {recursive: true})
        await fs.writeFile(
            path.join(dir, 'package.json'),
            JSON.stringify({name: 'molo-mod-deps', private: true, dependencies: deps}, null, 2),
            'utf8'
        )
        await runNpmInstall(dir)
        await fs.writeFile(path.join(dir, '.deps-hash'), depsHash, 'utf8')
        installedHashes.set(safeKey, depsHash)
        return dir
    })().finally(() => {
        inflight.delete(safeKey)
    })

    inflight.set(safeKey, job)
    return job
}
