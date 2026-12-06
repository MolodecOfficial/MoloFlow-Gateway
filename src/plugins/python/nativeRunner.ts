// src/plugins/python/nativeRunner.ts
// Утилиты для запуска ботов и скриптов через нативный Python 3 (VPS / Docker)
import {type ChildProcessWithoutNullStreams, spawnSync} from 'node:child_process'
import fs from 'node:fs/promises'
import nodeFs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import type {GatewayModuleBundle} from '../../database/mongo.js'
import {normalizePkgName, STDLIB_IGNORED} from '../pyodideTransport.js'
import {MOLOFLOW_DB_PY_SOURCE} from './moloflowDbSource.js'

export const PY_RUNNER_WRAPPER = String.raw`# _molo_runner.py
import asyncio
import inspect
import json
import os
import socket
import sys
import traceback

socket.setdefaulttimeout(90)

work_dir = os.path.abspath(os.path.dirname(__file__))
if work_dir not in sys.path:
    sys.path.insert(0, work_dir)

deps_dir = os.environ.get("MOLO_DEPS_DIR", "")
if deps_dir and os.path.isdir(deps_dir) and deps_dir not in sys.path:
    sys.path.insert(0, deps_dir)

entry_file = os.environ.get("MOLO_ENTRY_FILE", "main.py")
is_daemon = os.environ.get("MOLO_IS_DAEMON", "0") == "1"
context_raw = os.environ.get("MOLO_CONTEXT_JSON", "{}")


async def _run():
    ctx = json.loads(context_raw or "{}")
    target = os.path.join(work_dir, entry_file)
    with open(target, "r", encoding="utf-8") as fh:
        source = fh.read()

    import moloflow_db
    moloflow_db.db.configure(os.environ.get("MOLO_ENTERPRISE_ID", ""))

    namespace = {
        "__name__": "__molo_runner__",
        "__file__": target,
        "context": ctx,
        "db": moloflow_db.db,
    }
    exec(compile(source, target, "exec"), namespace)

    entry_fn = namespace.get("main") or namespace.get("handler") or namespace.get("run")
    if entry_fn and callable(entry_fn):
        sig = inspect.signature(entry_fn)
        res = entry_fn(ctx) if len(sig.parameters) > 0 else entry_fn()
        if inspect.isawaitable(res):
            res = await res
        if not is_daemon:
            payload = json.dumps({"ok": True, "result": res}, ensure_ascii=False, default=str)
            print("\n__MOLO_RESULT__:" + payload, flush=True)
    elif is_daemon:
        while True:
            await asyncio.sleep(3600)


if __name__ == "__main__":
    try:
        asyncio.run(_run())
    except KeyboardInterrupt:
        pass
    except Exception as err:
        tb = traceback.format_exc()
        print(f"CRITICAL ERROR: {err}\n{tb}", file=sys.stderr)
        if not is_daemon:
            payload = json.dumps({"ok": False, "error": str(err)}, ensure_ascii=False)
            print("\n__MOLO_RESULT__:" + payload, flush=True)
        sys.exit(1)
`

let detectedPythonBin: string | null | undefined = undefined
const installedNativeDirs = new Map<string, string>()

export function findPythonExecutable(): string | null {
    if (detectedPythonBin !== undefined) {
        return detectedPythonBin
    }

    const candidates = process.platform === 'win32'
        ? ['python', 'python3', 'py']
        : ['python3', 'python']

    for (const cmd of candidates) {
        try {
            const res = spawnSync(cmd, ['--version'], {timeout: 3000, encoding: 'utf8'})
            if (res.status === 0 && (res.stdout.includes('Python 3') || res.stderr.includes('Python 3'))) {
                detectedPythonBin = cmd
                return cmd
            }
        } catch {
            // next candidate
        }
    }

    detectedPythonBin = null
    return null
}

export function normalizePyFileName(rawPath: string, format = 'py'): string {
    const cleaned = String(rawPath || 'main.py')
        .trim()
        .replace(/\\/g, '/')
        .replace(/^\.?\/+/, '')

    const base = (cleaned.split('/').pop() || cleaned).toLowerCase()
    if (format === 'env' || base === '.env' || base.startsWith('.env.') || base.endsWith('.env')) {
        return cleaned
    }

    if (!/\.[a-z0-9]+$/i.test(cleaned)) {
        return `${cleaned}.${format || 'py'}`
    }
    return cleaned
}

export async function prepareNativeWorkspace(bundle: GatewayModuleBundle, entryOverride?: string) {
    const baseDir = path.join(os.tmpdir(), 'moloflow_gateway_py', `${bundle.enterpriseId}_${bundle.moduleId}`)
    await fs.mkdir(baseDir, {recursive: true})

    const mainFileName = normalizePyFileName(bundle.fileName || 'main', 'py')
    await fs.writeFile(path.join(baseDir, mainFileName), bundle.code || '', 'utf8')
    if (mainFileName !== 'main.py') {
        await fs.writeFile(path.join(baseDir, 'main.py'), bundle.code || '', 'utf8')
    }

    for (const file of bundle.files || []) {
        const rel = normalizePyFileName(file.path || file.name, file.format || 'py')
        if (rel.includes('..')) {
            continue
        }
        const fullPath = path.join(baseDir, rel)
        await fs.mkdir(path.dirname(fullPath), {recursive: true})
        await fs.writeFile(fullPath, file.code || '', 'utf8')
    }

    await fs.writeFile(path.join(baseDir, 'moloflow_db.py'), MOLOFLOW_DB_PY_SOURCE, 'utf8')
    await fs.writeFile(path.join(baseDir, '_molo_runner.py'), PY_RUNNER_WRAPPER, 'utf8')

    const entryFile = entryOverride ? normalizePyFileName(entryOverride, 'py') : mainFileName
    return {workDir: baseDir, entryFile}
}

export async function installNativeDependencies(
    pyBin: string,
    workDir: string,
    deps: Record<string, string> | Map<string, string> | undefined | null,
    pushLog: (msg: string) => void
): Promise<string> {
    const depsDir = path.join(workDir, '_site_packages')
    if (!deps) {
        return depsDir
    }

    const entries = deps instanceof Map ? Array.from(deps.entries()) : Object.entries(deps)
    const specs: string[] = []

    for (const [rawPkg, rawVer] of entries) {
        const pkg = String(rawPkg || '').trim()
        if (!pkg || STDLIB_IGNORED.has(normalizePkgName(pkg))) {
            continue
        }

        const ver = String(rawVer || '').trim()
        if (!ver || ver === 'latest' || ver === '*') {
            specs.push(pkg)
        } else if (/^[0-9]/.test(ver)) {
            specs.push(`${pkg}==${ver}`)
        } else if (ver.startsWith('^')) {
            specs.push(`${pkg}>=${ver.slice(1)}`)
        } else if (ver.startsWith('~') && !ver.startsWith('~=')) {
            specs.push(`${pkg}~=${ver.slice(1)}`)
        } else {
            specs.push(`${pkg}${ver}`)
        }
    }

    if (!specs.length) {
        return depsDir
    }

    const hash = [...specs].sort().join('|')
    if (installedNativeDirs.get(depsDir) === hash) {
        return depsDir
    }

    await fs.mkdir(depsDir, {recursive: true})
    pushLog(`[Gateway] Установка зависимостей на сервере (${specs.join(', ')})...`)

    try {
        const res = spawnSync(
            pyBin,
            ['-m', 'pip', 'install', '--quiet', '--target', depsDir, '--upgrade', ...specs],
            {encoding: 'utf-8', timeout: 180000}
        )

        if (res.status === 0) {
            installedNativeDirs.set(depsDir, hash)
            pushLog('[Gateway] Зависимости успешно установлены.')
        } else {
            pushLog(`[Gateway] Предупреждение pip: ${res.stderr || res.stdout || 'код ' + res.status}`)
        }
    } catch (err: any) {
        pushLog(`[Gateway] Ошибка pip: ${err?.message || err}`)
    }

    return depsDir
}

export function readProcessRssMb(pid?: number): number | null {
    if (!pid || pid <= 0 || process.platform !== 'linux') {
        return null
    }
    try {
        const status = nodeFs.readFileSync(`/proc/${pid}/status`, 'utf8')
        const match = status.match(/^VmRSS:\s*(\d+)\s*kB/m)
        if (match) {
            return Math.round(Number(match[1]) / 1024)
        }
    } catch {
        // Процесс уже завершился или нет /proc
    }
    return null
}

export async function killChildProcessGracefully(child?: ChildProcessWithoutNullStreams, timeoutMs = 3000): Promise<void> {
    if (!child || child.exitCode !== null || child.signalCode !== null) {
        return
    }
    await new Promise<void>((resolve) => {
        let done = false
        const finish = () => {
            if (!done) {
                done = true
                clearTimeout(forceTimer)
                resolve()
            }
        }
        child.once('exit', finish)
        child.once('close', finish)

        try {
            child.kill('SIGTERM')
        } catch {
            finish()
            return
        }

        const forceTimer = setTimeout(() => {
            try {
                if (child.exitCode === null && child.signalCode === null) {
                    child.kill('SIGKILL')
                }
            } catch {
                // ignore
            }
            setTimeout(finish, 200).unref()
        }, timeoutMs)
        forceTimer.unref()
    })
}
