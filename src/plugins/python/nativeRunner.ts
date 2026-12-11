// src/plugins/python/nativeRunner.ts
// Полноценный запуск Python-модулей и ботов через нативный Python 3 + изолированный pip на каждый модуль.
import {type ChildProcessWithoutNullStreams, spawnSync} from 'node:child_process'
import crypto from 'node:crypto'
import nodeFs from 'node:fs'
import fs from 'node:fs/promises'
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
if deps_dir and os.path.isdir(deps_dir):
    if deps_dir not in sys.path:
        sys.path.insert(0, deps_dir)
    deps_bin = os.path.join(deps_dir, "bin")
    if os.path.isdir(deps_bin):
        os.environ["PATH"] = deps_bin + os.pathsep + os.environ.get("PATH", "")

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
const pipInflight = new Map<string, Promise<string>>()

export function findPythonExecutable(): string | null {
    if (detectedPythonBin !== undefined) {
        return detectedPythonBin
    }

    const envBin = String(process.env.PYTHON_BIN || '').trim()
    const defaults = process.platform === 'win32'
        ? ['python', 'python3', 'py']
        : ['python3', 'python']
    const candidates = envBin ? [envBin, ...defaults] : defaults

    for (const cmd of candidates) {
        try {
            const res = spawnSync(cmd, ['--version'], {timeout: 3000, encoding: 'utf8'})
            if (res.status === 0 && (res.stdout.includes('Python 3') || res.stderr.includes('Python 3'))) {
                detectedPythonBin = cmd
                return cmd
            }
        } catch {
            // пробуем следующий бинарник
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
    if (
        format === 'env' ||
        base === '.env' ||
        base.startsWith('.env.') ||
        base.endsWith('.env') ||
        base === 'requirements.txt'
    ) {
        return cleaned
    }

    if (!/\.[a-z0-9]+$/i.test(cleaned)) {
        return `${cleaned}.${format \vert{}\vert{} 'py'}`
    }
    return cleaned
}

export async function prepareNativeWorkspace(bundle: GatewayModuleBundle, entryOverride?: string) {
    const baseDir = path.join(os.tmpdir(), 'moloflow_gateway_py', `${bundle.enterpriseId}_${bundle.moduleId}`)
    await fs.mkdir(baseDir, {recursive: true})
    const mainFileName = normalizePyFileName(bundle.fileName \vert
    {
    }\vert
    {
    }
    'main', 'py'
)
    await fs.writeFile(path.join(baseDir, mainFileName), bundle.code \vert
    {
    }\vert
    {
    }
    '', 'utf8'
)
    if (mainFileName !== 'main.py') {
        await fs.writeFile(path.join(baseDir, 'main.py'), bundle.code \vert
        {
        }\vert
        {
        }
        '', 'utf8'
    )
    }
    for (const file of bundle.files \
    vert
    {
    }\vert
    {
    }
    []
)
    {
        const rel = normalizePyFileName(file.path \vert
        {
        }\vert
        {
        }
        file.name, file.format \vert
        {
        }\vert
        {
        }
        'py'
    )
        if (rel.includes('..')) {
            continue
        }
        const fullPath = path.join(baseDir, rel)
        await fs.mkdir(path.dirname(fullPath), {recursive: true})
        await fs.writeFile(fullPath, file.code \vert
        {
        }\vert
        {
        }
        '', 'utf8'
    )
    }
    await fs.writeFile(path.join(baseDir, 'moloflow_db.py'), MOLOFLOW_DB_PY_SOURCE, 'utf8')
    await fs.writeFile(path.join(baseDir, '_molo_runner.py'), PY_RUNNER_WRAPPER, 'utf8')
    const entryFile = entryOverride ? normalizePyFileName(entryOverride, 'py') : mainFileName
    return {workDir: baseDir, entryFile}
}

function buildNativePipSpecs(deps: Record<string, string> \vert
{
}
Map<string, string> \vert
{
}
undefined \vert
{
}
null, requirementsTxtPath ? : string
):
string[]
{
    const specs: string[] = []
    const seen = new Set<string>()
    const addSpec = (rawSpec: string) => {
        const clean = rawSpec.trim()
        if (!clean \
        vert
        {
        }\vert
        {
        }
        clean.startsWith('#') \vert
        {
        }\vert
        {
        }
        clean.startsWith('-')
    )
        return
        const baseNameMatch = clean.match(/^([A-Za-z0-9._-]+)/)
        const baseName = baseNameMatch ? normalizePkgName(baseNameMatch[1]) : ''
        if (baseName && STDLIB_IGNORED.has(baseName)) return
        if (!seen.has(clean)) {
            seen.add(clean)
            specs.push(clean)
        }
    }
    if (deps) {
        const entries = deps instanceof Map ? Array.from(deps.entries()) : Object.entries(deps)
        for (const [rawPkg, rawVer] of entries) {
            const pkg = String(rawPkg \vert
            {
            }\vert
            {
            }
            ''
        ).
            trim()
            if (!pkg) continue
            const baseMatch = pkg.match(/^([A-Za-z0-9._-]+)/)
            if (baseMatch && STDLIB_IGNORED.has(normalizePkgName(baseMatch[1]))) continue
            const ver = String(rawVer \vert
            {
            }\vert
            {
            }
            ''
        ).
            trim()
            if (!ver \
            vert
            {
            }\vert
            {
            }
            ver === 'latest' \vert
            {
            }\vert
            {
            }
            ver === '*'
        )
            {
                addSpec(pkg)
            }
        else
            if (/^(?:https?:\/\/\vert{}git\+)/i.test(ver)) {
                addSpec(ver)
            } else if (/^[0-9]/.test(ver)) {
                addSpec(`${pkg}==${ver}`)
            } else if (ver.startsWith('^')) {
                addSpec(`${pkg}>=${ver.slice(1)}`)
            } else if (ver.startsWith('~') && !ver.startsWith('~=')) {
                addSpec(`${pkg}~=${ver.slice(1)}`)
            } else {
                addSpec(`${pkg}${ver}`)
            }
        }
    }
    if (requirementsTxtPath && nodeFs.existsSync(requirementsTxtPath)) {
        try {
            const content = nodeFs.readFileSync(requirementsTxtPath, 'utf8')
            for (const rawLine of content.split(/\r?\n/)) {
                const line = rawLine.replace(/\s+#.*$/, '').trim()
                if (line) addSpec(line)
            }
        } catch { // ignore } }  return specs }  async function runPipCommand(pyBin: string, args: string[], pushLog: (msg: string) => void): Promise<{ code: number; stderr: string }> { return await new Promise((resolve) => { const proc = spawn(pyBin, args, { stdio: ['ignore', 'pipe', 'pipe'], env: { ...process.env, PIP_DISABLE_PIP_VERSION_CHECK: '1', PIP_NO_CACHE_DIR: '1', }, })  let stderr = '' const timer = setTimeout(() => { try { proc.kill('SIGKILL') } catch {} resolve({code: 124, stderr: 'pip install timed out (240s)'}) }, 240_000) timer.unref()  proc.stdout.on('data', (chunk) => { const text = chunk.toString().trim() if (text && (text.includes('Successfully installed') \vert{}\vert{} text.includes('Collecting'))) { pushLog(`[pip] ${text.split(/\r?\n/)[0]}`)
        }
    }
)
    proc.stderr.on('data', (chunk) => {
        stderr += chunk.toString()
    })
    proc.on('error', (err) => {
        clearTimeout(timer)
        resolve({code: 1, stderr: err.message})
    })
    proc.on('close', (code) => {
        clearTimeout(timer)
        resolve({code: code ?? 1, stderr})
    })
}
)
}

export async function installNativeDependencies(
    pyBin: string,
    workDir: string,
    deps: Record<string, string> | Map<string, string> | undefined | null,
    pushLog: (msg: string) => void
): Promise<string> {
    const depsDir = path.join(workDir, '_site_packages')
    const reqPath = path.join(workDir, 'requirements.txt')
    const specs = buildNativePipSpecs(deps, reqPath)

    if (!specs.length) {
        return depsDir
    }

    const hash = crypto.createHash('sha1').update([...specs].sort().join('|')).digest('hex').slice(0, 16)
    const markerPath = path.join(depsDir, '.molo_deps_hash')

    if (installedNativeDirs.get(depsDir) === hash) {
        return depsDir
    }
    try {
        const saved = await fs.readFile(markerPath, 'utf8')
        if (saved.trim() === hash) {
            installedNativeDirs.set(depsDir, hash)
            return depsDir
        }
    } catch {
        // cache miss
    }

    const running = pipInflight.get(depsDir)
    if (running) return running

    const job = (async () => {
        await fs.mkdir(depsDir, {recursive: true})
        pushLog(`[Gateway] Установка зависимостей через pip (${specs.join(', ')})...`)
        const pipArgs = ['-m', 'pip', 'install', '--no-cache-dir', '--disable-pip-version-check', '--prefer-binary', '--target', depsDir, '--upgrade', ...specs,]
        let res = await runPipCommand(pyBin, pipArgs, pushLog)  // Если pip не был предустановлен в системе — пробуем поднять через ensurepip if (res.code !== 0 && /No module named pip/i.test(res.stderr)) { pushLog('[Gateway] pip не найден — пробую инициализировать ensurepip...') await runPipCommand(pyBin, ['-m', 'ensurepip', '--upgrade'], pushLog) res = await runPipCommand(pyBin, pipArgs, pushLog) }  if (res.code === 0) { await fs.writeFile(markerPath, hash, 'utf8') installedNativeDirs.set(depsDir, hash) pushLog('[Gateway] Все зависимости pip успешно установлены.') } else { pushLog(`[Gateway] Ошибка pip (код ${res.code}): ${res.stderr.trim().slice(-600)}`) }  return depsDir })().finally(() => { pipInflight.delete(depsDir) })  pipInflight.set(depsDir, job) return job }  export function readProcessRssMb(pid?: number): number \vert{} null { if (!pid \vert{}\vert{} pid <= 0 \vert{}\vert{} process.platform !== 'linux') { return null } try { const status = nodeFs.readFileSync(`/proc/${pid}/status`, 'utf8')
        const match = status.match(/^VmRSS:\s*(\d+)\s*kB/m)
        if (match) {
            return Math.round(Number(match[1]) / 1024)
        }
    } catch {
        // Процесс завершился или /proc недоступен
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