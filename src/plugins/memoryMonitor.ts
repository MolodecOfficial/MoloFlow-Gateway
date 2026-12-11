import fs from 'node:fs'
import {env} from '../config/env.js'

export interface MemorySnapshot {
    rssMb: number
    heapUsedMb: number
    heapTotalMb: number
    externalMb: number
    arrayBuffersMb: number
    nonHeapRssMb: number
    cgroupUsedMb: number | null
    cgroupLimitMb: number
    effectiveUsedMb: number
    usageRatio: number
    pressure: 'normal' | 'soft' | 'critical'
}

function readNumericFile(filePath: string): number | null {
    try {
        const raw = fs.readFileSync(filePath, 'utf8').trim()
        if (!raw || raw === 'max') return null
        const val = Number(raw)
        if (!Number.isFinite(val) || val <= 0) return null
        // Игнорируем фиктивные "безлимитные" значения cgroup v1 (обычно > 1 ТБ)
        if (val > 1024 * 1024 * 1024 * 1024) return null
        return val
    } catch {
        return null
    }
}

function readCgroupMemory(): { usedBytes: number | null; limitBytes: number | null } {
    // cgroup v2
    const v2Used = readNumericFile('/sys/fs/cgroup/memory.current')
    const v2Limit = readNumericFile('/sys/fs/cgroup/memory.max')
    if (v2Used !== null || v2Limit !== null) {
        return {usedBytes: v2Used, limitBytes: v2Limit}
    }

    // cgroup v1 fallback
    const v1Used = readNumericFile('/sys/fs/cgroup/memory/memory.usage_in_bytes')
    const v1Limit = readNumericFile('/sys/fs/cgroup/memory/memory.limit_in_bytes')
    return {usedBytes: v1Used, limitBytes: v1Limit}
}

const toMb = (bytes: number) => Math.round((bytes / (1024 * 1024)) * 10) / 10

export function getMemorySnapshot(): MemorySnapshot {
    const mu = process.memoryUsage()
    const cg = readCgroupMemory()

    const rssMb = toMb(mu.rss)
    const heapUsedMb = toMb(mu.heapUsed)
    const heapTotalMb = toMb(mu.heapTotal)
    const externalMb = toMb(mu.external)
    const arrayBuffersMb = toMb(mu.arrayBuffers)
    const nonHeapRssMb = Math.max(0, Math.round((rssMb - heapTotalMb) * 10) / 10)

    const cgroupUsedMb = cg.usedBytes !== null ? toMb(cg.usedBytes) : null
    const cgroupLimitMb = cg.limitBytes !== null ? toMb(cg.limitBytes) : env.GATEWAY_MEMORY_LIMIT_MB

    const effectiveUsedMb = cgroupUsedMb !== null ? Math.max(rssMb, cgroupUsedMb) : rssMb
    const usageRatio = Math.round((effectiveUsedMb / Math.max(1, cgroupLimitMb)) * 1000) / 1000

    let pressure: 'normal' | 'soft' | 'critical' = 'normal'
    if (usageRatio >= env.GATEWAY_MEMORY_HARD_RATIO) {
        pressure = 'critical'
    } else if (usageRatio >= env.GATEWAY_MEMORY_SOFT_RATIO) {
        pressure = 'soft'
    }

    return {
        rssMb,
        heapUsedMb,
        heapTotalMb,
        externalMb,
        arrayBuffersMb,
        nonHeapRssMb,
        cgroupUsedMb,
        cgroupLimitMb,
        effectiveUsedMb,
        usageRatio,
        pressure,
    }
}