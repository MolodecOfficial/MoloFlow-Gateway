// src/plugins/leader.ts
// Лёгкое разделяемое состояние лидерства (без зависимостей, чтобы не было циклических импортов).
import os from 'node:os'
import crypto from 'node:crypto'

export const INSTANCE_ID = `${os.hostname()}_${process.pid}_${crypto.randomUUID().slice(0, 6)}`

let botLeader = false

/** true — этот инстанс держит лиз и имеет право запускать ботов. */
export function isBotLeader(): boolean {
    return botLeader
}

export function setBotLeader(value: boolean) {
    botLeader = value
}
