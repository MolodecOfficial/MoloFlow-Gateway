// src/plugins/discordBridge.ts
import {
    Client,
    GatewayIntentBits,
    Partials,
    ActivityType,
    Routes,
    REST
} from 'discord.js'

export interface UniversalDiscordSession {
    client: Client
    token: string
    destroy: () => void
}

const activeSessions = new Map<string, UniversalDiscordSession>()

export async function connectUniversalDiscord(
    sessionKey: string,
    token: string,
    onReady: (botUser: any) => Promise<void> | void,
    onMessage: (rawMessage: any) => Promise<void> | void,
    onInteraction: (rawInteraction: any) => Promise<any>,
    commandsToRegister?: any[]
): Promise<boolean> {
    disconnectUniversalDiscord(sessionKey)

    const cleanToken = String(token || '').trim()
    if (!cleanToken) return false

    const client = new Client({
        intents: [
            GatewayIntentBits.Guilds,
            GatewayIntentBits.GuildMessages,
            GatewayIntentBits.DirectMessages,
            GatewayIntentBits.MessageContent,
            GatewayIntentBits.GuildMembers
        ],
        partials: [Partials.Channel, Partials.Message, Partials.User]
    })

    client.on('ready', async () => {
        try {
            client.user?.setPresence({
                status: 'online',
                activities: [{ name: 'MoloFlow Bot', type: ActivityType.Custom }]
            })

            if (commandsToRegister && Array.isArray(commandsToRegister) && commandsToRegister.length && client.user?.id) {
                try {
                    const rest = new REST({ version: '10' }).setToken(cleanToken)
                    await rest.put(Routes.applicationCommands(client.user.id), { body: commandsToRegister })
                } catch (regErr: any) {
                    console.error('[UniversalDiscord] Error syncing slash commands:', regErr?.message || regErr)
                }
            }

            const rawUser = {
                id: client.user?.id,
                username: client.user?.username,
                tag: client.user?.tag,
                bot: true
            }
            await onReady(rawUser)
        } catch (e: any) {
            console.error('[UniversalDiscord] onReady error:', e?.message || e)
        }
    })

    client.on('messageCreate', async (message) => {
        if (message.author.bot) return
        try {
            const raw = {
                id: message.id,
                content: message.content || '',
                author: {
                    id: message.author.id,
                    username: message.author.username,
                    displayName: message.author.displayName || message.author.username,
                    bot: message.author.bot
                },
                channel: {
                    id: message.channel.id,
                    name: (message.channel as any).name || `Channel ${message.channel.id}`,
                    type: message.guild ? 'channel' : 'private'
                },
                guild: message.guild ? { id: message.guild.id } : null,
                mentions: message.mentions.users.map(u => ({ id: u.id, username: u.username })),
                reference: message.reference ? { messageId: message.reference.messageId } : null,
                createdTimestamp: message.createdTimestamp
            }
            await onMessage(raw)
        } catch (e: any) {
            console.error('[UniversalDiscord] onMessage error:', e?.message || e)
        }
    })

    client.on('interactionCreate', async (interaction) => {
        try {
            if (interaction.isChatInputCommand()) {
                const raw = {
                    id: interaction.id,
                    type: 'command',
                    commandName: interaction.commandName,
                    channelId: interaction.channelId,
                    channel: {
                        id: interaction.channelId,
                        name: (interaction.channel as any)?.name || `Channel ${interaction.channelId}`,
                        type: interaction.guild ? 'channel' : 'private'
                    },
                    user: {
                        id: interaction.user.id,
                        username: interaction.user.username,
                        tag: interaction.user.tag
                    },
                    guild: interaction.guild ? { id: interaction.guild.id } : null
                }
                const response = await onInteraction(raw)
                if (response && !interaction.replied) {
                    await interaction.reply(response)
                }
            } else if (interaction.isButton()) {
                const raw = {
                    id: interaction.id,
                    type: 'button',
                    customId: interaction.customId,
                    channelId: interaction.channelId,
                    user: {
                        id: interaction.user.id,
                        username: interaction.user.username
                    }
                }
                const response = await onInteraction(raw)
                if (response && !interaction.replied) {
                    await interaction.reply(response)
                }
            }
        } catch (e: any) {
            console.error('[UniversalDiscord] onInteraction error:', e?.message || e)
        }
    })

    activeSessions.set(sessionKey, {
        client,
        token: cleanToken,
        destroy: () => {
            try {
                client.destroy()
            } catch {}
        }
    })

    try {
        await client.login(cleanToken)
        return true
    } catch (err: any) {
        console.error('[UniversalDiscord] Login failed:', err?.message || err)
        disconnectUniversalDiscord(sessionKey)
        return false
    }
}

export function disconnectUniversalDiscord(sessionKey: string) {
    const existing = activeSessions.get(sessionKey)
    if (existing) {
        existing.destroy()
        activeSessions.delete(sessionKey)
    }
}

export async function sendUniversalDiscordMessage(channelId: string, payload: any): Promise<boolean> {
    const cid = String(channelId || '').trim()
    if (!cid) return false
    for (const session of activeSessions.values()) {
        if (!session.client.isReady()) continue
        try {
            const channel = await session.client.channels.fetch(cid)
            if (channel && 'send' in channel) {
                await (channel as any).send(payload)
                return true
            }
        } catch (err: any) {
            // Channel not in this bot's guilds or permissions missing, continue
        }
    }
    return false
}
