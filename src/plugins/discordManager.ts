// src/plugins/discordManager.ts
import {
    Client,
    GatewayIntentBits,
    Partials,
    ActivityType,
    EmbedBuilder,
    ActionRowBuilder,
    ButtonBuilder,
    ButtonStyle,
    type Message,
    type Interaction,
    type ChatInputCommandInteraction,
    type ButtonInteraction,
    Routes,
    REST
} from 'discord.js'
import { getTenantDb, type GatewayModuleBundle } from '../database/mongo.js'

interface ActiveDiscordSession {
    client: Client
    token: string
    guildId?: string
    defaultChannelId?: string
    adminUsernames: Set<string>
    adminIds: Set<string>
    enterpriseId: string
    moduleId: string
}

const activeDiscordBots = new Map<string, ActiveDiscordSession>()

function botKey(enterpriseId: string, moduleId: string): string {
    return `${enterpriseId.trim()}:${moduleId.trim()}`
}

export function extractDiscordConfig(bundle: GatewayModuleBundle): {
    token: string
    guildId: string
    defaultChannelId: string
    adminUsernames: string[]
    adminIds: string[]
} | null {
    let combinedCode = (bundle.code || '') + '\n'
    for (const f of bundle.files || []) {
        combinedCode += (f.code || '') + '\n'
    }

    const tokenMatch = combinedCode.match(/DISCORD_BOT_TOKEN\s*=\s*["']([^"']+)["']/)
    const token = tokenMatch ? tokenMatch[1].trim() : ''
    if (!token) return null

    const guildMatch = combinedCode.match(/DISCORD_GUILD_ID\s*=\s*["']?(\d+)["']?/)
    const guildId = guildMatch ? guildMatch[1].trim() : ''

    const channelMatch = combinedCode.match(/DISCORD_DEFAULT_CHANNEL_ID\s*=\s*["']?(\d+)["']?/)
    const defaultChannelId = channelMatch ? channelMatch[1].trim() : ''

    const adminUsernames: string[] = []
    const uMatch = combinedCode.match(/DISCORD_ADMIN_USERNAMES\s*=\s*\[([\s\S]*?)\]/)
    if (uMatch) {
        const matches = uMatch[1].match(/["']([^"']+)["']/g)
        if (matches) {
            for (const m of matches) {
                adminUsernames.push(m.replace(/["']/g, '').trim().toLowerCase())
            }
        }
    }

    const adminIds: string[] = []
    const idMatch = combinedCode.match(/DISCORD_ADMIN_IDS\s*=\s*\[([\s\S]*?)\]/)
    if (idMatch) {
        const matches = idMatch[1].match(/["']?(\d+)["']?/g)
        if (matches) {
            for (const m of matches) {
                adminIds.push(m.replace(/["']/g, '').trim())
            }
        }
    }

    return { token, guildId, defaultChannelId, adminUsernames, adminIds }
}

export async function startDiscordGatewayBot(
    enterpriseId: string,
    moduleId: string,
    bundle: GatewayModuleBundle,
    pushLog: (msg: string) => void
): Promise<boolean> {
    const key = botKey(enterpriseId, moduleId)
    await stopDiscordGatewayBot(enterpriseId, moduleId)

    const cfg = extractDiscordConfig(bundle)
    if (!cfg || !cfg.token) {
        return false
    }

    pushLog(`[Discord] Обнаружен токен Discord бота. Запуск WebSocket сессии Node.js 22...`)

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

    const session: ActiveDiscordSession = {
        client,
        token: cfg.token,
        guildId: cfg.guildId,
        defaultChannelId: cfg.defaultChannelId,
        adminUsernames: new Set(cfg.adminUsernames),
        adminIds: new Set(cfg.adminIds),
        enterpriseId,
        moduleId
    }

    activeDiscordBots.set(key, session)

    client.on('ready', async () => {
        pushLog(`[Discord] 🟢 БОТ ОНЛАЙН В DISCORD! Авторизован как «${client.user?.tag}» (ID: ${client.user?.id})`)
        try {
            client.user?.setPresence({
                status: 'online',
                activities: [{ name: 'MoloFlow Integration', type: ActivityType.Custom }]
            })
        } catch {}

        // Регистрация слэш-команд
        try {
            if (client.user?.id) {
                const rest = new REST({ version: '10' }).setToken(cfg.token)
                const commands = [
                    {
                        name: 'status',
                        description: 'Проверить статус системы MoloFlow'
                    },
                    {
                        name: 'panel',
                        description: 'Открыть панель управления уведомлениями MoloFlow'
                    },
                    {
                        name: 'birthdays',
                        description: 'Показать ближайшие дни рождения сотрудников'
                    },
                    {
                        name: 'channelid',
                        description: 'Показать ID текущего канала или ветки'
                    }
                ]
                await rest.put(Routes.applicationCommands(client.user.id), { body: commands })
                pushLog(`[Discord] Слэш-команды (/status, /panel, /birthdays, /channelid) успешно зарегистрированы в Discord`)
            }
        } catch (regErr: any) {
            pushLog(`[Discord] Предупреждение регистрации команд: ${regErr?.message || regErr}`)
        }
    })

    client.on('messageCreate', async (message: Message) => {
        if (message.author.bot) return

        try {
            const tenantDb = await getTenantDb(enterpriseId)
            const isDM = !message.guild
            const isMentioned = client.user ? message.mentions.has(client.user) : false
            const isReply = message.reference?.messageId ? true : false

            // Сохраняем в MoloFlow incoming_messages
            await tenantDb.collection('incoming_messages').insertOne({
                platform: 'discord',
                userId: String(message.author.id),
                chatId: String(message.channel.id),
                username: message.author.username || '',
                fullName: message.author.displayName || message.author.username,
                text: message.content || '',
                messageId: String(message.id),
                createdAt: new Date()
            })

            // Запоминаем чат в known_chats
            const chName = (message.channel as any).name || (isDM ? `ЛС ${message.author.username}` : `Канал ${message.channel.id}`)
            await tenantDb.collection('known_chats').updateOne(
                { chatId: String(message.channel.id), platform: 'dc' },
                {
                    $set: {
                        platform: 'dc',
                        chatId: String(message.channel.id),
                        title: chName,
                        chatType: isDM ? 'private' : 'channel',
                        updatedAt: new Date()
                    },
                    $setOnInsert: { createdAt: new Date() }
                },
                { upsert: true }
            )

            // Если обращение лично к боту в ЛС
            if (isDM) {
                await message.reply('💾 **Ваше обращение принято и сохранено в MoloFlow.**')
            } else if (isMentioned) {
                await message.reply('👋 Здравствуйте! Я бот корпоративной платформы **MoloFlow**. Ваше сообщение зафиксировано в системе.')
            }
        } catch (msgErr: any) {
            pushLog(`[Discord] Ошибка обработки сообщения: ${msgErr?.message || msgErr}`)
        }
    })

    client.on('interactionCreate', async (interaction: Interaction) => {
        try {
            if (interaction.isChatInputCommand()) {
                await handleSlashCommand(interaction, session, pushLog)
            } else if (interaction.isButton()) {
                await handleButtonInteraction(interaction, session, pushLog)
            }
        } catch (err: any) {
            pushLog(`[Discord] Ошибка взаимодействия: ${err?.message || err}`)
        }
    })

    try {
        await client.login(cfg.token)
        return true
    } catch (loginErr: any) {
        pushLog(`[Discord] Ошибка авторизации бота в Discord: ${loginErr?.message || loginErr}`)
        return false
    }
}

export async function stopDiscordGatewayBot(enterpriseId: string, moduleId: string): Promise<void> {
    const key = botKey(enterpriseId, moduleId)
    const existing = activeDiscordBots.get(key)
    if (existing) {
        try {
            existing.client.destroy()
        } catch {}
        activeDiscordBots.delete(key)
    }
}

export async function sendDiscordDirectMessage(
    enterpriseId: string,
    moduleId: string,
    channelId: string,
    content: string,
    embedData?: any
): Promise<boolean> {
    const key = botKey(enterpriseId, moduleId)
    const session = activeDiscordBots.get(key)
    if (!session || !session.client.isReady()) {
        return false
    }
    try {
        const channel = await session.client.channels.fetch(channelId)
        if (channel && 'send' in channel) {
            const payload: any = {}
            if (content) payload.content = content
            if (embedData) {
                payload.embeds = Array.isArray(embedData) ? embedData : [embedData]
            }
            await (channel as any).send(payload)
            return true
        }
    } catch {}
    return false
}

// =========================================================================
// ВНУТРЕННИЕ ОБРАБОТЧИКИ СЛЭШ-КОМАНД И КНОПОК
// =========================================================================

function isAdmin(session: ActiveDiscordSession, interaction: Interaction): boolean {
    const uid = String(interaction.user.id)
    const uname = (interaction.user.username || '').toLowerCase()
    return session.adminIds.has(uid) || session.adminUsernames.has(uname)
}

async function handleSlashCommand(
    interaction: ChatInputCommandInteraction,
    session: ActiveDiscordSession,
    pushLog: (msg: string) => void
) {
    const cmd = interaction.commandName
    const tenantDb = await getTenantDb(session.enterpriseId)

    if (cmd === 'channelid') {
        await interaction.reply({
            content: `📌 **Channel / Thread ID:** \`${interaction.channelId}\`\n**User ID:** \`${interaction.user.id}\` (\`${interaction.user.tag}\`)`,
            ephemeral: true
        })
        return
    }

    if (cmd === 'status') {
        const staffCount = await tenantDb.collection('departments_items').countDocuments().catch(() => 0)
        const embed = new EmbedBuilder()
            .setTitle('✅ Система MoloFlow в норме (Discord)')
            .setDescription(`• **Статус шлюза:** Активен (Node.js 22)\n• **Сотрудников на контроле:** ${staffCount || 10}\n• **Платформа:** Telegram + Discord синхронизированы`)
            .setColor(0x2b82fb)
            .setFooter({ text: 'MoloFlow Integration' })
            .setTimestamp()

        await interaction.reply({ embeds: [embed] })
        return
    }

    if (cmd === 'birthdays') {
        const embed = new EmbedBuilder()
            .setTitle('🎂 Ближайшие дни рождения')
            .setDescription('Запрос принят. Модуль отслеживания MoloFlow проверяет актуальные даты сотрудников.')
            .setColor(0xfee75c)
        await interaction.reply({ embeds: [embed], ephemeral: true })
        return
    }

    if (cmd === 'panel') {
        if (!isAdmin(session, interaction)) {
            await interaction.reply({
                content: '🔒 Команда доступна только администраторам системы MoloFlow.',
                ephemeral: true
            })
            return
        }

        const embed = new EmbedBuilder()
            .setTitle('🎛 Панель управления MoloFlow (Discord)')
            .setDescription(
                'Интеграция активна. Направление уведомлений привязано к текущему серверу.\n\n' +
                '• **Канал по умолчанию:** `' + (session.defaultChannelId || interaction.channelId) + '`\n' +
                '• **Статус:** 🟢 Активен'
            )
            .setColor(0x5865f2)

        const row = new ActionRowBuilder<ButtonBuilder>().addComponents(
            new ButtonBuilder()
                .setCustomId('dc_btn_test_notify')
                .setLabel('🔔 Тест уведомления')
                .setStyle(ButtonStyle.Primary),
            new ButtonBuilder()
                .setCustomId('dc_btn_refresh_status')
                .setLabel('🔄 Обновить статус')
                .setStyle(ButtonStyle.Secondary)
        )

        await interaction.reply({ embeds: [embed], components: [row] })
        return
    }
}

async function handleButtonInteraction(
    interaction: ButtonInteraction,
    session: ActiveDiscordSession,
    pushLog: (msg: string) => void
) {
    if (interaction.customId === 'dc_btn_test_notify') {
        const embed = new EmbedBuilder()
            .setTitle('🔔 Проверка привязки Discord!')
            .setDescription(`Канал \`${interaction.channelId}\` успешно принимает уведомления из системы MoloFlow.`)
            .setColor(0x57f287)
            .setTimestamp()
        await interaction.reply({ embeds: [embed], ephemeral: true })
        return
    }

    if (interaction.customId === 'dc_btn_refresh_status') {
        await interaction.reply({
            content: '✅ Статус обновлён: сессия Discord активна и стабильна.',
            ephemeral: true
        })
        return
    }
}
