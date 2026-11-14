import { MongoClient, ObjectId } from 'mongodb';

async function main() {
  const client = new MongoClient('mongodb+srv://molomongodb:molodecfordb@cluster0.cjtt1.mongodb.net/MoloFlowDB');
  await client.connect();
  const db = client.db('molo_ent_6ade69f9e169add9e8ddeced');
  const mod = await db.collection('modules').findOne({ _id: new ObjectId('6ae8c87c9db8c00cabf246f3') });
  
  let code = mod.code;
  code = code.replace(
    'if dc_client and dc_client.is_ready():\n                    await send_discord_routed_event(dc_client, watcher, ev)',
    'if getattr(config, "DISCORD_BOT_TOKEN", "").strip():\n                    await send_discord_routed_event(watcher, ev)'
  );
  
  const mainIdx = code.indexOf('async def main');
  const newMain = `async def main(context=None):
    if not config.BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN не задан в config.py!")

    session = create_proxied_session(config.WORKER_BASE_URL)
    bot = Bot(token=config.BOT_TOKEN, session=session)

    dp.startup.register(on_startup)
    dp.shutdown.register(on_shutdown)

    try:
        await dp.start_polling(bot, drop_pending_updates=True)
    finally:
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
`;
  code = code.slice(0, mainIdx) + newMain;

  // Also update discord_bot.py in mod.files so send_discord_routed_event sends via HTTP
  const files = mod.files || [];
  const dcFile = files.find(f => (f.name || f.path || '').includes('дискорд') || (f.path || '').includes('discord'));
  if (dcFile) {
    let dcCode = dcFile.code;
    const oldSendFunc = dcCode.slice(dcCode.indexOf('async def send_discord_routed_event'));
    const endIdx = oldSendFunc.indexOf('# =========================================================================');
    
    const newSendFunc = `async def send_discord_routed_event(watcher: DirectoryWatcher, event: dict):
    category = event.get("category", "directory_updates")
    raw_text = event.get("text", "")
    if not raw_text:
        return

    token = getattr(config, "DISCORD_BOT_TOKEN", "").strip()
    if not token:
        return

    md_text = html_to_discord_md(raw_text)
    targets = await watcher.resolve_targets(category, platform="dc")
    if not targets:
        return

    worker_url = getattr(config, "WORKER_BASE_URL", "").rstrip("/")
    base_api = f"{worker_url}/discord/api/v10" if worker_url else "https://discord.com/api/v10"

    import sys
    import json
    main_mod = sys.modules.get("__main__")
    http_post = getattr(main_mod, "gateway_http_post", None)
    if not http_post:
        logger.warning("[Discord] gateway_http_post bridge not found")
        return

    for t in targets:
        cid = str(t.get("chatId", "")).strip()
        if not cid:
            continue
        url = f"{base_api}/channels/{cid}/messages"
        payload = {
            "embeds": [{
                "description": md_text,
                "color": 0x2B82FB
            }]
        }
        try:
            res_str = await http_post(url, json.dumps(payload, ensure_ascii=False))
            logger.info(f"[Discord] Уведомление [{category}] отправлено в канал {cid}")
        except Exception as e:
            logger.error(f"[Discord] Не удалось отправить [{category}] в канал {cid}: {e}")

\n\n`;

    dcFile.code = dcCode.slice(0, dcCode.indexOf('async def send_discord_routed_event')) + newSendFunc + oldSendFunc.slice(endIdx);
  }

  await db.collection('modules').updateOne({ _id: mod._id }, { $set: { code, files } });
  console.log('bot.py and discord_bot.py successfully updated in MongoDB!');
  await client.close();
}

main().catch(console.error);
