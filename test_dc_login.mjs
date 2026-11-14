import { loadPyodide } from 'pyodide';
import os from 'node:os';
import path from 'node:path';

async function main() {
  const cacheDir = path.join(os.tmpdir(), 'pyodide_cache');
  const py = await loadPyodide({ packageCacheDir: cacheDir });
  await py.loadPackage('micropip');
  const micropip = py.pyimport('micropip');
  await micropip.install('discord.py');
  
  const script = `
import discord
from discord.ext import commands

intents = discord.Intents.default()
intents.message_content = True
client = commands.Bot(command_prefix="!", intents=intents)

try:
    print("Testing client.login...")
    await client.login("MTU3MTEwNzg4NTg4MTIzNzU3Ng.GZkIIA.V2W7KnCRJKHJRmuGtPmTy0YSZuUUI_jElyt2FQ")
    print("Login successful! User:", client.user)
except Exception as e:
    import traceback
    traceback.print_exc()
`;
  await py.runPythonAsync(script);
}

main().catch(console.error);
