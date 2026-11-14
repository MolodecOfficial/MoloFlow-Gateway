import { loadPyodide } from 'pyodide';
import os from 'node:os';
import path from 'node:path';

async function main() {
  const cacheDir = path.join(os.tmpdir(), 'pyodide_cache');
  const py = await loadPyodide({ packageCacheDir: cacheDir });
  await py.loadPackage('micropip');
  const micropip = py.pyimport('micropip');
  await micropip.install('discord.py');
  
  py.globals.set('js_fetch', async (url, method, headersJson, bodyStr) => {
    const headers = JSON.parse(headersJson || '{}');
    const init = {
      method: method || 'GET',
      headers,
    };
    if (bodyStr && method !== 'GET' && method !== 'HEAD') {
      init.body = bodyStr;
    }
    const res = await fetch(url, init);
    const text = await res.text();
    return JSON.stringify({
      status: res.status,
      headers: Object.fromEntries(res.headers.entries()),
      text: text,
    });
  });

  const script = `
import discord
from discord.ext import commands

print("Discord version:", discord.__version__)
`;
  await py.runPythonAsync(script);
  console.log("Success!");
}

main().catch(console.error);
