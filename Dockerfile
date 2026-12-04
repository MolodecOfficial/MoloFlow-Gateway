# MoloFlow Gateway — образ для VPS / Docker-хостингов.
# Внутри есть нативный Python 3: боты запускаются как обычные python-процессы
# (в разы легче по памяти, чем Pyodide/WASM, который используется при отсутствии Python).

FROM node:22-bookworm-slim AS build
WORKDIR /app
COPY package*.json ./
RUN npm ci
COPY tsconfig.json ./
COPY src ./src
RUN npm run build && npm prune --omit=dev

FROM node:22-bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 python3-pip ca-certificates tini \
    && rm -rf /var/lib/apt/lists/*

ENV NODE_ENV=production \
    PORT=4000 \
    HOST=0.0.0.0 \
    PIP_BREAK_SYSTEM_PACKAGES=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/dist ./dist
COPY package.json ./

EXPOSE 4000

HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD node -e "fetch('http://127.0.0.1:'+(process.env.PORT||4000)+'/health').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

# tini корректно пробрасывает SIGTERM -> Node успевает отпустить лиз и остановить ботов
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["node", "--expose-gc", "--max-old-space-size=384", "dist/server.js"]
