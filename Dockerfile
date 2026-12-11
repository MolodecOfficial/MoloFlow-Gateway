FROM node:20-slim

# Настоящий Python 3 + pip + сертификаты для работы любых библиотек как на обычном сервере
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 \
    python3-pip \
    python3-venv \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY package*.json ./
RUN npm ci

COPY tsconfig.json ./
COPY src ./src

RUN npm run build && npm prune --omit=dev

ENV NODE_ENV=production
ENV HOST=0.0.0.0
ENV PORT=4000
ENV GATEWAY_PYTHON_ENGINE=auto
ENV GATEWAY_CLUSTER_MODE=false
ENV NODE_OPTIONS=--max-old-space-size=128
ENV PIP_DISABLE_PIP_VERSION_CHECK=1
ENV PIP_NO_CACHE_DIR=1

EXPOSE 4000

CMD ["node", "dist/server.js"]
