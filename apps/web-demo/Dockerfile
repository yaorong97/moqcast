FROM node:22-alpine AS builder

WORKDIR /app
COPY apps/web-demo/package.json apps/web-demo/package-lock.json apps/web-demo/
COPY packages/web-sdk/package.json packages/web-sdk/package-lock.json packages/web-sdk/

WORKDIR /app/packages/web-sdk
RUN npm ci --no-audit --no-fund
COPY schemas/protocol/v1 /app/schemas/protocol/v1
COPY packages/web-sdk /app/packages/web-sdk
RUN npm run generate:protocol

WORKDIR /app/apps/web-demo
RUN npm ci
COPY apps/web-demo /app/apps/web-demo
RUN npm run build

FROM nginx:1.27-alpine AS runtime

COPY apps/web-demo/nginx.conf /etc/nginx/conf.d/default.conf
COPY apps/web-demo/docker-entrypoint.d/99-moqcast-env.sh /docker-entrypoint.d/99-moqcast-env.sh
RUN chmod +x /docker-entrypoint.d/99-moqcast-env.sh
COPY --from=builder /app/apps/web-demo/dist /usr/share/nginx/html

EXPOSE 80/tcp
