FROM node:22-alpine AS builder

WORKDIR /app
COPY package.json package-lock.json tsconfig.base.json ./
COPY packages/web-sdk/package.json packages/web-sdk/
COPY apps/web-demo/package.json apps/web-demo/
COPY apps/admin-console/package.json apps/admin-console/
RUN npm ci --no-audit --no-fund

COPY schemas/protocol/v1 schemas/protocol/v1
COPY packages/web-sdk packages/web-sdk
RUN npm run generate:protocol --workspace @moqcast/web-sdk
COPY apps/web-demo apps/web-demo
RUN npm run build --workspace @moqcast/web-demo

FROM nginx:1.27-alpine AS runtime

COPY apps/web-demo/nginx.conf /etc/nginx/conf.d/default.conf
COPY apps/web-demo/docker-entrypoint.d/99-moqcast-env.sh /docker-entrypoint.d/99-moqcast-env.sh
RUN chmod +x /docker-entrypoint.d/99-moqcast-env.sh
COPY --from=builder /app/apps/web-demo/dist /usr/share/nginx/html

EXPOSE 80/tcp
