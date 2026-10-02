FROM node:22-alpine AS builder

WORKDIR /app
COPY package.json package-lock.json tsconfig.base.json ./
COPY packages/web-sdk/package.json packages/web-sdk/
COPY apps/web-demo/package.json apps/web-demo/
COPY apps/admin-console/package.json apps/admin-console/
RUN npm ci --no-audit --no-fund

COPY apps/admin-console apps/admin-console
RUN npm run build --workspace @moqcast/admin-console

FROM nginx:1.27-alpine AS runtime

COPY apps/admin-console/nginx.conf /etc/nginx/conf.d/default.conf
COPY apps/admin-console/docker-entrypoint.d/99-moqcast-admin-env.sh /docker-entrypoint.d/99-moqcast-admin-env.sh
RUN chmod +x /docker-entrypoint.d/99-moqcast-admin-env.sh
COPY --from=builder /app/apps/admin-console/dist /usr/share/nginx/html

EXPOSE 80/tcp
