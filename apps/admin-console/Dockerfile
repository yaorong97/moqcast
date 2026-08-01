FROM node:22-alpine AS builder

WORKDIR /app
COPY apps/admin-console/package*.json ./
RUN npm install
COPY apps/admin-console ./
RUN npm run build

FROM nginx:1.27-alpine AS runtime

COPY apps/admin-console/nginx.conf /etc/nginx/conf.d/default.conf
COPY apps/admin-console/docker-entrypoint.d/99-moqcast-admin-env.sh /docker-entrypoint.d/99-moqcast-admin-env.sh
RUN chmod +x /docker-entrypoint.d/99-moqcast-admin-env.sh
COPY --from=builder /app/dist /usr/share/nginx/html

EXPOSE 80/tcp
