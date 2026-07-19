FROM node:22-alpine AS builder

WORKDIR /app
COPY apps/web-demo/package*.json ./
RUN npm install
COPY apps/web-demo ./
RUN npm run build

FROM nginx:1.27-alpine AS runtime

COPY apps/web-demo/nginx.conf /etc/nginx/conf.d/default.conf
COPY apps/web-demo/docker-entrypoint.d/99-moqcast-env.sh /docker-entrypoint.d/99-moqcast-env.sh
RUN chmod +x /docker-entrypoint.d/99-moqcast-env.sh
COPY --from=builder /app/dist /usr/share/nginx/html

EXPOSE 80/tcp
