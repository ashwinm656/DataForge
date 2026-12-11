# DATAFORGE frontend: Vite build served by nginx, /api proxied to the backend.
FROM node:22-alpine AS build
WORKDIR /app
COPY package.json ./
RUN corepack enable && yarn install --network-timeout 600000
COPY . .
ENV DISABLE_HOT_RELOAD=true
RUN yarn build

FROM nginx:1.27-alpine
# nginx renders templates with envsubst at start: BACKEND_URL points /api at the backend
ENV BACKEND_URL=http://backend:8001
COPY nginx.conf.template /etc/nginx/templates/default.conf.template
COPY --from=build /app/dist /usr/share/nginx/html
EXPOSE 80
