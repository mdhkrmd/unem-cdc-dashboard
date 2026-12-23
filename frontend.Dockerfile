FROM docker.io/library/node:22-alpine AS build

WORKDIR /app

COPY package*.json ./
RUN npm ci

COPY . .
ARG VITE_DEFAULT_KAFKA_CONNECT_HOST_PORT=localhost:8083
ENV VITE_DEFAULT_KAFKA_CONNECT_HOST_PORT=$VITE_DEFAULT_KAFKA_CONNECT_HOST_PORT
RUN npm run build

FROM docker.io/library/nginx:1.27-alpine

RUN apk add --no-cache bash

WORKDIR /usr/share/nginx/html

COPY nginx/default.conf.template /etc/nginx/templates/default.conf.template
COPY --from=build /app/dist ./

ENV BACKEND_UPSTREAM=http://backend:8000
ENV NGINX_ENVSUBST_FILTER=^BACKEND_UPSTREAM$

EXPOSE 80

CMD ["nginx", "-g", "daemon off;"]
