FROM node:22-alpine AS build

WORKDIR /app

COPY package*.json ./
RUN npm ci

COPY . .
RUN npm run build

FROM build AS source_snapshot

RUN rm -rf /app/node_modules /app/dist

FROM nginx:1.27-alpine

RUN apk add --no-cache bash

WORKDIR /usr/share/nginx/html

COPY nginx/default.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist ./
COPY --from=source_snapshot /app /opt/project

EXPOSE 80

CMD ["nginx", "-g", "daemon off;"]
