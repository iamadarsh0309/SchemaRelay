FROM node:24.11.1-alpine AS build
WORKDIR /app
COPY adapters/trpc/package*.json ./
RUN npm ci
COPY adapters/trpc/tsconfig.json ./
COPY adapters/trpc/src ./src
RUN npm run build && npm prune --omit=dev

FROM node:24.11.1-alpine
WORKDIR /app
COPY --from=build /app/package.json ./
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/dist ./dist
COPY api/adapter/v1/adapter.proto ./adapter.proto
ENV GATEWAY_ADAPTER_PROTO=/app/adapter.proto ADAPTER_LISTEN=0.0.0.0:9090
USER node
CMD ["node", "dist/server.js"]
