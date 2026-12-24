FROM node:22-alpine
WORKDIR /app
COPY notification-worker/package*.json ./
RUN npm ci --omit=dev
COPY notification-worker/src ./src
COPY proto /proto
CMD ["node", "src/index.js"]
