FROM node:24-alpine
ENV NODE_ENV=production
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev --ignore-scripts && npm cache clean --force
COPY contracts ./contracts
COPY scripts ./scripts
COPY src ./src
USER node
ENV SERVICE=gateway
# Node runs the TypeScript directly (type stripping); there is no build output to drift from source.
CMD ["sh", "-c", "exec node src/$SERVICE/main.ts"]
