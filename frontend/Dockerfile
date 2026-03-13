FROM node:20-alpine

WORKDIR /app
COPY package.json .
RUN --mount=type=cache,target=/root/.npm npm install

COPY index.html vite.config.js ./
COPY src ./src

CMD ["npm", "run", "dev"]
