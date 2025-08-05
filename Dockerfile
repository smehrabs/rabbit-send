FROM node:22

WORKDIR /app

COPY package.json ./

RUN npm install \
    && npm install typescript -g

COPY . .

RUN tsc

COPY .env /app/.env

CMD ["node", ".", "--debug", "--queue", "forvest"]
