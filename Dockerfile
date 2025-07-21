FROM node:22

WORKDIR /app

COPY package.json ./

RUN npm install \
    && npm install typescript -g

COPY . .

RUN tsc

COPY .env /app/.env

# EXPOSE 7006

CMD ["node", ".", "--debug", "--queue", "forvest"]
