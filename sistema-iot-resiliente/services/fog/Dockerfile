FROM node:20-slim

WORKDIR /usr/src/app

COPY package*.json ./

# CA certificates for TLS brokers
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
	&& rm -rf /var/lib/apt/lists/*

RUN npm install

COPY . .

RUN npm run build

CMD [ "npm", "start" ]
