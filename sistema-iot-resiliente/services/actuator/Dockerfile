FROM node:20-slim

WORKDIR /usr/src/app

COPY package*.json ./

# Install libcoap server and CA bundle
RUN apt-get update && apt-get install -y --no-install-recommends \
	libcoap3-bin ca-certificates \
	&& rm -rf /var/lib/apt/lists/*

RUN npm install

COPY . .

RUN npm run build

CMD [ "npm", "start" ]
