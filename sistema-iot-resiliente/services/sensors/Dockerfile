FROM node:20-slim

WORKDIR /usr/src/app

COPY package*.json ./

# Install coap-client (libcoap) and dependencies. Try both package names across Debian versions.
RUN apt-get update \
	&& (apt-get install -y --no-install-recommends libcoap3-bin || apt-get install -y --no-install-recommends libcoap-2-bin) \
	&& apt-get install -y --no-install-recommends ca-certificates \
	&& rm -rf /var/lib/apt/lists/*

RUN npm install

COPY . .

RUN npm run build

CMD [ "npm", "start" ]
