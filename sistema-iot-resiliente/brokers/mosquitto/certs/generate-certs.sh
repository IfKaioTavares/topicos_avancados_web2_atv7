#!/bin/bash

# Create CA
openssl req -new -x509 -days 365 -nodes -out ca.crt -keyout ca.key -subj "/C=BR/ST=BA/L=Salvador/O=MyOrg/OU=MyOU/CN=MyCA"

# Create Server Cert
openssl req -new -nodes -out server.csr -keyout server.key -subj "/C=BR/ST=BA/L=Salvador/O=MyOrg/OU=MyOU/CN=localhost"
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out server.crt -days 365

# Create Client Cert
openssl req -new -nodes -out client.csr -keyout client.key -subj "/C=BR/ST=BA/L=Salvador/O=MyOrg/OU=MyOU/CN=client"
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out client.crt -days 365
