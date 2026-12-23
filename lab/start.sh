#!/bin/sh
# Start the disposable instance on loopback inside its private network namespace.
set -eu
sed -i 's/^nifi.web.https.host=.*/nifi.web.https.host=/
s/^nifi.web.https.port=.*/nifi.web.https.port=/
s/^nifi.security.keystore=.*/nifi.security.keystore=/
s/^nifi.security.truststore=.*/nifi.security.truststore=/
s/^nifi.web.http.host=.*/nifi.web.http.host=127.0.0.1/
s/^nifi.web.http.port=.*/nifi.web.http.port=8080/
s/^nifi.remote.input.secure=.*/nifi.remote.input.secure=false/' conf/nifi.properties
sed -i 's/-Xms1g/-Xms256m/;s/-Xmx1g/-Xmx768m/' conf/bootstrap.conf
exec bin/nifi.sh run
