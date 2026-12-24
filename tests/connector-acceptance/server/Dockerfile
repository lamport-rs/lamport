# Lamport as the connector's test fixture runs a server: one container that answers on
# 8024 (HTTP) and 8124 (gRPC), with its own PostgreSQL inside. The binary is built beforehand
# (build.sh), so that a change to Lamport rebuilds only this thin image.
FROM postgres:18.7-bookworm
COPY lamport /usr/local/bin/lamport
COPY entrypoint.sh /usr/local/bin/lamport-entrypoint.sh
EXPOSE 8024 8124
ENTRYPOINT ["/usr/local/bin/lamport-entrypoint.sh"]
