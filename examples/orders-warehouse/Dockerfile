# Runtime image for the Orders/Warehouse example.
# Build the binary first on linux/amd64:  go build -buildvcs=false -mod=readonly -o orders-warehouse .
FROM registry.redhat.io/amq-streams/kafka-42-rhel9@sha256:ce7dc91b664600c6f06e1df3d6b56a4684bb779865d9c28b4df648addd89189d
USER 0
COPY orders-warehouse /opt/kaas/orders-warehouse
RUN chmod 0555 /opt/kaas/orders-warehouse
USER 1001:0
ENV HOME=/tmp
WORKDIR /tmp
ENTRYPOINT ["/opt/kaas/orders-warehouse"]
