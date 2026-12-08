# Image for the Orders/Warehouse example, built in the cluster from this folder (see deploy/build.yaml):
#   oc start-build kaas-orders-warehouse -n kaas-demo --from-dir=examples/orders-warehouse --follow
# Stage 1 compiles on UBI 9 so that the binary links against the same glibc as the runtime image.
# GOTOOLCHAIN=auto fetches the Go version named in go.mod when the builder's Go is older.
FROM registry.access.redhat.com/ubi9/go-toolset:latest AS build
ENV GOTOOLCHAIN=auto CGO_ENABLED=1 GOFLAGS=-mod=readonly
WORKDIR /opt/app-root/src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go client_init.go client_init_test.go ./
RUN go vet . && go test -count=1 .  && go build -buildvcs=false -o /opt/app-root/orders-warehouse . && sha256sum /opt/app-root/orders-warehouse

FROM registry.redhat.io/amq-streams/kafka-42-rhel9@sha256:ce7dc91b664600c6f06e1df3d6b56a4684bb779865d9c28b4df648addd89189d
USER 0
COPY --from=build /opt/app-root/orders-warehouse /opt/kaas/orders-warehouse
RUN chmod 0555 /opt/kaas/orders-warehouse
USER 1001:0
ENV HOME=/tmp
WORKDIR /tmp
ENTRYPOINT ["/opt/kaas/orders-warehouse"]
