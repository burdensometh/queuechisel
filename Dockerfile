ARG GO_IMAGE=golang:1.24.2
FROM ${GO_IMAGE} AS build
ARG GO_BIN_DIR=/usr/local/go/bin
ENV PATH="${GO_BIN_DIR}:${PATH}" CGO_ENABLED=0 GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off
WORKDIR /build
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
RUN go build -trimpath -o /queuechisel ./cmd/queuechisel

FROM scratch
COPY --from=build /queuechisel /queuechisel
USER 10001:10001
ENTRYPOINT ["/queuechisel"]
CMD ["serve", "-data", "/data"]
