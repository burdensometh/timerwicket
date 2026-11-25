ARG GO_IMAGE=golang:1.24.2-bookworm
FROM ${GO_IMAGE}
ARG GO_BIN_DIR=/usr/local/go/bin
ENV PATH=${GO_BIN_DIR}:${PATH} GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off CGO_ENABLED=0
WORKDIR /build
COPY go.mod ./
COPY cmd/ cmd/
COPY internal/ internal/
RUN go build -trimpath -o /usr/local/bin/timerwicket ./cmd/timerwicket
WORKDIR /tmp
ENTRYPOINT ["/usr/local/bin/timerwicket"]
