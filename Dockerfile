# Build a static chainlogd and chainlog, then ship only the binaries.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/chainlogd ./cmd/chainlog
# An empty data directory owned by the unprivileged user. A named volume
# mounted over it inherits that owner the first time it is created.
RUN mkdir /out-data

FROM scratch
COPY --from=build /out/chainlogd /out/chainlog /
COPY --from=build --chown=65532:65532 /out-data /data
USER 65532:65532
EXPOSE 7000 8000
ENTRYPOINT ["/chainlogd"]
