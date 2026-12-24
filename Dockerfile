FROM docker.io/library/golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 go build -trimpath -o /garden-send .

FROM docker.io/library/alpine:3.22
COPY --from=build /garden-send /usr/local/bin/garden-send
USER nobody
WORKDIR /data
ENTRYPOINT ["garden-send"]
