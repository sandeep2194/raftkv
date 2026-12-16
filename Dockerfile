FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /raftkv ./cmd/raftkv

FROM alpine:3.21
RUN adduser -D -u 10001 raftkv && mkdir /data && chown raftkv /data
COPY --from=build /raftkv /usr/local/bin/raftkv
USER raftkv
VOLUME /data
ENTRYPOINT ["raftkv"]
