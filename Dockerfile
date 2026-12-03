FROM golang:1.26-alpine AS build

RUN apk add --no-cache git

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN VERSION=$(git describe --tags --always 2>/dev/null || echo dev) \
 && CGO_ENABLED=0 go build -buildvcs=false -ldflags "-X main.version=${VERSION}" -o /inobi ./cmd/inobi

FROM alpine:3.22

WORKDIR /app
RUN chown nobody:nobody /app

COPY --from=build /inobi /usr/local/bin/inobi

USER nobody

ENTRYPOINT ["inobi"]
CMD ["run", "--config", "config.yaml"]
