FROM golang:1.27.2-alpine AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download
COPY . .

ARG SERVICE
RUN CGO_ENABLED=0 go build -trimpath -o /out/service "./cmd/${SERVICE}" \
    && CGO_ENABLED=0 go build -trimpath -o /out/checkport ./docker/checkport

FROM scratch
COPY --from=build /out/service /service
COPY --from=build /out/checkport /checkport
USER 65532:65532
ENTRYPOINT ["/service"]
