FROM golang:1.27.1 AS build
WORKDIR /src
COPY go.mod ./
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=linux go build -o /cachesim .

FROM gcr.io/distroless/static:nonroot
COPY --from=build /cachesim /cachesim
EXPOSE 8001
ENTRYPOINT ["/cachesim"]
