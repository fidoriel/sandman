FROM golang:1.27.1 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /proxy .

FROM gcr.io/distroless/static:nonroot
COPY --from=build /proxy /proxy
EXPOSE 8000 8000
VOLUME /trigger
ENTRYPOINT ["/proxy"]
