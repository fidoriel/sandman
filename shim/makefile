build:
	CGO_ENABLED=0 GOOS=linux GOARCH=$(go env GOARCH) go build -tags no_grpc -ldflags '-s -w -extldflags "-static"' -o containerd-shim-sandman-v2

kind:
	kind create cluster && docker update --cpus 4 --memory 8g kind-control-plane 
	
dev: build
	docker cp containerd-shim-sandman-v2 kind-control-plane:/usr/local/bin/
