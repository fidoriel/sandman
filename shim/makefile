CLUSTER ?= sandman

build:
	CGO_ENABLED=0 GOOS=linux GOARCH=$$(go env GOARCH) go build -tags no_grpc -ldflags '-s -w -extldflags "-static"' -o containerd-shim-sandman-v2

kind:
	kind create cluster --name $(CLUSTER) --config kind.yaml && docker update --cpus 4 --memory 4g --memory-swap 4g $(CLUSTER)-control-plane
	kubectl --context kind-$(CLUSTER) apply -f runtimeclass.yaml

# Build the shim and copy it into the kind node. It is picked up for every new
# pod sandbox, no containerd restart needed.
dev: build
	docker cp containerd-shim-sandman-v2 $(CLUSTER)-control-plane:/usr/local/bin/

# CRIU (host binary) and its config in the kind node, needed for the disk and
# ramdisk backends.
node:
	CLUSTER=$(CLUSTER) ./setup-node.sh

# VM-like memory limit for the node and the same value as Kubernetes' allocatable.
limit:
	CLUSTER=$(CLUSTER) ./limit-node.sh 8 5600
