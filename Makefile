IMAGE_REPO ?= kubedml/controller
IMAGE_TAG  ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
IMG        ?= $(IMAGE_REPO):$(IMAGE_TAG)

CONTROLLER_GEN ?= go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.16.0
KUSTOMIZE      ?= go run sigs.k8s.io/kustomize/kustomize/v5@v5.4.2

.PHONY: all generate manifests build test lint fmt docker-build docker-push install uninstall deploy undeploy run

all: build

generate:
	$(CONTROLLER_GEN) object:headerFile="hack/boilerplate.go.txt" paths="./..."

manifests:
	$(CONTROLLER_GEN) \
		crd:trivialVersions=true,preserveUnknownFields=false \
		rbac:roleName=kubedml-controller \
		webhook \
		paths="./..." \
		output:crd:artifacts:config=config/crd/bases \
		output:rbac:artifacts:config=config/rbac

build:
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/manager ./cmd/manager

test:
	go test ./... -v -race -coverprofile=cover.out -covermode=atomic

lint:
	golangci-lint run ./...

fmt:
	gofmt -w -s .
	goimports -w .

docker-build:
	docker build -t $(IMG) .

docker-push:
	docker push $(IMG)

install:
	kubectl apply -f config/crd/bases/

uninstall:
	kubectl delete -f config/crd/bases/ --ignore-not-found

deploy:
	kubectl apply -f config/rbac/
	kubectl apply -f config/manager/

undeploy:
	kubectl delete -f config/manager/ --ignore-not-found
	kubectl delete -f config/rbac/ --ignore-not-found

run: generate
	go run ./cmd/manager \
		--leader-elect=false \
		--metrics-bind-address=:8082 \
		--health-probe-bind-address=:8083 \
		--log-level=debug
