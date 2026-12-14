APP := dynaget
PKG := ./cmd/dynaget
BASE_VERSION := $(shell tr -d ' \n\r' < VERSION 2>/dev/null || echo 0.1.0)
GIT_TAG := $(shell git describe --tags --exact-match 2>/dev/null)
VERSION := $(if $(GIT_TAG),$(GIT_TAG),v$(BASE_VERSION))
COMMIT := $(shell git rev-parse --short HEAD 2>/dev/null || echo dev)
DATE := $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.date=$(DATE)

.PHONY: build install test build-all tag clean

build:
	go build -ldflags "$(LDFLAGS)" -o $(APP) $(PKG)

install:
	go install -ldflags "$(LDFLAGS)" $(PKG)

test:
	go test -count=1 -race ./...

build-all:
	@mkdir -p dist
	GOOS=darwin GOARCH=arm64 go build -ldflags "$(LDFLAGS)" -o dist/$(APP)-darwin-arm64 $(PKG)
	GOOS=darwin GOARCH=amd64 go build -ldflags "$(LDFLAGS)" -o dist/$(APP)-darwin-amd64 $(PKG)
	GOOS=linux GOARCH=amd64 go build -ldflags "$(LDFLAGS)" -o dist/$(APP)-linux-amd64 $(PKG)
	GOOS=linux GOARCH=arm64 go build -ldflags "$(LDFLAGS)" -o dist/$(APP)-linux-arm64 $(PKG)
	GOOS=windows GOARCH=amd64 go build -ldflags "$(LDFLAGS)" -o dist/$(APP)-windows-amd64.exe $(PKG)
	GOOS=windows GOARCH=arm64 go build -ldflags "$(LDFLAGS)" -o dist/$(APP)-windows-arm64.exe $(PKG)
	@cd dist && shasum -a 256 $(APP)-* > checksums.txt

# 用法: make tag V=0.1.1（更新 VERSION、提交并创建带注释标签 v0.1.1）
tag:
	@test -n "$(V)" || (echo "请通过 V=X.Y.Z 指定版本号，例如 make tag V=0.1.1" && exit 1)
	@echo "$(V)" | grep -qE '^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$$' || (echo "版本号格式无效: $(V)" && exit 1)
	@test -z "$$(git status --porcelain --untracked-files=no)" || (echo "工作区存在未提交改动，请先提交" && exit 1)
	printf "%s\n" "$(V)" > VERSION
	git add VERSION
	git commit -m "chore(release): bump version to v$(V)"
	git tag -a "v$(V)" -m "Release v$(V)"
	@echo "已创建标签 v$(V)，确认后请执行: git push origin main v$(V)"

clean:
	rm -rf $(APP) dist
