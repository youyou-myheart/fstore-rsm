.PHONY: test test-fstore

test:
	go test -race -count=1 -v ./...

test-fstore:
	CGO_ENABLED=1 go test -race -count=1 -tags="fstore fha" -v ./...
