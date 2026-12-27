[doc('the everyday gate, which CI runs too')]
check: lint test

test:
    go test -race -p 4 ./...
    promtool test rules examples/alerts_test.yml

build:
    go build -o bin/ ./...

lint:
    golangci-lint run ./...
    go vet ./...

[doc('regenerate avatar.png and brand.png from the SVGs')]
brand:
    bash ~/gitlab.com/dunn.dev/reference/repository/scripts/brand.sh
