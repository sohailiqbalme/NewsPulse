# newspulse developer tasks.
#
# Codegen tool versions are PINNED so generated clients are reproducible.
# Bump them deliberately, regenerate, and review the diff:
#   openapi-generator-cli (npm wrapper) 2.45.0
#   oapi-codegen (Go)                   v2.9.0
#   typescript (sdk/ts devDependency)   7.1.2  (see sdk/ts/package.json)
OPENAPI_GENERATOR_CLI_VERSION := 2.45.0
OAPI_CODEGEN_VERSION := v2.9.0

.PHONY: build run vet test test-go test-python test-ts contract sdk sdk-rust sdk-go-types clean

build:
	go build -o bin/newspulsed ./cmd/newspulsed

run: build
	./bin/newspulsed

vet:
	go vet ./...

# Full offline test suite: Go fixtures, Python fixture server, TS fixture
# server. No live network or real feed is touched.
test: test-go test-python test-ts

test-go:
	go test ./...

test-python:
	cd sdk/python && PYTHONPATH=src python3 -m unittest discover -s tests -v

test-ts:
	cd sdk/ts && npm test

# Contract test: Go JSON output must validate against schemas/signal.json,
# the language-neutral schema every SDK codes against.
contract:
	go test ./pkg/newspulse/ -run TestSignalJSONMatchesSchema -v

# Regenerate SDKs from the canonical contract (openapi.yaml +
# schemas/signal.json). The hand-written Python/TS SDKs in sdk/python and
# sdk/ts are the supported thin clients; generated clients land in
# sdk/generated/ for other languages (Rust shown; swap -g for java,
# csharp, ruby, ...). Requires network on first run (npx/go run fetch the
# pinned tools) and a JDK for openapi-generator.
sdk: sdk-rust sdk-go-types

sdk-rust:
	npx --yes @openapitools/openapi-generator-cli@$(OPENAPI_GENERATOR_CLI_VERSION) generate \
		-i openapi.yaml \
		-g rust \
		-o sdk/generated/rust \
		--additional-properties=packageName=newspulse-client,packageVersion=0.2.0

# Verify the OpenAPI contract still generates clean Go types. Output is a
# check artifact, not committed source: pkg/newspulse is hand-written.
sdk-go-types:
	go run github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen@$(OAPI_CODEGEN_VERSION) \
		-generate types -package newspulseapi -o /tmp/newspulse-types.gen.go openapi.yaml
	@echo "oapi-codegen $(OAPI_CODEGEN_VERSION): openapi.yaml generates clean Go types"

clean:
	rm -rf bin sdk/ts/dist sdk/ts/node_modules sdk/generated
