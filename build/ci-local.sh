#!/usr/bin/env sh
# Runs the same gates as the CI workflow (.github/workflows/ci.yml) for this
# host, so a failure is found before pushing. Requires an LF checkout, Go,
# Node.js, and npm. On Windows use build/ci-local.ps1 instead.
#
# Usage: ./build/ci-local.sh [--offline]
#   --offline  skip the gates that need the network (npm ci, npm audit,
#              govulncheck) and the tools fetched with "go run".
set -eu
cd "$(dirname "$0")/.."

offline=false
for arg in "$@"; do
	case "$arg" in
	--offline) offline=true ;;
	*)
		echo "unknown argument: $arg" >&2
		exit 2
		;;
	esac
done

step() { printf '\n==> %s\n' "$1"; }

# CI requires generated files to match what is committed. Before a commit the
# equivalent question is whether regenerating changes anything, so compare the
# state of the generated directory around the generator.
generated_state() {
	git diff -- "$1"
	git ls-files --others --exclude-standard -- "$1" | while IFS= read -r file; do
		printf '%s %s\n' "$file" "$(git hash-object -- "$file")"
	done
}

assert_regenerated() {
	if [ "$(generated_state "$1")" != "$2" ]; then
		echo "generated files under $1 were out of date and have been regenerated; review and commit them" >&2
		exit 1
	fi
	pending="$(git status --short -- "$1")"
	if [ -n "$pending" ]; then
		printf 'Note: CI needs these generated files committed:\n%s\n' "$pending"
	fi
}

step "Go formatting"
unformatted="$(git ls-files -z '*.go' | xargs -0 gofmt -l)"
if [ -n "$unformatted" ]; then
	printf 'Run gofmt on:\n%s\n' "$unformatted"
	exit 1
fi

step "Documentation links"
python3 scripts/check_doc_links.py

step "Generated contracts"
before="$(generated_state contracts/fixtures)"
go generate ./contracts ./internal/scheduler
assert_regenerated contracts/fixtures "$before"

step "Dashboard bundle and tests"
if [ "$offline" = false ]; then
	npm --prefix web ci
fi
before="$(generated_state web/static)"
npm --prefix web run build
assert_regenerated web/static "$before"
node --test web/app_test.js
node --test build/benchmark-gate.test.mjs build/workflow-policy.test.mjs

step "Build and vet"
go build ./...
go vet ./...

step "Fast tests"
go test -short -count=1 -timeout=120s ./...
go test -short -shuffle=on -count=1 -timeout=120s ./...

if [ "$offline" = true ]; then
	printf '\nSkipped (offline): npm audit, golangci-lint, govulncheck, actionlint.\n'
	exit 0
fi

step "Frontend dependency audit"
npm --prefix web audit --audit-level=high

step "Static analysis"
go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0 run --timeout=5m

step "Go vulnerability scan"
go run golang.org/x/vuln/cmd/govulncheck@v1.9.0 ./...

step "Workflow syntax"
go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.10 -shellcheck= -pyflakes=

printf '\nAll local CI gates passed.\n'
