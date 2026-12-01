# Runs the same gates as the CI workflow (.github/workflows/ci.yml) from a
# Windows checkout, so a failure is found before pushing.
#
# CI lints and tests on Linux and macOS as well. Code behind Unix build tags is
# invisible to a Windows-only run, so this script lints for all three operating
# systems and, with -Wsl, also builds, vets, and tests inside WSL.
#
# Usage:
#   .\build\ci-local.ps1            # every gate that can run on Windows
#   .\build\ci-local.ps1 -Wsl       # also build, vet, and test on Linux in WSL
#   .\build\ci-local.ps1 -Wsl -WslGoPath '~/sdk/go1.27.4/bin'
#   .\build\ci-local.ps1 -Offline   # skip gates that need the network
param(
	[switch]$Wsl,
	# Directory holding the Linux go binary, when it is not on the WSL login PATH.
	[string]$WslGoPath = "",
	[switch]$Offline
)
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

function Step([string]$Name) { Write-Host "`n==> $Name" }

function Invoke-Native([string]$Command, [string[]]$Arguments) {
	& $Command @Arguments
	if ($LASTEXITCODE -ne 0) {
		throw "$Command $($Arguments -join ' ') failed with exit code $LASTEXITCODE"
	}
}

# CI requires generated files to match what is committed. Before a commit the
# equivalent question is whether regenerating changes anything, so compare the
# state of the generated directory around the generator.
function Get-GeneratedState([string]$Path) {
	$state = @(& git diff -- $Path)
	foreach ($file in @(& git ls-files --others --exclude-standard -- $Path)) {
		$state += "$file $(& git hash-object -- $file)"
	}
	return $state -join "`n"
}

function Assert-Regenerated([string]$Path, [string]$Before) {
	if ((Get-GeneratedState $Path) -ne $Before) {
		throw "generated files under $Path were out of date and have been regenerated; review and commit them"
	}
	$pending = @(& git status --short -- $Path)
	if ($pending) {
		Write-Host "Note: CI needs these generated files committed:`n$($pending -join "`n")"
	}
}

Step "Go formatting"
# A checkout with core.autocrlf has CRLF working files that gofmt would report.
# Check LF copies, which is what CI and the repository contain.
$staging = Join-Path ([IO.Path]::GetTempPath()) ("maistr0-gofmt-" + [Guid]::NewGuid().ToString("N"))
try {
	$files = @(& git ls-files "*.go") + @(& git ls-files --others --exclude-standard -- "*.go")
	foreach ($file in $files) {
		if (-not (Test-Path -LiteralPath $file)) { continue }
		$copy = Join-Path $staging $file
		New-Item -ItemType Directory -Force -Path (Split-Path -Parent $copy) | Out-Null
		[IO.File]::WriteAllText($copy, [IO.File]::ReadAllText((Join-Path $root $file)).Replace("`r`n", "`n"))
	}
	$unformatted = & gofmt -l $staging
	if ($LASTEXITCODE -ne 0) { throw "gofmt failed" }
	if ($unformatted) {
		$relative = $unformatted | ForEach-Object { $_.Substring($staging.Length + 1) }
		throw "Run gofmt on:`n$($relative -join "`n")"
	}
} finally {
	if (Test-Path -LiteralPath $staging) { Remove-Item -Recurse -Force -LiteralPath $staging }
}

Step "Documentation links"
Invoke-Native python @("scripts/check_doc_links.py")

Step "Generated contracts"
$before = Get-GeneratedState "contracts/fixtures"
Invoke-Native go @("generate", "./contracts", "./internal/scheduler")
Assert-Regenerated "contracts/fixtures" $before

Step "Dashboard bundle and tests"
if (-not $Offline) { Invoke-Native npm @("--prefix", "web", "ci") }
$before = Get-GeneratedState "web/static"
Invoke-Native npm @("--prefix", "web", "run", "build")
Assert-Regenerated "web/static" $before
Invoke-Native node @("--test", "web/app_test.js")
Invoke-Native node @("--test", "build/benchmark-gate.test.mjs", "build/workflow-policy.test.mjs")

Step "Build and vet (windows)"
Invoke-Native go @("build", "./...")
Invoke-Native go @("vet", "./...")

Step "Vet (linux, darwin)"
$previousGOOS = $env:GOOS
try {
	foreach ($os in "linux", "darwin") {
		$env:GOOS = $os
		Invoke-Native go @("vet", "./...")
	}
} finally {
	$env:GOOS = $previousGOOS
}

Step "Fast tests (windows)"
Invoke-Native go @("test", "-short", "-count=1", "-timeout=120s", "./...")
Invoke-Native go @("test", "-short", "-shuffle=on", "-count=1", "-timeout=120s", "./...")

if ($Wsl) {
	Step "Build, vet, and fast tests (linux, WSL)"
	if (-not (Get-Command wsl.exe -ErrorAction SilentlyContinue)) {
		throw "-Wsl was requested but wsl.exe is not installed"
	}
	# go.mod selects the toolchain; WSL needs a Go new enough to download it.
	# The path is passed with a prefix because PowerShell rewrites a native
	# argument that starts with "~" to the Windows home directory.
	$linux = 'go_path="${2#path=}"; case "$go_path" in "~/"*) go_path="$HOME/${go_path#"~/"}" ;; esac; ' +
		'if [ -n "$go_path" ]; then PATH="$go_path:$PATH"; fi; ' +
		'cd "$(wslpath -a "$1")" && go version && go build ./... && go vet ./... && ' +
		'go test -short -count=1 -timeout=120s ./...'
	Invoke-Native wsl.exe @("-e", "bash", "-lc", $linux, "ci-local", $root, "path=$WslGoPath")
}

if ($Offline) {
	Write-Host "`nSkipped (offline): npm audit, golangci-lint, govulncheck, actionlint."
	exit 0
}

Step "Frontend dependency audit"
Invoke-Native npm @("--prefix", "web", "audit", "--audit-level=high")

Step "Static analysis (linux, windows, darwin)"
# The linter is built for this host once; GOOS then selects the files it reads.
$tools = Join-Path ([IO.Path]::GetTempPath()) "maistr0-ci-tools"
$previousGOBIN = $env:GOBIN
try {
	$env:GOBIN = $tools
	Invoke-Native go @("install", "github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0")
} finally {
	$env:GOBIN = $previousGOBIN
}
try {
	foreach ($os in "linux", "windows", "darwin") {
		$env:GOOS = $os
		Invoke-Native (Join-Path $tools "golangci-lint.exe") @("run", "--timeout=5m")
	}
} finally {
	$env:GOOS = $previousGOOS
}

Step "Go vulnerability scan"
Invoke-Native go @("run", "golang.org/x/vuln/cmd/govulncheck@v1.9.0", "./...")

Step "Workflow syntax"
Invoke-Native go @("run", "github.com/rhysd/actionlint/cmd/actionlint@v1.7.10", "-shellcheck=", "-pyflakes=")

Write-Host "`nAll local CI gates passed."
