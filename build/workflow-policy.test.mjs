import assert from "node:assert/strict";
import fs from "node:fs";
import test from "node:test";

const directory = new URL("../.github/workflows/", import.meta.url);
const workflows = fs.readdirSync(directory).filter((name) => /\.ya?ml$/.test(name))
  .map((name) => ({ name, text: fs.readFileSync(new URL(name, directory), "utf8") }));

test("all external workflow actions are pinned to immutable commits", () => {
  assert.ok(workflows.length > 0);
  for (const { name, text } of workflows) {
    for (const match of text.matchAll(/^\s*(?:-\s*)?uses:\s+(\S+)/gm)) {
      if (match[1].startsWith("./")) continue;
      assert.match(match[1], /^[\w.-]+\/[\w./-]+@[a-f0-9]{40}$/, `${name}: mutable action ${match[1]}`);
    }
  }
});

test("workflow defaults are read-only and release credentials are not inherited", () => {
  for (const { name, text } of workflows) {
    assert.match(text, /^permissions:\r?\n  contents: read\r?$/m, `${name}: missing read-only default`);
    assert.doesNotMatch(text, /^\s*secrets:\s*inherit/m, `${name}: inherited credentials`);
    if (name !== "release.yml") {
      assert.doesNotMatch(text, /^\s+contents:\s*write/m, `${name}: unexpected write permission`);
    }
  }
});

test("workflow policy rejects error suppression and privileged PR execution", () => {
  for (const { name, text } of workflows) {
    assert.doesNotMatch(text, /^\s*pull_request_target:/m, `${name}: privileged PR trigger`);
    for (const line of text.split(/\r?\n/)) {
      if (/^\s*continue-on-error:/.test(line)) {
        assert.match(line, /^\s*continue-on-error:\s*false\s*(?:#.*)?$/, `${name}: error suppression`);
      }
      assert.doesNotMatch(line, /\|\|\s*(?:true|:)\s*(?:#.*)?$/, `${name}: ignored shell failure`);
    }
  }
});

test("release builds keep Go platform metadata readable by the updater", () => {
  for (const file of [".github/workflows/release.yml", ".goreleaser.yaml", "build/build.ps1", "build/build.sh"]) {
    const text = fs.readFileSync(new URL(`../${file}`, import.meta.url), "utf8");
    assert.doesNotMatch(text, /^\s*(?:&\s+)?upx(?:\s|:)|\bMAISTR0_REQUIRE_UPX=1\b/im,
      `${file}: compress the archive, not the executable inspected by debug/buildinfo`);
  }
});

test("local CI scripts pin the same tool versions as the CI workflow", () => {
  const ci = workflows.find(({ name }) => name === "ci.yml").text;
  const pins = [
    ["golangci-lint", /golangci-lint-action@[\s\S]*?version:\s*(v[\d.]+)/, /golangci-lint@(v[\d.]+)/],
    ["govulncheck", /govulncheck@(v[\d.]+)/, /govulncheck@(v[\d.]+)/],
    ["actionlint", /actionlint@(v[\d.]+)/, /actionlint@(v[\d.]+)/],
  ];
  for (const script of ["ci-local.sh", "ci-local.ps1"]) {
    const text = fs.readFileSync(new URL(script, import.meta.url), "utf8");
    for (const [tool, workflowPattern, scriptPattern] of pins) {
      const expected = ci.match(workflowPattern)?.[1];
      assert.ok(expected, `ci.yml: ${tool} version not found`);
      assert.equal(text.match(scriptPattern)?.[1], expected, `${script}: ${tool} version differs from ci.yml`);
    }
  }
});
