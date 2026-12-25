import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { X509Certificate } from "node:crypto";
import {
  chmodSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { openCertificates } from "../server/tls.ts";

const DAY = 86_400_000;
const folder = (t: TestContext) => {
  const path = mkdtempSync(join(tmpdir(), "tls-"));
  t.after(() => rmSync(path, { recursive: true }));
  return path;
};

test("one certificate trusted once is good for ten years and one name", (t) => {
  const dir = folder(t);
  const root = join(dir, "root.pem");
  const leaf = join(dir, "leaf.pem");
  const verify = (at: number, name: string) =>
    // prettier-ignore
    spawnSync("openssl", ["verify", "-x509_strict", "-attime", String(Math.floor(at / 1000)), "-CAfile", root, "-purpose", "sslserver", "-verify_hostname", name, leaf], { encoding: "utf8" });
  // As long as a computer's name can be.
  for (const name of ["mac-mini.local", "m".repeat(63) + ".local"]) {
    const file = join(dir, "tls", name + ".pem");
    const first = openCertificates(file, name);
    writeFileSync(root, first.root.toString());
    const used = new Set<string>();
    for (let day = 0; day < 3640; day += 91) {
      const now = Date.now() + day * DAY;
      const { cert } = openCertificates(file, name, now);
      const { validFrom, validTo, serialNumber } = new X509Certificate(cert);
      used.add(serialNumber);
      // Apple refuses more.
      assert.ok(Date.parse(validTo) - Date.parse(validFrom) <= 825 * DAY);
      writeFileSync(leaf, cert);
      const { status, stderr } = verify(now, name);
      assert.equal(status, 0, stderr);
    }
    assert.equal(used.size, 10);
    assert.notEqual(verify(Date.now(), "bank.example").status, 0);
  }
  const text = execFileSync("openssl", [
    "x509",
    "-in",
    root,
    "-noout",
    "-text",
  ]);
  assert.match(text.toString(), /Permitted:\s+DNS:m+\.local/);
});

test("the file holds one key and is replaced only when it is broken", (t) => {
  const file = join(folder(t), "tls/mac-mini.local.pem");
  const open = () => openCertificates(file, "mac-mini.local").root.fingerprint;
  const first = open();
  assert.equal(statSync(file).mode & 0o777, 0o600);
  assert.equal(readFileSync(file, "utf8").match(/BEGIN .*KEY/g)!.length, 1);
  assert.equal(open(), first);

  if (process.getuid!()) {
    chmodSync(file, 0);
    assert.throws(open, /EACCES/);
    chmodSync(file, 0o600);
    assert.equal(open(), first);
  }

  const warned = t.mock.method(console, "warn", () => {});
  const good = readFileSync(file, "utf8");
  writeFileSync(file, good.slice(0, 900));
  const second = open();
  assert.notEqual(second, first);
  assert.equal(open(), second);
  assert.match(warned.mock.calls[0]!.arguments[0], /trust the new certificate/);
  assert.equal(warned.mock.callCount(), 1);
  assert.deepEqual(readdirSync(join(file, "..")), ["mac-mini.local.pem"]);
});
