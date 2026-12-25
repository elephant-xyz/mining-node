// HTTPS for a name that no public authority signs: "<computer>.local". A person
// trusts our root once per device. Its key exists only while it signs the server
// certificates of the next ten years, so nobody can ever sign another one, and
// what lies on the disk can only pretend to be this one name.
import {
  createHash,
  createPrivateKey,
  generateKeyPairSync,
  randomBytes,
  sign,
  X509Certificate,
  type KeyObject,
} from "node:crypto";
import {
  mkdirSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { dirname } from "node:path";

const DAY = 86_400_000;
const YEARS = 10;
const der = (tag: number, ...parts: Uint8Array[]): Buffer => {
  const body = Buffer.concat(parts);
  const n = body.length;
  return Buffer.concat([
    Buffer.from(
      n < 128
        ? [tag, n]
        : n < 256
          ? [tag, 0x81, n]
          : [tag, 0x82, n >> 8, n & 255],
    ),
    body,
  ]);
};
const hex = (text: string) => Buffer.from(text, "hex");
const seq = (...parts: Uint8Array[]) => der(0x30, ...parts);
const TRUE = hex("0101ff");
const time = (at: number) =>
  der(
    0x17,
    Buffer.from(new Date(at).toISOString().replace(/^..|[-:T]|\.\d+/g, "")),
  );
const named = (text: string) =>
  seq(der(0x31, seq(hex("0603550403"), der(0x0c, Buffer.from(text)))));
/** `id` is the last byte of 2.5.29.x. */
const extension = (id: number, body: Uint8Array, critical = false) =>
  seq(
    Buffer.from([6, 3, 0x55, 0x1d, id]),
    ...(critical ? [TRUE] : []),
    der(4, body),
  );
const dns = (name: string) => der(0x82, Buffer.from(name));
const RSA_SHA256 = hex("300d06092a864886f70d01010b0500");

/** The server's key, the root and one certificate for each year, as PEM. */
export function createCertificates(name: string, now = Date.now()) {
  // Apple documents only RSA for a certificate that a person installs.
  const root = generateKeyPairSync("rsa", { modulusLength: 2048 });
  const server = generateKeyPairSync("ec", { namedCurve: "P-256" });
  const spki = (key: KeyObject) => key.export({ type: "spki", format: "der" });
  const id = createHash("sha1").update(spki(root.publicKey)).digest();
  // The last part tells an old one from a new one. Names end at 64 characters.
  const issuer = `Elephant miner ${name.slice(0, 40)} ${id.toString("hex", 0, 2).toUpperCase()}`;
  const issue = (
    subject: string,
    key: KeyObject,
    from: number,
    days: number,
    ...extensions: Uint8Array[]
  ) => {
    const serial = randomBytes(16);
    serial[0] = (serial[0]! & 0x3f) | 0x40; // Positive, and never shortened.
    const body = seq(
      hex("a003020102"),
      der(2, serial),
      RSA_SHA256,
      named(issuer),
      seq(time(from), time(from + days * DAY)),
      named(subject.slice(0, 64)),
      spki(key),
      der(0xa3, seq(extension(0x23, seq(der(0x80, id))), ...extensions)),
    );
    return new X509Certificate(
      seq(
        body,
        RSA_SHA256,
        der(3, Buffer.of(0), sign("sha256", body, root.privateKey)),
      ),
    ).toString();
  };
  const start = now - 2 * DAY; // A visitor's clock may be behind.
  return [
    server.privateKey.export({ type: "pkcs8", format: "pem" }) as string,
    issue(
      issuer,
      root.publicKey,
      start,
      366 * YEARS,
      extension(0x0e, der(4, id)),
      extension(0x13, seq(TRUE, hex("020100")), true),
      extension(0x0f, hex("03020106"), true),
      extension(0x1e, seq(der(0xa0, seq(dns(name)))), true),
    ),
    // Apple takes at most 825 days, so one begins every year.
    ...Array.from({ length: YEARS }, (_, year) =>
      issue(
        name,
        server.publicKey,
        start + year * 365 * DAY,
        Math.min(820, 366 * YEARS - year * 365),
        extension(0x0f, hex("03020780"), true),
        extension(0x25, seq(hex("06082b06010505070301"))),
        extension(0x11, seq(dns(name))),
      ),
    ),
  ].join("");
}

function parse(text: string, now: number) {
  const [root, ...certs] = [
    ...text.matchAll(
      /-----BEGIN CERTIFICATE-----[^]+?-----END CERTIFICATE-----/g,
    ),
  ].map(([pem]) => new X509Certificate(pem));
  // ponytail: chosen once at the start; it is good for another year at least,
  // and every update restarts us.
  const cert =
    certs.findLast((c) => Date.parse(c.validFrom) <= now) ?? certs[0];
  const key = createPrivateKey(text);
  if (!root || !cert?.checkPrivateKey(key)) throw Error("It is not complete");
  return {
    root,
    cert: cert.toString(),
    key: key.export({ type: "pkcs8", format: "pem" }),
  };
}

/** One file per name, so a computer that gets its old name back is still trusted. */
export function openCertificates(file: string, name: string, now = Date.now()) {
  let text: string | undefined;
  try {
    text = readFileSync(file, "utf8");
  } catch (e) {
    // One that is there but closed to us must stay: devices trust it.
    if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
  }
  if (text !== undefined)
    try {
      return parse(text, now);
    } catch (e) {
      console.warn(
        `${file} is broken and gets replaced. Every device has to trust the new certificate.`,
        String(e),
      );
    }
  text = createCertificates(name, now);
  mkdirSync(dirname(file), { recursive: true, mode: 0o700 });
  rmSync(file + ".new", { force: true }); // It would keep its own mode.
  writeFileSync(file + ".new", text, { mode: 0o600, flush: true });
  renameSync(file + ".new", file);
  return parse(text, now);
}
