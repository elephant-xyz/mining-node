import { inventory } from "./inventory.ts";
import { checkInputZip } from "./seed.ts";
import { createHash, randomUUID } from "node:crypto";
import {
  link,
  lstat,
  mkdir,
  readdir,
  readFile,
  rename,
  rm,
  unlink,
  writeFile,
} from "node:fs/promises";
import { types } from "node:util";
import { crc32 } from "node:zlib";
import { dirname, join } from "node:path";

import {
  S3Client,
  paginateListObjectsV2,
  GetObjectCommand,
  PutObjectCommand,
  type S3ServiceException,
} from "@aws-sdk/client-s3";

export type Row = {
  state: string;
  county: string;
  recordDate: string;
  instrumentNumber: string;
  requestIdentifier: string;
  docType?: string | null;
  // "county" for a seed parcel (src/seed.ts); mortgage documents leave it out.
  dataGroup?: string;
  [key: string]: unknown;
};
export type Part = { name: string; bytes: Uint8Array };

export function prefix(row: Row) {
  if (row.dataGroup === "county") {
    if (
      ![
        row.state,
        row.county,
        row.requestIdentifier,
        row.instrumentNumber,
      ].every((v) => typeof v === "string" && v.trim()) ||
      /[/\\]/.test(row.state + row.county)
    )
      throw new Error("Invalid parcel identity");
    const parcel = row.instrumentNumber.replace(/[^A-Za-z0-9._-]/g, "_");
    return `property/${row.state}/${row.county}/${parcel}/`;
  }
  if (
    ![row.state, row.county, row.requestIdentifier, row.instrumentNumber].every(
      (v) => typeof v === "string" && v.trim(),
    ) ||
    /[/\\]/.test(row.state + row.county) ||
    typeof row.recordDate !== "string" ||
    (row.docType != null && typeof row.docType !== "string")
  )
    throw new Error("Invalid document identity");
  const year = /^\d{4}/.exec(row.recordDate)?.[0] ?? "unknown-year";
  const instrument = row.instrumentNumber.replace(/[^A-Za-z0-9._-]/g, "_");
  return `documents/${row.state}/${row.county}/${year}/${instrument}/`;
}

function identity({
  requestIdentifier,
  county,
  state,
  instrumentNumber,
  recordDate,
}: Row) {
  return {
    requestIdentifier,
    county,
    state,
    instrumentNumber,
    recordDate,
  };
}

function safeUrl(source: string) {
  const url = URL.parse(source);
  if (!url || !/^https?:$/.test(url.protocol))
    throw new Error("Invalid document source URL");
  // Watermark requests carry the opaque document key in the path.
  return url.origin + url.pathname.replace(/(\/api\/Watermark\/).*/i, "$1");
}

function validPng(bytes: Buffer) {
  if (bytes.subarray(0, 8).toString("hex") !== "89504e470d0a1a0a") return false;
  let image = false;
  for (let i = 8; i + 12 <= bytes.length;) {
    const size = bytes.readUInt32BE(i);
    const end = i + 8 + size;
    if (
      end + 4 > bytes.length ||
      bytes.readUInt32BE(end) !== crc32(bytes.subarray(i + 4, end))
    )
      return false;
    const tag = bytes.toString("latin1", i + 4, i + 8);
    if (
      i === 8 &&
      (tag !== "IHDR" ||
        size !== 13 ||
        !bytes.readUInt32BE(16) ||
        !bytes.readUInt32BE(20))
    )
      return false;
    if (tag === "IDAT" && size) image = true;
    if (tag === "IEND") return image && size === 0 && end + 4 === bytes.length;
    i = end + 4;
  }
  return false;
}

// What a stored item is: one PDF, PNG pages, or a county parcel's input.zip.
type Kind = "pdf" | "png" | "zip";
const contentTypes = {
  pdf: "application/pdf",
  png: "image/png",
  zip: "application/zip",
} as const;
const kindOf = (contentType: unknown): Kind =>
  contentType === "application/pdf"
    ? "pdf"
    : contentType === "application/zip"
      ? "zip"
      : "png";

function checkBytes(bytes: Buffer, kind: Kind) {
  if (kind === "zip") checkInputZip(bytes);
  else if (kind === "pdf") {
    if (
      !/^%PDF-\d\.\d/.test(bytes.toString("latin1", 0, 8)) ||
      !/%%EOF\s*$/.test(bytes.subarray(-1024).toString("latin1"))
    ) {
      throw new Error("Invalid PDF");
    }
  } else if (!validPng(bytes)) throw new Error("Invalid PNG");
}

function partName(kind: Kind, i: number) {
  return kind === "pdf"
    ? "document.pdf"
    : kind === "zip"
      ? "input.zip"
      : `page-${String(i + 1).padStart(4, "0")}.png`;
}

function digest(data: Uint8Array | string) {
  return createHash("sha256").update(data).digest("hex");
}

type Entry = { key: string; bytes: number; sha256: string };
function summary(files: Entry[], kind: Kind) {
  return {
    objectKey: files[0].key,
    contentType: contentTypes[kind],
    bytes: files.reduce((sum, file) => sum + file.bytes, 0),
    pages: files.length > 1 ? files.length : undefined,
    files,
    sha256:
      files.length === 1
        ? files[0].sha256
        : digest(files.map((f) => f.sha256).join("")),
  };
}

function parseManifest(raw: Buffer, row: Row) {
  const invalid = new Error("Invalid document manifest");
  let manifest;
  try {
    manifest = JSON.parse(raw.toString());
  } catch {
    throw invalid;
  }
  // Clerk labels can change after recording. Only stable fields identify a document.
  for (const [field, value] of Object.entries(identity(row))) {
    if (manifest?.[field] !== value)
      throw new Error("Document identity conflict in manifest");
  }
  const kind = kindOf(manifest.contentType);
  const pdf = kind === "pdf";
  // Older EC2 receipts describe the PDF at the top level.
  if (pdf && manifest.files === undefined) {
    const { objectKey: key, bytes, sha256 } = manifest;
    manifest.files = [{ key, bytes, sha256 }];
  }
  const files: Entry[] = manifest.files;
  const base = prefix(row);
  if (
    !Array.isArray(files) ||
    !files.length ||
    (kind !== "png" && files.length !== 1) ||
    files.some(
      (file, i) =>
        file?.key !== base + partName(kind, i) ||
        !Number.isSafeInteger(file.bytes) ||
        file.bytes <= 0 ||
        typeof file.sha256 !== "string" ||
        !/^[a-f0-9]{64}$/.test(file.sha256),
    ) ||
    !Number.isFinite(manifest.fetchSeconds) ||
    manifest.fetchSeconds < 0 ||
    typeof manifest.storedAt !== "string" ||
    !Number.isFinite(Date.parse(manifest.storedAt)) ||
    typeof manifest.sourceUrl !== "string" ||
    !/^https?:$/.test(URL.parse(manifest.sourceUrl)?.protocol ?? "")
  )
    throw invalid;
  const expected = summary(files, kind);
  for (const [field, value] of Object.entries(expected)) {
    if (manifest[field] !== value) throw invalid;
  }
  return expected;
}

type Config =
  | { provider: "filesystem"; root: string }
  | { provider: "s3"; bucket: string; region: string };

function s3(Bucket: string, region: string) {
  const client = new S3Client({ region });
  return {
    async *list(Prefix: string) {
      for await (const page of paginateListObjectsV2(
        { client },
        { Bucket, Prefix },
      )) {
        if (page.IsTruncated && !page.NextContinuationToken)
          throw new Error("Incomplete S3 listing");
        for (const item of page.Contents ?? []) if (item.Key) yield item.Key;
      }
    },
    async get(Key: string) {
      try {
        const result = await client.send(new GetObjectCommand({ Bucket, Key }));
        if (!result.Body) throw new Error("Missing S3 response body");
        return Buffer.from(await result.Body.transformToByteArray());
      } catch (error) {
        if ((error as Error).name === "NoSuchKey") return null;
        throw error;
      }
    },
    async write(Key: string, Body: Buffer, replace: boolean) {
      try {
        await client.send(
          new PutObjectCommand({
            Bucket,
            Key,
            Body,
            IfNoneMatch: replace ? undefined : "*",
            ChecksumSHA256: createHash("sha256").update(Body).digest("base64"),
            ContentType: Key.endsWith(".pdf")
              ? "application/pdf"
              : Key.endsWith(".png")
                ? "image/png"
                : Key.endsWith(".json")
                  ? "application/json"
                  : Key.endsWith(".zip")
                    ? "application/zip"
                    : "application/octet-stream",
          }),
        );
        return true;
      } catch (error) {
        if (
          !replace &&
          (error as S3ServiceException).$metadata?.httpStatusCode === 412
        )
          return false;
        throw error;
      }
    },
  };
}

function checkKey(key: string) {
  if (
    /[\\\p{Cc}]/u.test(key) ||
    key
      .split("/")
      .some((s) => !s || s === "." || s === ".." || s.startsWith(".archive-"))
  ) {
    throw new Error("Invalid archive key");
  }
}

function filesystem(root: string) {
  async function pathFor(key: string) {
    let path = root;
    for (const segment of key.split("/")) {
      path = join(path, segment);
      try {
        if ((await lstat(path)).isSymbolicLink())
          throw new Error("Archive key crosses a symlink");
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code === "ENOENT") break;
        throw error;
      }
    }
    return join(root, key);
  }
  async function* list(prefix: string, dir = ""): AsyncIterable<string> {
    let entries;
    try {
      entries = await readdir(join(root, dir), { withFileTypes: true });
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return;
      throw error;
    }
    for (const entry of entries) {
      if (entry.name.startsWith(".archive-")) continue;
      const key = dir + entry.name;
      if (
        entry.isDirectory() &&
        (prefix.startsWith(key + "/") || key.startsWith(prefix))
      ) {
        yield* list(prefix, key + "/");
      } else if (entry.isFile() && key.startsWith(prefix)) yield key;
    }
  }
  return {
    list,
    async get(key: string) {
      try {
        return await readFile(await pathFor(key));
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code === "ENOENT") return null;
        throw error;
      }
    },
    async verify(file: Entry) {
      const stat = await lstat(await pathFor(file.key));
      if (!stat.isFile() || stat.size !== file.bytes)
        throw new Error("Corrupt archived file");
    },
    async write(key: string, data: Buffer, replace: boolean) {
      const path = await pathFor(key);
      await mkdir(dirname(path), { recursive: true });
      // Publish only complete files. Hard linking is an atomic create-if-absent.
      const temp = join(dirname(path), ".archive-" + randomUUID());
      try {
        await writeFile(temp, data, { flag: "wx" });
        if (replace) await rename(temp, path);
        else await link(temp, path);
        return true;
      } catch (error) {
        if (!replace && (error as NodeJS.ErrnoException).code === "EEXIST")
          return false;
        throw error;
      } finally {
        await unlink(temp).catch(() => {});
      }
    },
  };
}

export function createArchive(config: Config, directory = "data/inventory") {
  const store =
    config.provider === "filesystem"
      ? filesystem(config.root)
      : s3(config.bucket, config.region);
  async function get(key: string) {
    checkKey(key);
    return store.get(key);
  }
  async function* list(prefix: string) {
    if (prefix) checkKey(prefix.replace(/\/$/, ""));
    yield* store.list(prefix);
  }
  async function put(key: string, data: Buffer, replace = false) {
    checkKey(key);
    if (
      !(await store.write(key, data, replace)) &&
      !(await store.get(key))?.equals(data)
    ) {
      throw new Error(`Archive conflict at ${key}`);
    }
  }
  async function existing(row: Row, audit: boolean, expectedHash?: string) {
    const raw = await get(prefix(row) + "index.json");
    if (!raw) return false;
    const manifest = parseManifest(raw, row);
    for (const file of manifest.files) {
      if (!audit && "verify" in store) {
        await store.verify(file);
        continue;
      }
      const bytes = await get(file.key);
      if (!bytes) throw new Error(`Missing archived file ${file.key}`);
      if (bytes.length !== file.bytes || digest(bytes) !== file.sha256)
        throw new Error(`Corrupt archived file ${file.key}`);
      checkBytes(bytes, kindOf(manifest.contentType));
    }
    if (expectedHash && manifest.sha256 !== expectedHash)
      throw new Error("Document content conflict");
    return true;
  }
  async function commit(
    row: Row,
    parts: Part[],
    sourceUrl: string,
    fetchSeconds: number,
    expectedParts = parts.length,
    generation?: number,
  ) {
    if (
      !Number.isFinite(fetchSeconds) ||
      fetchSeconds < 0 ||
      fetchSeconds > Number.MAX_SAFE_INTEGER
    )
      throw new Error("Invalid fetch duration");
    if (!parts.length || expectedParts !== parts.length)
      throw new Error("Missing parts or incorrect page count");
    const kind: Kind =
      parts.length === 1 && parts[0]?.name === "document.pdf"
        ? "pdf"
        : parts.length === 1 && parts[0]?.name === "input.zip"
          ? "zip"
          : "png";
    // A county parcel stores only its input.zip; a document never does.
    if ((kind === "zip") !== (row.dataGroup === "county"))
      throw new Error("Invalid document part or page order");
    // A single file (a PDF or an input.zip) is recorded as it is written.
    const single = kind !== "png";
    const buffers = Array.from(parts, (part, i) => {
      if (part?.name !== partName(kind, i))
        throw new Error("Invalid document part or page order");
      if (!types.isUint8Array(part.bytes))
        throw new Error("Invalid document bytes");
      const buffer = Buffer.from(part.bytes);
      checkBytes(buffer, kind);
      return buffer;
    });
    const base = prefix(row);
    const files = buffers.map((data, i) => ({
      key: base + parts[i].name,
      bytes: data.length,
      sha256: digest(data),
    }));
    const receipt = {
      ...identity(row),
      docType: row.docType ?? null,
      sourceUrl: safeUrl(sourceUrl),
      ...summary(files, kind),
      fetchSeconds: Math.round(fetchSeconds * 10) / 10,
      storedAt: new Date().toISOString(),
    };
    checkKey(base + "index.json");
    const entry =
      generation !== undefined && catalog
        ? await catalog(base, generation)
        : undefined;
    if (entry ? entry.present : await existing(row, true, receipt.sha256))
      return;
    for (const [i, file] of files.entries()) {
      // An S3 object can appear between the listing and the write.
      const write = () => store.write(file.key, buffers[i], false);
      const written =
        single && entry ? await entry.record(write) : await write();
      if (written) continue;
      if (config.provider === "s3" && single)
        throw new Error("S3 single-file conflict");
      if ((await get(file.key))?.equals(buffers[i])) continue;
      if (await existing(row, true, receipt.sha256)) return;
      await put(file.key, buffers[i], true);
    }
    const publish = () =>
      store.write(
        base + "index.json",
        Buffer.from(JSON.stringify(receipt, null, 2)),
        false,
      );
    const created =
      !single && entry ? await entry.record(publish) : await publish();
    if (entry) {
      if (!created) throw new Error("S3 receipt conflict");
      return;
    }
    if (!created && !(await existing(row, true, receipt.sha256)))
      throw new Error("Missing receipt after concurrent write");
  }
  const writes = new Map<string, Promise<void>>();
  async function save(...args: Parameters<typeof commit>) {
    // Downloads overlap, but the inventory has a single writer per county.
    const key = args[0].county;
    const pending = writes.get(key);
    const write = (pending ?? Promise.resolve()).then(
      () => commit(...args),
      () => commit(...args),
    );
    writes.set(key, write);
    try {
      await write;
    } finally {
      if (writes.get(key) === write) writes.delete(key);
    }
  }
  const catalog =
    config.provider === "s3"
      ? inventory(directory, config.bucket, list)
      : undefined;
  async function present(row: Row, generation: number) {
    if (!catalog) return existing(row, false);
    const base = prefix(row);
    checkKey(base + "index.json");
    return (await catalog(base, generation)).present;
  }
  return {
    get,
    put,
    list,
    present,
    audit: (row: Row) => existing(row, true),
    save,
  };
}

// Partial pages stay private to the assigned node. Only archive.save publishes them.
export function pageCheckpoint(root: string, row: Row, generation: number) {
  const dir = join(root, digest(JSON.stringify([generation, identity(row)])));
  return {
    async page(name: string, path: string, download: () => Promise<Buffer>) {
      if (!/^page-\d{4,}\.png$/.test(name) || !/^\/[^?#]+$/.test(path))
        throw Error("Invalid page identity");
      const file = join(dir, digest(JSON.stringify([name, path])));
      const cached = await readFile(file).catch(
        (err: NodeJS.ErrnoException) => {
          if (err.code !== "ENOENT") throw err;
        },
      );
      if (cached && validPng(cached)) return cached;
      const data = await download();
      checkBytes(data, "png");
      await mkdir(dir, { mode: 0o700, recursive: true });
      const tmp = join(dir, randomUUID());
      await writeFile(tmp, data, { mode: 0o600, flag: "wx", flush: true });
      await rename(tmp, file);
      return data;
    },
    complete: () =>
      rm(dir, { recursive: true, force: true }).catch(() =>
        console.warn("Could not remove completed pages", row.county),
      ),
  };
}
