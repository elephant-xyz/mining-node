// What identifies a published record. elephant-cli keeps one record per
// identity in a county CAR, and this follows its rules (src/incremental.rs and
// src/packed.rs there), so that both always mean the same record.
import { open } from "node:fs/promises";
import AdmZip from "adm-zip";
import { Blocked } from "./mortgage-publish.ts";

type Json = Record<string, unknown>;

const isObject = (value: unknown): value is Json =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const DAG_JSON = 0x0129;

/** Reads the fields from the entities of one record. */
export function identityOf(entities: Iterable<unknown>, fields: string[]) {
  const all = [...entities].filter(isObject);
  return JSON.stringify(
    fields.map((field) => {
      const found = new Set(
        all.map((e) => e[field]).filter((v) => v !== undefined && v !== null),
      );
      if (!found.size)
        throw new Blocked(`Record without the identity field ${field}`);
      if (found.size > 1)
        throw new Blocked(`Record with several values of ${field}`);
      const [value] = found;
      if (
        typeof value === "string" ? !value.trim() : !Number.isSafeInteger(value)
      )
        throw new Blocked(`${field} is neither an integer nor a text`);
      return value;
    }),
  );
}

/** Reads the identity of the one record in a transform's output ZIP. */
export function zipIdentity(zip: Buffer, fields: string[]) {
  const files = new Map<string, AdmZip.IZipEntry>();
  for (const entry of new AdmZip(zip).getEntries()) {
    const name = entry.entryName.replaceAll("\\", "/");
    if (!entry.isDirectory && !name.split("/").some((p) => /^(\.|__)/.test(p)))
      files.set(name, entry);
  }
  // Everything may sit in one folder.
  const folders = new Set(
    [...files.keys()].map((n) => /^[^/]+\/|^/.exec(n)![0]),
  );
  const top = folders.size === 1 ? [...folders][0] : "";

  const read = (name: string): unknown => {
    const file = files.get(top + name);
    if (!file) throw new Blocked(`Output without its linked file ${name}`);
    return JSON.parse(file.getData().toString("utf8"));
  };
  const follow = (link: unknown, folder: string) => {
    const target = isObject(link) ? link["/"] : undefined;
    if (typeof target !== "string") throw new Blocked("Output with a bad link");
    // A CID names a file at the top.
    const name = /\.json$/i.test(target)
      ? folder + target.replace(/^\.\//, "")
      : target + ".json";
    return {
      value: read(name),
      folder: name.slice(0, name.lastIndexOf("/") + 1),
    };
  };

  const roots = [...files.keys()]
    .map((name) => name.slice(top.length))
    .filter((name) => name.endsWith(".json") && !name.includes("/"))
    .map((name) => read(name))
    .filter(
      (value): value is Json & { relationships: Json } =>
        isObject(value) &&
        typeof value.label === "string" &&
        value.label !== "Seed" &&
        isObject(value.relationships),
    );
  if (roots.length !== 1)
    throw new Blocked(
      `Expected one record in an output, found ${roots.length}`,
    );
  const [{ entities, relationships }] = roots;
  if (isObject(entities)) return identityOf(Object.values(entities), fields);

  // Like the CLI, look only at entities that a relationship links to.
  return identityOf(
    Object.values(relationships)
      .flat()
      .filter((link) => link !== null)
      .flatMap((link) => {
        const { value, folder } = follow(link, "");
        const { from, to } = value as Json;
        return [follow(from, folder).value, follow(to, folder).value];
      }),
    fields,
  );
}

/** Reads the identity of every record in a CAR, skipping source documents. */
export async function* carIdentities(path: string, fields: string[]) {
  const file = await open(path);
  try {
    const { size } = await file.stat();
    const read = async (at: number, length: number) => {
      const wanted = Math.min(length, size - at);
      const { buffer, bytesRead } = await file.read(
        Buffer.alloc(wanted),
        0,
        wanted,
        at,
      );
      if (bytesRead !== wanted) throw Error("CAR ends early: " + path);
      return buffer;
    };
    let first = true;
    for (let at = 0; at < size;) {
      const head = await read(at, 64);
      let pos = 0;
      const varint = () => {
        for (let value = 0, scale = 1; pos < head.length; scale *= 128) {
          const byte = head[pos++];
          value += (byte & 127) * scale;
          if (byte < 128) return value;
        }
        throw Error("CAR with a bad length: " + path);
      };
      const end = varint() + (at + pos);
      if (end > size) throw Error("CAR ends early: " + path);
      // The header comes first. A CID of version 0 is a file, never a record.
      if (!first && head[pos] === 1) {
        varint();
        const codec = varint();
        varint();
        const start = varint() + pos;
        if (codec === DAG_JSON) {
          const block = await read(at + start, end - at - start);
          const { entities } = JSON.parse(block.toString("utf8")) as Json;
          if (isObject(entities))
            yield identityOf(Object.values(entities), fields);
        }
      }
      first = false;
      at = end;
    }
  } finally {
    await file.close();
  }
}
