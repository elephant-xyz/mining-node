import { deflateSync, inflateSync } from "node:zlib";

// Builds one PDF from ordered PNG pages, one image per page. The output is a
// pure function of the input bytes (no dates or random IDs), so a rerun after a
// crash writes the same file.

type Image = {
  width: number;
  height: number;
  colorSpace: string;
  bits: number;
  colors: number;
  data: Buffer;
  predictor: boolean;
  alpha?: Buffer;
  dpi?: number;
};

const LETTER_WIDTH = 612;
// Decoding limits, so an oversized page fails its merge instead of exhausting
// the node's memory. A 600 dpi 11x17 inch scan is about 67 million pixels.
const MAX_PIXELS = 80_000_000;
const MAX_RAW_BYTES = 512 * 1024 * 1024;

function chunks(png: Buffer) {
  if (png.subarray(0, 8).toString("hex") !== "89504e470d0a1a0a")
    throw new Error("Invalid PNG");
  const out: { tag: string; data: Buffer }[] = [];
  for (let i = 8; i + 12 <= png.length;) {
    const size = png.readUInt32BE(i);
    const tag = png.toString("latin1", i + 4, i + 8);
    out.push({ tag, data: png.subarray(i + 8, i + 8 + size) });
    if (tag === "IEND") break;
    i += 12 + size;
  }
  return out;
}

const channels: Record<number, number> = { 0: 1, 2: 3, 3: 1, 4: 2, 6: 4 };

function paeth(a: number, b: number, c: number) {
  const p = a + b - c;
  const pa = Math.abs(p - a);
  const pb = Math.abs(p - b);
  const pc = Math.abs(p - c);
  return pa <= pb && pa <= pc ? a : pb <= pc ? b : c;
}

// Reverses PNG row filters for one (sub)image; returns rows without filter bytes.
function unfilter(
  src: Buffer,
  offset: number,
  h: number,
  bpp: number,
  rowBytes: number,
) {
  const out = Buffer.alloc(rowBytes * h);
  for (let y = 0; y < h; y++) {
    const type = src[offset++];
    const row = y * rowBytes;
    const prev = row - rowBytes;
    for (let x = 0; x < rowBytes; x++) {
      const raw = src[offset++];
      const a = x >= bpp ? out[row + x - bpp] : 0;
      const b = y ? out[prev + x] : 0;
      const c = y && x >= bpp ? out[prev + x - bpp] : 0;
      let v;
      if (type === 0) v = raw;
      else if (type === 1) v = raw + a;
      else if (type === 2) v = raw + b;
      else if (type === 3) v = raw + ((a + b) >> 1);
      else if (type === 4) v = raw + paeth(a, b, c);
      else throw new Error("Invalid PNG filter");
      out[row + x] = v & 255;
    }
  }
  return { rows: out, next: offset };
}

// Reads sample n of a row at the given bit depth, scaled to 8 bits.
function sample(row: Buffer, start: number, n: number, bits: number) {
  if (bits === 8) return row[start + n];
  if (bits === 16) return row[start + 2 * n];
  const perByte = 8 / bits;
  const byte = row[start + Math.floor(n / perByte)];
  const shift = 8 - bits * ((n % perByte) + 1);
  return (byte >> shift) & ((1 << bits) - 1);
}

// Reads sample n of a row at its own bit depth (16-bit samples whole), for
// comparing with a tRNS color key.
function rawSample(row: Buffer, start: number, n: number, bits: number) {
  return bits === 16
    ? row.readUInt16BE(start + 2 * n)
    : sample(row, start, n, bits);
}

const ADAM7 = [
  [0, 0, 8, 8],
  [4, 0, 8, 8],
  [0, 4, 4, 8],
  [2, 0, 4, 4],
  [0, 2, 2, 4],
  [1, 0, 2, 2],
  [0, 1, 1, 2],
];

// Fully decodes a PNG to 8-bit gray or RGB plus optional 8-bit alpha.
function decode(
  width: number,
  height: number,
  bits: number,
  type: number,
  interlaced: boolean,
  raw: Buffer,
  palette?: Buffer,
  trns?: Buffer,
) {
  const ch = channels[type];
  const bpp = Math.max(1, (ch * bits) >> 3);
  const color = type === 0 || type === 4 ? 1 : 3;
  const hasAlpha = type === 4 || type === 6 || !!trns;
  // Gray and RGB tRNS name one color (16-bit per channel) that is transparent.
  const key =
    trns && (type === 0 || type === 2)
      ? Array.from({ length: color }, (_, c) => trns.readUInt16BE(2 * c))
      : undefined;
  const pixels = Buffer.alloc(width * height * color);
  const alpha = hasAlpha ? Buffer.alloc(width * height, 255) : undefined;
  const max = bits === 16 ? 255 : (1 << bits) - 1;
  const scale = (v: number) => (type === 3 ? v : Math.round((v * 255) / max));
  const passes = interlaced ? ADAM7 : [[0, 0, 1, 1]];
  let offset = 0;
  for (const [x0, y0, dx, dy] of passes) {
    const w = Math.ceil((width - x0) / dx);
    const h = Math.ceil((height - y0) / dy);
    if (w <= 0 || h <= 0) continue;
    const rowBytes = Math.ceil((w * ch * bits) / 8);
    const { rows, next } = unfilter(raw, offset, h, bpp, rowBytes);
    offset = next;
    for (let y = 0; y < h; y++) {
      for (let x = 0; x < w; x++) {
        const px = (y0 + y * dy) * width + x0 + x * dx;
        const start = y * rowBytes;
        if (type === 3) {
          const index = sample(rows, start, x, bits);
          if (3 * index + 2 >= (palette?.length ?? 0))
            throw new Error("Invalid PNG palette index");
          palette!.copy(pixels, px * 3, index * 3, index * 3 + 3);
          if (alpha && index < trns!.length) alpha[px] = trns![index];
        } else {
          for (let c = 0; c < color; c++)
            pixels[px * color + c] = scale(
              sample(rows, start, x * ch + c, bits),
            );
          if (key) {
            if (
              key.every(
                (k, c) => rawSample(rows, start, x * ch + c, bits) === k,
              )
            )
              alpha![px] = 0;
          } else if (alpha)
            alpha[px] = scale(sample(rows, start, x * ch + color, bits));
        }
      }
    }
  }
  if (offset !== raw.length) throw new Error("Invalid PNG data length");
  // Scanned pages are opaque; keep a soft mask only when some pixel is not.
  return {
    pixels,
    color,
    alpha: alpha && alpha.some((v) => v !== 255) ? alpha : undefined,
  };
}

export function readPng(png: Buffer): Image {
  let header: Buffer | undefined;
  let palette: Buffer | undefined;
  let trns: Buffer | undefined;
  let dpi: number | undefined;
  const idat: Buffer[] = [];
  for (const { tag, data } of chunks(png)) {
    if (tag === "IHDR") header = data;
    else if (tag === "PLTE") palette = data;
    else if (tag === "tRNS") trns = data;
    else if (tag === "IDAT") idat.push(data);
    else if (tag === "pHYs" && data.length === 9 && data[8] === 1) {
      const x = data.readUInt32BE(0);
      if (x && x === data.readUInt32BE(4)) dpi = x * 0.0254;
    }
  }
  if (!header || header.length !== 13 || !idat.length)
    throw new Error("Invalid PNG");
  const width = header.readUInt32BE(0);
  const height = header.readUInt32BE(4);
  const bits = header[8];
  const type = header[9];
  const interlaced = header[12] === 1;
  // tRNS is meaningless with an alpha channel; ignore a stray one.
  if (type === 4 || type === 6) trns = undefined;
  if (
    !width ||
    !height ||
    !(type in channels) ||
    ![1, 2, 4, 8, 16].includes(bits) ||
    header[10] !== 0 ||
    header[11] !== 0 ||
    header[12] > 1 ||
    (type === 3 && (!palette || bits === 16)) ||
    (!!trns && type === 0 && trns.length !== 2) ||
    (!!trns && type === 2 && trns.length !== 6) ||
    ((type === 2 || type === 4 || type === 6) && bits < 8)
  )
    throw new Error("Unsupported PNG");
  if (width * height > MAX_PIXELS) throw new Error("PNG too large");
  const compressed = Buffer.concat(idat);
  const base = { width, height, dpi };
  // Opaque, non-interlaced images embed their compressed data unchanged: PDF's
  // Flate filter with PNG predictors reads PNG scanlines directly.
  if (!interlaced && !trns && (type === 0 || type === 2 || type === 3)) {
    const colorSpace =
      type === 0
        ? "/DeviceGray"
        : type === 2
          ? "/DeviceRGB"
          : `[/Indexed /DeviceRGB ${palette!.length / 3 - 1} <${palette!.toString("hex")}>]`;
    return {
      ...base,
      colorSpace,
      bits,
      colors: type === 2 ? 3 : 1,
      data: compressed,
      predictor: true,
    };
  }
  // The exact size of the filtered scanlines, so inflating cannot run past it.
  let rawBytes = 0;
  for (const [x0, y0, dx, dy] of interlaced ? ADAM7 : [[0, 0, 1, 1]]) {
    const w = Math.ceil((width - x0) / dx);
    const h = Math.ceil((height - y0) / dy);
    if (w > 0 && h > 0)
      rawBytes += h * (1 + Math.ceil((w * channels[type] * bits) / 8));
  }
  if (rawBytes > MAX_RAW_BYTES) throw new Error("PNG too large");
  let raw: Buffer;
  try {
    raw = inflateSync(compressed, { maxOutputLength: rawBytes });
  } catch {
    throw new Error("Invalid PNG data length");
  }
  const { pixels, color, alpha } = decode(
    width,
    height,
    bits,
    type,
    interlaced,
    raw,
    palette,
    trns,
  );
  return {
    ...base,
    colorSpace: color === 1 ? "/DeviceGray" : "/DeviceRGB",
    bits: 8,
    colors: color,
    data: deflateSync(pixels),
    predictor: false,
    alpha: alpha && deflateSync(alpha),
  };
}

function pageSize(image: Image) {
  // Without a resolution, fit the page to US Letter width, keeping aspect ratio.
  const scale =
    image.dpi && image.dpi >= 50 && image.dpi <= 1200
      ? 72 / image.dpi
      : LETTER_WIDTH / image.width;
  const fmt = (n: number) => String(Math.round(n * 100) / 100);
  return [fmt(image.width * scale), fmt(image.height * scale)];
}

export function pdfFromPngs(pages: Buffer[]) {
  if (!pages.length) throw new Error("No pages to merge");
  const objects: Buffer[] = [];
  const add = (body: Buffer | string) => {
    objects.push(typeof body === "string" ? Buffer.from(body, "latin1") : body);
    return objects.length;
  };
  const stream = (dict: string, data: Buffer) =>
    Buffer.concat([
      Buffer.from(`<< ${dict} /Length ${data.length} >>\nstream\n`, "latin1"),
      data,
      Buffer.from("\nendstream", "latin1"),
    ]);
  add("<< /Type /Catalog /Pages 2 0 R >>");
  add(""); // Pages, filled in once the kids are known.
  const kids: number[] = [];
  for (const png of pages) {
    const image = readPng(png);
    let mask = "";
    if (image.alpha) {
      const id = add(
        stream(
          `/Type /XObject /Subtype /Image /Width ${image.width} /Height ${image.height} /ColorSpace /DeviceGray /BitsPerComponent 8 /Filter /FlateDecode`,
          image.alpha,
        ),
      );
      mask = ` /SMask ${id} 0 R`;
    }
    const parms = image.predictor
      ? ` /DecodeParms << /Predictor 15 /Colors ${image.colors} /BitsPerComponent ${image.bits} /Columns ${image.width} >>`
      : "";
    const img = add(
      stream(
        `/Type /XObject /Subtype /Image /Width ${image.width} /Height ${image.height} /ColorSpace ${image.colorSpace} /BitsPerComponent ${image.bits} /Filter /FlateDecode${parms}${mask}`,
        image.data,
      ),
    );
    const [w, h] = pageSize(image);
    const content = add(
      stream("", Buffer.from(`q ${w} 0 0 ${h} 0 0 cm /Im0 Do Q`, "latin1")),
    );
    kids.push(
      add(
        `<< /Type /Page /Parent 2 0 R /MediaBox [0 0 ${w} ${h}] /Resources << /XObject << /Im0 ${img} 0 R >> >> /Contents ${content} 0 R >>`,
      ),
    );
  }
  objects[1] = Buffer.from(
    `<< /Type /Pages /Kids [${kids.map((k) => `${k} 0 R`).join(" ")}] /Count ${kids.length} >>`,
    "latin1",
  );
  const parts: Buffer[] = [
    Buffer.from("%PDF-1.4\n%\xe2\xe3\xcf\xd3\n", "latin1"),
  ];
  let length = parts[0].length;
  const offsets: number[] = [];
  objects.forEach((body, i) => {
    offsets.push(length);
    const obj = Buffer.concat([
      Buffer.from(`${i + 1} 0 obj\n`, "latin1"),
      body,
      Buffer.from("\nendobj\n", "latin1"),
    ]);
    parts.push(obj);
    length += obj.length;
  });
  const xref = [
    "xref",
    `0 ${objects.length + 1}`,
    "0000000000 65535 f ",
    ...offsets.map((o) => `${String(o).padStart(10, "0")} 00000 n `),
    "trailer",
    `<< /Size ${objects.length + 1} /Root 1 0 R >>`,
    "startxref",
    String(length),
    "%%EOF",
    "",
  ].join("\n");
  parts.push(Buffer.from(xref, "latin1"));
  return Buffer.concat(parts);
}
