// Rule-based mortgage field parser: OCR boxes -> reading-order text -> loan fields.
// No model calls. One parser for every OCR engine and county; the rules describe document
// wording (Fannie Mae/Freddie Mac uniform instruments, state-agency and commercial deeds of
// trust, home-equity liens), not a particular source.

// [text, left, top, height, width, confidence?], fractions of the page, top-left origin.
export type OcrItem = [string, number, number, number, number, number?];

export type Program = "FHA" | "VA" | "USDA" | "GSE";
export type Fields = {
  borrowers: string[] | null;
  lender: string | null;
  loan_amount: number | null;
  note_date: string | null;
  maturity_date: string | null;
  term_months: number | null;
  mers_min: string | null;
  program: Program | null;
  prepayment_penalty: boolean | null;
  parcel_id: string | null;
  trustee_name: string | null;
  property_address: string | null;
  legal_description: string | null;
  condominium_rider: boolean | null;
  pud_rider: boolean | null;
  interest_rate_type: "Fixed" | "Adjustable" | null;
  loan_purpose: "Purchase" | "Refinance" | null;
  lien_priority: "FirstLien" | "SecondLien" | null;
  occupancy: "SecondHome" | null;
};
export const fieldNames = [
  "borrowers",
  "lender",
  "loan_amount",
  "note_date",
  "maturity_date",
  "term_months",
  "mers_min",
  "program",
  "prepayment_penalty",
  "parcel_id",
  "trustee_name",
  "property_address",
  "legal_description",
  "condominium_rider",
  "pud_rider",
  "interest_rate_type",
  "loan_purpose",
  "lien_priority",
  "occupancy",
] as const;

const MONTHS = [
  "JANUARY",
  "FEBRUARY",
  "MARCH",
  "APRIL",
  "MAY",
  "JUNE",
  "JULY",
  "AUGUST",
  "SEPTEMBER",
  "OCTOBER",
  "NOVEMBER",
  "DECEMBER",
];
const DATE = String.raw`([A-Za-z]{3,10}\.?\s*\d{1,2}\s*[,.]?\s*\d{4})`;
const WATERMARKS = ["UNCERTIFIED", "UNOFFICIAL", "COPY"];
const KEEP = new Set([
  "LLC",
  "INC",
  "CORP",
  "CO",
  "OF",
  "IN",
  "ED",
  "AL",
  "TIFFANY",
]);

// Group boxes into rows by vertical centre (anchored on the row mean), then read left to right.
export function orderPage(items: readonly OcrItem[]): string {
  if (!items.length) return "";
  const heights = items.map((i) => i[3]).sort((a, b) => a - b);
  const tol = heights[Math.floor(heights.length / 2)] * 0.45;
  const centre = (i: OcrItem) => i[2] + i[3] / 2;
  const rows: { yc: number; items: OcrItem[] }[] = [];
  for (const it of [...items].sort((a, b) => centre(a) - centre(b))) {
    const yc = centre(it);
    const last = rows.at(-1);
    if (last && Math.abs(yc - last.yc) <= tol) {
      last.items.push(it);
      last.yc =
        last.items.reduce((s, i) => s + centre(i), 0) / last.items.length;
    } else rows.push({ yc, items: [it] });
  }
  return rows
    .map((r) =>
      [...r.items]
        .sort((a, b) => a[1] - b[1])
        .map((i) => i[0])
        .join(" "),
    )
    .join("\n");
}

export function luhn(digits: string): boolean {
  let total = 0;
  [...digits].reverse().forEach((c, k) => {
    let d = Number(c);
    if (k % 2) {
      d *= 2;
      if (d > 9) d -= 9;
    }
    total += d;
  });
  return total % 10 === 0;
}

// difflib.SequenceMatcher(None, a, b).ratio() (Ratcliff/Obershelp), for short strings.
export function similarity(a: string, b: string): number {
  const matches = (
    alo: number,
    ahi: number,
    blo: number,
    bhi: number,
  ): number => {
    let best = 0;
    let bi = alo;
    let bj = blo;
    for (let i = alo; i < ahi; i++)
      for (let j = blo; j < bhi; j++) {
        let k = 0;
        while (i + k < ahi && j + k < bhi && a[i + k] === b[j + k]) k++;
        if (k > best) [best, bi, bj] = [k, i, j];
      }
    if (!best) return 0;
    return (
      best + matches(alo, bi, blo, bj) + matches(bi + best, ahi, bj + best, bhi)
    );
  };
  const total = a.length + b.length;
  return total ? (2 * matches(0, a.length, 0, b.length)) / total : 1;
}

export function parseDate(s: string): string | null {
  const m = /^([A-Za-z]{3,10})\.?\s*(\d{1,2})\s*[,.]?\s*(\d{4})/.exec(s.trim());
  if (!m) return null;
  const word = m[1].toUpperCase();
  // difflib.get_close_matches(word, MONTHS, n=1, cutoff=0.6): best score, ties to the larger name.
  let month = -1;
  let score = 0.6;
  for (const [i, name] of MONTHS.entries()) {
    const r = similarity(word, name);
    if (r > score || (r === score && (month < 0 || name > MONTHS[month])))
      [month, score] = [i, r];
  }
  const [day, year] = [Number(m[2]), Number(m[3])];
  // An OCR slip such as "August 73" is not a date.
  if (month < 0 || day < 1 || day > 31 || year < 1900 || year > 2100)
    return null;
  const pad = (n: number, w: number) => String(n).padStart(w, "0");
  return `${pad(year, 4)}-${pad(month + 1, 2)}-${pad(day, 2)}`;
}

export function termFromDates(
  note: string | null,
  maturity: string | null,
): number | null {
  if (!note || !maturity) return null;
  const [y1, m1] = note.split("-").map(Number);
  const [y2, m2] = maturity.split("-").map(Number);
  let months = (y2 - y1) * 12 + (m2 - m1);
  const rem = ((months % 12) + 12) % 12;
  months += rem <= 2 ? -rem : rem >= 10 ? 12 - rem : 0;
  return months > 0 ? months : null;
}

const deaccent = (s: string) => s.normalize("NFKD").replace(/\p{M}/gu, "");

function stripWatermark(s: string): string {
  return s
    .split(/\s+/)
    .filter(Boolean)
    .filter((tok) => {
      const t = tok.toUpperCase().replace(/[^A-Z]/g, "");
      const frag =
        t.length >= 2 &&
        WATERMARKS.some((w) => w.includes(t) || similarity(t, w) >= 0.75);
      return !(frag && !KEEP.has(t));
    })
    .join(" ");
}

export function cleanName(s: string): string {
  return deaccent(s)
    .toUpperCase()
    .replace(/\bL\.?\s?L\.?\s?C\b\.?/g, "LLC")
    .replace(/[^A-Z0-9&' ]/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

// Vesting, marital and capacity words that are not part of a name.
const VESTING = [
  String.raw`AS (HIS|HER|THEIR) SOLE AND SEPARATE PROPERTY`,
  String.raw`(HIS|HER) SOLE AND SEPARATE PROPERTY`,
  String.raw`AS (JOINT TENANTS|TENANTS IN COMMON|COMMUNITY PROPERTY)\b.*`,
  String.raw`JOINT TENANTS\b.*`,
  String.raw`\bALSO KNOWN AS\b.*?(?=\bAND\b|$)`,
  String.raw`\bA ?K ?A\b.*?(?=\bAND\b|$)`,
  String.raw`\bAS TRUSTEES? OF\b.*`,
  String.raw`\b(BOTH|ALL) (UN)?MARRIED\b`,
  String.raw`\bAN? (UN)?MARRIED (MAN|WOMAN|PERSON|COUPLE)\b`,
  String.raw`\bAN? (SINGLE|SINGL) (MAN|WOMAN|PERSON)\b`,
  String.raw`\b(UN)?MARRIED\b`,
  String.raw`\bSINGLE (MAN|WOMAN|PERSON)\b`,
  String.raw`\b(WIFE AND HUSBAND|HUSBAND AND WIFE)\b`,
  String.raw`\b(HUSBAND|WIFE|SPOUSES?)\b`,
  String.raw`\bAN? (TEXAS|FLORIDA|ARIZONA|NORTH CAROLINA|DELAWARE) (LIMITED LIABILITY COMPANY|CORPORATION)\b.*`,
].map((v) => new RegExp(v.replaceAll(" ", "[ \\t]+"), "g"));

export function splitNames(raw: string, onePerLine = false): string[] | null {
  let s = deaccent(
    raw.split("\n").map(stripWatermark).join("\n"),
  ).toUpperCase();
  if (!onePerLine) s = s.replaceAll("\n", " "); // a name wrapped onto the next line stays one name
  s = s.replace(/^\W*(\(A\)\s*)?\W*BORROWER\W{0,3}\s*(IS|A|I|1S|LS)?\s+/, ""); // garbled label left over
  for (const v of VESTING) s = s.replace(v, " ");
  s = s.replace(/,\s*(JR|SR|II|III|IV)\b\.?/g, " $1"); // keep a suffix with its name
  const parts = s
    .split(/\s+AND\s+|,|;|\n/)
    .map((p) => cleanName(p).replace(/^AND\s+/, ""))
    .filter(
      (p) =>
        p &&
        p.length > 2 &&
        !["A", "AN", "THE"].includes(p) &&
        !/RESID|ADDRESS|AGREEMENT|INSTRUMENT|SUBMITTER|\d/.test(p), // boilerplate, not a name
    );
  return parts.length ? parts : null;
}

function tidyLender(value: string): string | null {
  let v = stripWatermark(value).split(
    /(?:^|[\s.]+)Lender\s*is\s*an?\b|\s+Lender'?s address|\.\s+Lender\b|,\s+an?\s+(?=[A-Za-z])|\s+as\s+(?:beneficiary|lender|mortgagee)\b/i,
  )[0];
  v = v
    .replace(/^[ .,;:]+|[ .,;:]+$/g, "")
    .replace(/,\s*In$/, ", Inc") // OCR dropped the c of "Inc."
    .replace(/,?\s+(?:L\.?\s?L\.?\s?C|LIC|L1C|LL[C(]?)\.?$/i, ", LLC"); // LIC / LL / LL( misreads
  if (!v || /^an?\s|organized and existing/i.test(v)) return null;
  return v.replace(/[^A-Za-z]/g, "").length >= 5 ? v : null; // a few stray letters are not a lender
}

// A figure like 150,228.00 / 150.228.00 / 1,443, 750.00 / 325,000. / 513,739.0. Thousands
// may use "," or "." (OCR swaps them); only a final two-digit group counts as cents.
const MONEY = String.raw`(\d{1,3}(?:\s?[.,]\s?\d{3})+|\d{4,9})(?:\s?[.,]\s?(\d{1,2}))?(?!\d)`;
function amountOf(whole: string, decimals: string | undefined): number | null {
  const value = Number(
    whole.replace(/\D/g, "") + "." + (decimals?.length === 2 ? decimals : "00"),
  );
  return value >= 1000 ? value : null; // a loan amount, never a fee or a misread cents figure
}

export function extract(input: string): Fields {
  const text = deaccent(input);
  const flat = text.replace(/\s+/g, " ");

  // MERS MIN: 18 digits passing Luhn, next to a MIN label or starting with 1 (MERS org ids do).
  const mins: { label: boolean; at: number; digits: string }[] = [];
  for (const m of flat.matchAll(/(?<![\d-])(\d[\d\- ]{16,26}\d)(?!\d)/g)) {
    const digits = m[1].replace(/\D/g, "");
    if (digits.length !== 18 || !luhn(digits)) continue;
    const label = /MIN\b[^0-9]{0,30}$/.test(
      flat.slice(Math.max(0, m.index - 40), m.index),
    );
    if (label || digits.startsWith("1"))
      mins.push({ label, at: m.index, digits });
  }
  mins.sort((x, y) => Number(y.label) - Number(x.label) || x.at - y.at);
  const mers_min = mins[0]?.digits ?? null;

  // Loan amount: "(U.S. $216,997.00)", tolerant to a stray character and 0-1 decimals,
  // never the "15 U.S.C. § 7001" citation.
  let loan_amount: number | null = null;
  const us = new RegExp(
    String.raw`U\.?\s?S\.?(?!\.?\s?C\b)[^\d$]{0,4}[$S]\s*` + MONEY, // OCR may read "$" as "S"
  ).exec(flat);
  if (us) loan_amount = amountOf(us[1], us[2]);
  if (loan_amount === null) {
    // Label lost: the first $NNN,NNN inside the "Note" definition only.
    const n = /promissory note|"Note" means/i.exec(flat);
    if (n) {
      const window = flat
        .slice(n.index, n.index + 900)
        .split(/later than|"Riders"/i)[0];
      const m = new RegExp(String.raw`\$\s?` + MONEY).exec(window);
      if (m) loan_amount = amountOf(m[1], m[2]);
    }
  }
  if (loan_amount === null) {
    // Other instruments name the principal in their own words: credit lines, reverse
    // mortgages, commercial and agency loans. Recording fees and taxes never use these phrases.
    const m = new RegExp(
      String.raw`(?:principal (?:amount|sum|balance)|Note Amount|in the (?:sum|amount) of|credit limit|Maximum Principal Balance|Maximum Credit)[^$]{0,140}?\$\s?` +
        MONEY,
      "i",
    ).exec(flat);
    if (m) loan_amount = amountOf(m[1], m[2]);
  }

  // Dates
  const noteMatch =
    new RegExp(String.raw`promissory note dated\s+` + DATE, "i").exec(flat) ??
    new RegExp(String.raw`\bnote,?\s+dated\s+` + DATE, "i").exec(flat) ??
    new RegExp(String.raw`which is dated\s+` + DATE, "i").exec(flat) ??
    new RegExp(String.raw`is dated as of\s+` + DATE, "i").exec(flat) ??
    new RegExp(
      String.raw`(?:Note|Agreement)\b[^.]{0,60}?\bdated\s+` + DATE,
      "i",
    ).exec(flat);
  const note_date = noteMatch ? parseDate(noteMatch[1]) : null;
  const maturityMatch =
    new RegExp(String.raw`later than\s+` + DATE, "i").exec(flat) ??
    new RegExp(
      String.raw`\blater\b[^.]{0,30}?than\W[^.]{0,15}?` + DATE,
      "i",
    ).exec(flat) ??
    // Credit lines, balloon and commercial notes state the maturity date directly.
    new RegExp(
      String.raw`(?:maturity date (?:of|is|shall be)?|matures? on|due (?:and payable )?(?:upon|on))\s*,?\s*` +
        DATE,
      "i",
    ).exec(flat);
  const maturity_date = maturityMatch ? parseDate(maturityMatch[1]) : null;

  // Borrower(s)
  let raw: string | null = null;
  let onePerLine = false;
  let m: RegExpExecArray | null =
    /(?:\(A\)\s*\W{0,2}Borrower\W{0,3}|Borrower[»"”'’])\s*(?:is|a|i|1s|ls)\s+(.+?)(?:,?\s*curren\w*\s+resid|\.?\s*Borrower is the|\n\s*Borrower is)/is.exec(
      text,
    );
  if (m && m[1].length < 300) raw = m[1];
  if (raw === null) {
    m =
      /(?<![A-Za-z])by[\W_]*\s*(.+?)\s*(?:[\W_]*[[I]?NOTE:|\(individually and collectively)/is.exec(
        text,
      );
    if (m && m[1].length < 200)
      [raw, onePerLine] = [m[1].replaceAll("_", " "), true];
  }
  if (raw === null) {
    m =
      /given by\s+(.+?),\s+(?:an?)\s.{0,200}?as (?:trustor|grantor|mortgagor)/i.exec(
        flat,
      );
    if (m) raw = m[1];
  }
  if (raw === null) {
    m =
      /\bbetween\s+(.+?)\s*\(referred to below as "?(?:Owner|Borrower|Grantor)"?\)/i.exec(
        flat,
      );
    if (m) raw = m[1].replace(/,\s*whose address is.*?(?=\s+and\s+|$)/gi, "");
  }
  if (raw === null) {
    // Label lost under a watermark: the first line of the Parties section.
    m = /\bParties\b[^\n]*\n\W*(?:\(A\)\s*)?([^\n]+)/.exec(text);
    if (m) raw = m[1];
  }
  const borrowers = raw === null ? null : splitNames(raw, onePerLine);

  // Lender
  let lender: string | null = null;
  for (const l of text.matchAll(
    /(?:\(B\)\s*\W{0,2}Lender\W{0,3}\w?|Lender[»"”'’]\w?)\s*is\s+([^\n]+)/gi,
  )) {
    lender = tidyLender(l[1]);
    if (lender && !/^the\s/i.test(lender)) break;
    lender = null;
  }
  if (lender === null) {
    m = /for the benefit of\s+(.+?),\s+an?\s/i.exec(flat);
    if (m && m[1].length < 120) lender = tidyLender(m[1]);
  }
  if (lender === null) {
    m =
      /\band\s+([A-Z][A-Za-z0-9 .,&'-]{2,80}?),\s+whose address is[^()]{0,200}\(referred to below as "?Lender"?\)/.exec(
        flat,
      );
    if (m) lender = tidyLender(m[1]);
  }
  if (lender === null) {
    // Label lost: the company line printed just above the lender's own street address.
    const a = /Lender'?s address is\s+(\d+\s+[A-Za-z0-9 .]{6,40})/i.exec(flat);
    if (a) {
      const key = a[1]
        .toUpperCase()
        .replace(/[^A-Z0-9]/g, "")
        .slice(0, 14);
      const lines = text.split("\n");
      for (let k = 1; k < lines.length; k++) {
        if (
          !lines[k]
            .toUpperCase()
            .replace(/[^A-Z0-9]/g, "")
            .startsWith(key)
        )
          continue;
        const prev = lines[k - 1].trim();
        if (
          /\b(LLC|L\.L\.C|Inc|Corp|Corporation|Company|Bank|N\.A|Mortgage|Lending|Funding|Credit Union|Loans?|Financial|Group)\b/i.test(
            prev,
          )
        ) {
          lender = tidyLender(prev);
          break;
        }
      }
    }
  }

  // Program: FHA / VA / USDA markers beat the GSE uniform-instrument footer.
  const program: Program | null =
    /FHA Case|Modified for FHA|HUD Handbook/i.test(flat)
      ? "FHA"
      : /VA Case|Modified for VA|Veterans Affairs|VA Guaranteed|\b\d{2}-\d{2}-\d-\d{6,8}\b/i.test(
            flat,
          )
        ? "VA"
        : /Rural Housing|Rural Development|USDA/i.test(flat)
          ? "USDA"
          : /Fannie\s*Mae\s*\/\s*Freddie\s*Mac|UNIFORM INSTRUMENT/i.test(flat)
            ? "GSE"
            : null;

  // Prepayment: a named rider, else the program rule (FHA/VA/USDA/GSE instruments have none).
  const prepayment_penalty =
    /Prepayment\s+(Fee\s+|Penalty\s+)?Rider|Prepayment\s+(Fee|Penalty)\b[^.]{0,60}?\bRider/i.test(
      flat,
    )
      ? true
      : program
        ? false
        : null;

  return {
    borrowers,
    lender,
    loan_amount,
    note_date,
    maturity_date,
    term_months: termFromDates(note_date, maturity_date),
    mers_min,
    program,
    prepayment_penalty,
    parcel_id: parcelId(text),
    ...instrumentFacts(text),
  };
}

// Parcel (tax account) number as printed on the instrument: next to the property address
// ("APN #:", "Parcel ID Number:", "Tax/Parcel ID Number:") or in the header ("PIN:", which on
// these forms is the Parcel Identification Number). Specific labels win over "PIN".
// ---------- facts the instrument states about itself ----------

// A rider is ticked only when a tick mark directly precedes its name in the riders list;
// an empty box means not ticked; anything else is unknown.
export function riderTicked(flat: string, name: string): boolean | null {
  const list = /"?Riders"?\s*means/i.exec(flat);
  if (!list) return null;
  const window = flat.slice(list.index, list.index + 900);
  // The mark is a whole bracketed box ("[ ]", "[X]") or up to 4 characters ("☒", "X").
  const m = new RegExp(
    String.raw`(\[\s*[^\]\s]?\s*\]|\S{0,4})\s*` + name,
    "i",
  ).exec(window);
  if (!m) return null;
  const mark = m[1];
  if (/^\[?[xX×☒✓✔]\]?$/.test(mark)) return true;
  if (/^(?:\[\s*[\]J]?|☐|□|口|•|_|O|0|\(\)|\[\])$/.test(mark) || mark === "")
    return mark === "" ? null : false;
  return null;
}

function tidyPhrase(v: string, max: number): string | null {
  const t = v
    .replace(/\[(?:Street|City|Zip Code|State|County)\]/gi, " ")
    .replace(/\s+/g, " ")
    .replace(/^[\s:,.]+|[\s:,(]+$/g, "")
    .trim();
  return t.length >= 6 ? t.slice(0, max) : null;
}

export function instrumentFacts(text: string) {
  const flat = text.replace(/\s+/g, " ");
  // Trustee of a deed of trust: '(C) "Trustee" is NAME.' or '... to NAME, as trustee'.
  let trustee_name: string | null = null;
  const t =
    /"?Trustee"?\s+is\s+(.+?)(?:\.\s+Trustee'?s address|,?\s+whose address|\.\s+The term|\s+Trustee'?s address|\.\s*\(D\))/i.exec(
      flat,
    ) ??
    /\bto\s+([A-Z][A-Za-z0-9 .,&'-]{3,80}?),\s+(?:as\s+)?trustee\b/.exec(flat);
  if (t) trustee_name = tidyPhrase(t[1], 120);
  // "which currently has the address of 1 Main St [Street] City [City], Texas 75001 [Zip Code]"
  let property_address: string | null = null;
  const a =
    /which currently has the address of\s+(.+?)(?:\(\s*"?Property Address"?\s*\)|TO HAVE AND TO HOLD|Borrower covenants|$)/i.exec(
      flat,
    );
  if (a) property_address = tidyPhrase(a[1].slice(0, 200), 200);
  // Legal description as written (often "See Exhibit A") before the address clause.
  let legal_description: string | null = null;
  const l =
    /(?:described property located in the|following described (?:real )?property)[^:]{0,120}:\s*(.+?)(?=\s+(?:APN|A\.P\.N|Parcel ID|Tax\s*\/?\s*Parcel|which currently has the address))/i.exec(
      flat,
    );
  if (l) legal_description = tidyPhrase(l[1], 600);
  const condominium_rider = riderTicked(flat, "Condominium Rider");
  const pud_rider = riderTicked(flat, "Planned Unit Development Rider");
  const arm = riderTicked(flat, "Adjustable Rate Rider");
  const interest_rate_type =
    arm === true ? "Adjustable" : arm === false ? "Fixed" : null;
  const second = riderTicked(flat, "Second Home Rider");
  const loan_purpose = /PURCHASE MONEY/i.test(flat)
    ? "Purchase"
    : /renewal and extension|\brefinanc/i.test(flat)
      ? "Refinance"
      : null;
  const lien_priority = /\b(?:subordinate|second|junior)\s+lien\b/i.test(flat)
    ? "SecondLien"
    : /\bfirst lien\b/i.test(flat)
      ? "FirstLien"
      : null;
  return {
    trustee_name,
    property_address,
    legal_description,
    condominium_rider,
    pud_rider,
    interest_rate_type: interest_rate_type as "Fixed" | "Adjustable" | null,
    loan_purpose: loan_purpose as "Purchase" | "Refinance" | null,
    lien_priority: lien_priority as "FirstLien" | "SecondLien" | null,
    occupancy: second === true ? ("SecondHome" as const) : null,
  };
}

const PARCEL_LABELS = [
  String.raw`A\.?\s?P\.?\s?N\.?`,
  String.raw`Assessor'?s?\s+Parcel\s*(?:No\.?|Number|#|I\.?D\.?)`,
  String.raw`Tax\s*\/?\s*Parcel\s*(?:I\.?D\.?)?\s*(?:No\.?|Number\(?s?\)?|#)?`,
  String.raw`Parcel\s*(?:I\.?D\.?|Identification)\s*(?:No\.?|Number|#)?`,
  String.raw`Tax\s+Account\s+Number\(?s?\)?(?:\s+of\s+Real\s+Property)?`,
  String.raw`Tax\s+I\.?D\.?\s+or\s+PIN\s*#?`,
  String.raw`(?:Property|Folio)\s*(?:I\.?D\.?|No\.?|Number)`,
  String.raw`\bPIN\b`,
].map(
  (label) =>
    new RegExp(
      String.raw`(?:^|[^A-Za-z])(?:` +
        label +
        String.raw`)\s*[#:.]?\s*[#:]?\s*(.*)`,
      "i",
    ),
);

export function parcelId(text: string): string | null {
  const lines = text.split("\n");
  for (const label of PARCEL_LABELS) {
    for (const [i, line] of lines.entries()) {
      const m = label.exec(line);
      if (!m) continue;
      // The value follows the label, or sits alone on the next line.
      const rest = m[1].trim() || (lines[i + 1] ?? "").trim();
      const token = /^[A-Z0-9][A-Z0-9.-]*[A-Z0-9]/i.exec(
        rest.split(/\s+which\b/i)[0],
      )?.[0];
      if (!token) continue;
      const digits = token.replace(/\D/g, "");
      // A parcel number has digits; an 18-digit Luhn-valid number is a MERS MIN, not a parcel.
      if (digits.length < 4 || (digits.length === 18 && luhn(digits))) continue;
      return token.replace(/[.]$/, "").toUpperCase();
    }
  }
  return null;
}
