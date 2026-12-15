// Rule-based mortgage field parser: OCR boxes -> reading-order text -> loan fields.
// No model calls. One parser for every OCR engine and county; the rules describe document
// wording (Fannie Mae/Freddie Mac uniform instruments, state-agency and commercial deeds of
// trust, home-equity liens), not a particular source.

import { amountInWords } from "./checks.ts";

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

// minLength 3 keeps two-letter state codes ("NC" is inside "UNCERTIFIED").
function stripWatermark(s: string, minLength = 2): string {
  return s
    .split(/\s+/)
    .filter(Boolean)
    .filter((tok) => {
      const t = tok.toUpperCase().replace(/[^A-Z]/g, "");
      const frag =
        t.length >= minLength &&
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
  String.raw`,?\s*\bA\s?N? (?:[A-Z]{2,} ){0,3}(LIMITED LIABILITY COMPANY|CORPORATION|LIMITED PARTNERSHIP|BANKING ASSOCIATION)\b.*?(?=\bAND\b|$)`,
  String.raw`\bWHO ACQUIRED TITLE AS\b.*?(?=\bAND\b|$)`,
].map((v) => new RegExp(v.replaceAll(" ", "[ \\t]+"), "g"));

export function splitNames(raw: string, onePerLine = false): string[] | null {
  let s = deaccent(
    raw
      .split("\n")
      .map((line) => stripWatermark(line))
      .join("\n"),
  ).toUpperCase();
  if (!onePerLine) s = s.replaceAll("\n", " "); // a name wrapped onto the next line stays one name
  s = s.replace(/^\W*(\(A\)\s*)?\W*BORROWER\W{0,3}\s*(IS|A|I|1S|LS)?\s+/, ""); // garbled label left over
  for (const v of VESTING) s = s.replace(v, " ");
  s = s.replace(/,\s*(JR|SR|II|III|IV)\b\.?/g, " $1"); // keep a suffix with its name
  // ...and a company's form: "EXAMPLE HOLDINGS, LLC" is one borrower.
  s = s.replace(
    /,\s*(L\.?\s?L\.?\s?C|INC|L\.?\s?P|LTD|CORP|CO|N\.?\s?A|PLLC|LLLP)\b\.?/g,
    " $1",
  );
  const parts = s
    .split(/\s+AND\s+|,|;|\n/)
    .map((p) => cleanName(p).replace(/^AND\s+/, ""))
    .filter(
      (p) =>
        p &&
        p.length > 2 &&
        p.includes(" ") && // one word is a city or a stray word, not a person or company
        !["A", "AN", "THE"].includes(p) &&
        !/RESID|ADDRESS|AGREEMENT|INSTRUMENT|SUBMITTER|\d/.test(p), // boilerplate, not a name
    );
  return parts.length ? parts : null;
}

// The party named just before a defined term: 'and ACME BANK, a Florida corporation, whose
// address is ... (herein "Lender")', 'Rocket Mortgage, LLC ("Lender")', '; Soto Law, as
// trustee ("Trustee")'. The name runs from the nearest opening word or sentence break up to
// its description (", a ...", ", whose address ...", ", as trustee"). Null when unclear.
export function namedBefore(flat: string, role: string): string | null {
  // '... (herein "Lender")' or '..., hereinafter called the Lender.'
  const term = new RegExp(
    String.raw`\(([^()]{0,80}?)["“”']{1,2}` +
      role +
      String.raw`["“”']{0,2}\s*\)|,?\s*(?:herein(?:after)?\s+)?called\s+(?:the\s+)?["“”']?` +
      role +
      String.raw`\b`,
    "g",
  );
  for (const t of flat.matchAll(term)) {
    // Several parties under one term ("collectively ... as the "Lender"") have no one name.
    if (/\b(?:Bond|Owner|Borrower|collectively)\b/i.test(t[1] ?? "")) continue;
    const window = flat.slice(Math.max(0, t.index - 320), t.index);
    const before = window.split(")").at(-1)!;
    // The window's first character opens a name only at the start of the text or after a ")".
    const whole = t.index <= 320 || before.length < window.length;
    const starts = [
      ...before.matchAll(
        // Word openers before "^", so a name at the very start is not read as "to NAME".
        /(?:\b(?:between|among|to|in favor of|for the benefit of|nominee for|by|and)\s+|(?<=\d)and\s+|(?<!\b[A-Z]|\b(?:Co|Inc|Corp|Ltd|St|Jr|Sr|Mr|Mrs|Ms|Dr|N\.A))\.\s+|[;:]\s+|^)(?=\S)/g,
      ),
    ]
      .filter((s) => s.index > 0 || s[0] !== "" || whole)
      .reverse();
    for (const s of starts) {
      // "and" opens a name only after the other party ('JANE DOE ("Borrower"), and ...').
      if (
        /\band\s+$/.test(s[0]) &&
        !/(?:^|,|\d{5}|Borrower|Mortgagor|Grantor|Trustor|[;"”/])\s*$/.test(
          before.slice(0, s.index),
        )
      )
        continue;
      const rest = before.slice(s.index + s[0].length);
      // Never reach back across the other party's own defined term.
      if (/["“”'](?:Owner|Borrower|Grantor|Mortgagor|Trustor)s?\b/i.test(rest))
        break;
      const described =
        /,?\s+(?:an?|whose|its|which|organized|having|with|as|being|and its successors)\s/i.exec(
          rest,
        );
      const name = (described ? rest.slice(0, described.index) : rest)
        .replace(/^[\s;:.,]*(?:the\s+)?/i, "")
        .replace(/^(?:Mortgagee|Beneficiary|Lender|Trustee)\b[\s,]*/i, "")
        .replace(/[\s,]+(?:and)?$/i, "");
      if (!/^[A-Z0-9]/.test(name) || name.length > 100) continue;
      // The tail of an address is not a name: look further back.
      if (
        /\b\d{5}(?:-\d{4})?$|\b(?:P\.?\s?O\.? Box|Street|St|Ave|Avenue|Road|Rd|Suite|Drive|Dr|Blvd|Lane|Way)\b/i.test(
          name,
        )
      )
        continue;
      if (/\b(?:Borrower|Mortgagor|Grantor|Trustor|address)\b/i.test(name))
        break;
      return name;
    }
  }
  return null;
}

function tidyLender(value: string): string | null {
  let v = stripWatermark(value).split(
    /(?:^|[\s.]+)Lender\s*is\s*an?\b|\s+Lender'?s address|\.\s+Lender\b|,\s+an?\s+(?=[A-Za-z])|\s+as\s+(?:beneficiary|lender|mortgagee)\b|\s*\((?:herein\w*|the)?\s*["“”]|\.?\s+(?:ICE Mortgage Technology|Wolters Kluwer|DocMagic|Ellie Mae)\b|\s+whose address\b/i,
  )[0];
  v = v
    .replace(/^[ .,;:]+|[ .,;:]+$/g, "")
    .replace(/,\s*In$/, ", Inc") // OCR dropped the c of "Inc."
    .replace(
      /,?\s+(?:L\.?\s?L\.?\s?C|I\.\s?I\.\s?C|L[IU1]C|I[LI1]C|LL[CO(]?)\.?$/i, // OCR reads L as I
      ", LLC",
    ); // LIC / LL / LL( misreads
  if (!v || /^an?\s+(?!&)|organized and existing/i.test(v)) return null; // "A & D MORTGAGE" is a name
  return v.replace(/[^A-Za-z]/g, "").length >= 5 ? v : null; // a few stray letters are not a lender
}

// A figure like 150,228.00 / 150.228.00 / 1,443, 750.00 / 325,000. / 513,739.0 / 6,037,000/00.
// Thousands may use "," or "." (OCR swaps them); only a final two-digit group counts as cents.
const MONEY = String.raw`(\d{1,3}(?:\s?[.,]\s?\d{3})+|\d{4,9})(?:\s?[.,/]\s?(\d{1,2}))?(?!\d)`;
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
    // Figures lost after "Dollars (U.S. $": the amount written in words just before them is
    // the instrument's own amount. Never fall through to another note it mentions.
    const lost = /Dollars\s*\(?\s*U\.?\s?S\.?\s*\$\s*(?!\s*\d)/i.exec(flat);
    if (lost)
      loan_amount = amountInWords(
        flat.slice(Math.max(0, lost.index - 260), lost.index + 7),
      );
  }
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
      String.raw`(?:principal (?:amou\w*|sum|balance)|Note Amount|in the (?:sum|amount) of|credit limit|Maximum Principal Balance|Maximum Credit)[^$]{0,140}?\$\s?` +
        MONEY,
      "i",
    ).exec(flat);
    if (m) loan_amount = amountOf(m[1], m[2]);
  }
  if (loan_amount === null) {
    // Any "... Dollars ($NNN,NNN.NN)" whose figures equal the words written before them.
    for (const m of flat.matchAll(
      new RegExp(
        // "Dollars (U.S. $1,000.00)", "dollars & no cents (U.S. ) 146,000.00)" (the $ read as a
        // bracket): safe only because the words must equal the figures.
        String.raw`Dollars(?:\s*(?:&|and)\s*no\s*cents)?\W{0,8}(?:U\.?\s?S\.?\s*)?[$)(]?\s?` +
          MONEY,
        "gi",
      ),
    )) {
      const value = amountOf(m[1], m[2]);
      const words = amountInWords(
        flat.slice(Math.max(0, m.index - 260), m.index + 7),
      );
      if (value !== null && words !== null && Math.abs(words - value) < 0.5) {
        loan_amount = value;
        break;
      }
    }
  }

  // Dates. "the 9th day of May, 2025" reads as "May 9, 2025".
  const dated = flat.replace(
    /\b(\d{1,2})\s*(?:st|nd|rd|th)?\s+day\s+of\s+([A-Za-z]{3,10})\.?,?\s*(\d{4})/gi,
    "$2 $1, $3",
  );
  const noteMatch =
    new RegExp(String.raw`promissory note dated\s+` + DATE, "i").exec(dated) ??
    new RegExp(String.raw`\bnote,?\s+dated\s+` + DATE, "i").exec(dated) ??
    new RegExp(String.raw`\bis dated\s+(?:as of\s+)?` + DATE, "i").exec(
      dated,
    ) ??
    new RegExp(
      String.raw`(?:Note|Agreement)\b[^.]{0,60}?\bdated\s+` + DATE,
      "i",
    ).exec(dated) ??
    // The instrument's own date: "THIS MORTGAGE is made on May 9, 2025", "THIS HOMESTEAD
    // LIEN CONTRACT AND DEED OF TRUST dated March 18, 2026", "This Mortgage is made this
    // 9th day of May, 2025".
    new RegExp(
      String.raw`\b(?:THIS|This)\s+(?:[A-Z][A-Za-z,'-]*\s+){1,9}?(?:is\s+|was\s+)?(?:made|dated|executed)\b[^.]{0,20}?` +
        DATE,
    ).exec(dated);
  const note_date = noteMatch ? parseDate(noteMatch[1]) : null;
  const maturityMatch =
    new RegExp(String.raw`later than\s+` + DATE, "i").exec(dated) ??
    new RegExp(
      String.raw`\blater\b[^.]{0,30}?than\W[^.]{0,15}?` + DATE,
      "i",
    ).exec(dated) ??
    // Credit lines, balloon and commercial notes state the maturity date directly.
    new RegExp(
      String.raw`(?:maturity date,?\s*(?:of|is|shall be)?|matures? on|maturing on|due (?:and payable )?(?:upon|on))\s*,?\s*` +
        DATE,
      "i",
    ).exec(dated);
  const maturity_date = maturityMatch ? parseDate(maturityMatch[1]) : null;

  // Borrower(s)
  let raw: string | null = null;
  let onePerLine = false;
  let m: RegExpExecArray | null =
    /(?:\(A\)\s*\W{0,2}Borrower\W{0,3}|Borrower[»"”'’])\s*(?:is|a|i|1s|ls)\s+(.+?)(?:,?\s*curren\w*\s+resid|,?\s*\w*ntly\s+\w*s\w?ding\b|\s+residing\s+at\b|\.?\s*Borrower is t\w{0,3}\s|\n\s*Borrower is|[\s•.]*\(B\)|[\s•.]*["“]?Lender["”]?\s+is\b)/is.exec(
      text,
    );
  if (m && m[1].length < 300) raw = m[1];
  if (raw === null) {
    // Older forms: "THIS MORTGAGE is made on May 9, 2025. The mortgagor is JANE DOE, A SINGLE WOMAN."
    m =
      /\bThe\s+(?:mortgagor|grantor|trustor)s?\s+(?:is|are)\s+(.+?)(?:\.\s|,?\s+whose (?:mailing )?address|\s*\()/i.exec(
        flat,
      );
    // A name starts with a capital: "the Mortgagor is justly indebted" is not one.
    if (m && m[1].length < 300 && /^[A-Z]/.test(m[1])) raw = m[1];
  }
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
    // "between X (referred to below as "Owner")", "among X, whose address is ... ("Grantor")",
    // "between the Mortgagor, X (herein "Borrower")".
    m =
      /\b(?:between|among)\s+(?:the\s+(?:Mortgagor|Grantor|Trustor),?\s+)?(.+?)\s*\((?:herein(?:after)?|referred to below as|the|collectively)?[^()"“”]{0,40}["“”']{0,2}(?:Owner|Borrower|Grantor|Mortgagor|Trustor)s?["“”']{0,3}\)/i.exec(
        flat,
      );
    if (m && m[1].length < 300)
      raw = m[1].replace(/,\s*whose address is.*?(?=\s+and\s+|$)/gi, "");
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
    /(?:\([A-Z]\)\s*\W{0,2}(?:The\s+)?[LDBbl]?[eE]nder\W{0,3}\w?|Lender[»"”'’]\w?)\s*(?:is\b|Ys\b|1s\b|ls\b|[;:])\s*([^\n]+)/gi,
  )) {
    lender = tidyLender(l[1]);
    // "the beneficiary ..." is wording; "The Federal Savings Bank" is a name.
    if (lender && !/^[Tt]he\s+[a-z]/.test(lender)) break;
    lender = null;
  }
  if (lender === null) {
    // Deeds of trust: "The beneficiary is TowneBank, which is organized ..."
    const b =
      /\bThe beneficiary (?:is|under this \w+ \w+ is)\s+([A-Z][^,;]{2,80}?)(?:,|\s+which\b|\s+whose\b|\s*\()/.exec(
        flat,
      );
    if (b) lender = tidyLender(b[1]);
  }
  if (lender === null) {
    const named = namedBefore(flat, "Lender");
    if (named) lender = tidyLender(named);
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
    /FHA Case|Modified for FHA|HUD Handbook|\bFHA\s+(?:[A-Z][a-z]+\s+){0,2}(?:Deed of Trust|Mortgage)\b|\bFHA\s+DEED OF TRUST\b/i.test(
      flat,
    )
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

// The riders list ('"Riders" means ... [X] Adjustable Rate Rider [ ] Condominium Rider ...').
// A rider is ticked when a tick mark directly precedes its name and not ticked when an empty
// box does. OCR reads an empty box as "[ ]", "]", "I", "L", "J", "_", "•" and the like. A
// rider printed with no box at all is unknown: the lost box may have been the ticked one.
const CHECKED = /^[[(|]?[xX×☒☑✓✔Ⓧ][\])|IlJ1]?$/;
const EMPTY =
  /^(?:\[\s*[\]J|]?|\[\]|\(\s*\)|[\]|IlJLCUD0Oo•·_—–☐□口▢-]|L\/|LJ|LI|_+)$/;

function riderMark(window: string, name: string): boolean | "absent" | null {
  const words = name
    .replace(/\./g, String.raw`\.?`)
    .split(" ")
    .join(String.raw`\s*`);
  const m = new RegExp(
    String.raw`(\[\s*[^\]\s]?\s*\]|\S{0,4})\s*` + words,
    "i",
  ).exec(window);
  if (!m) return null;
  const mark = m[1];
  if (CHECKED.test(mark)) return true;
  if (EMPTY.test(mark)) return false;
  // Nothing in front of the name, or the end of the previous rider's name.
  if (mark === "" || /^(?:ider|der|er|r|s)$/i.test(mark)) return "absent";
  return null;
}

export function riderTicked(flat: string, name: string): boolean | null {
  // The definition's label may be garbled; the list's own lead-in then finds it.
  const list =
    /"?Riders"?\s*means/i.exec(flat) ??
    /following Riders are to be|check box(?:es)? as applicable/i.exec(flat);
  if (!list) return null;
  const window = flat.slice(list.index, list.index + 900);
  const mark = riderMark(window, name);
  return mark === "absent" ? null : mark;
}

// An address ends at its ZIP code; without one, at the defined term or the next clause that
// OCR ran into it ('(herein "Property', 'Address")', 'This Property includes').
function trimAddress(v: string): string {
  // The ZIP comes after the street and city: a 5-digit house number ("22203 Main") is not it.
  const zip = /^(.*?[A-Za-z].*?\b\d{5}(?:-\d{4})?)(?!\d)/.exec(v);
  if (zip) return zip[1];
  return v.split(
    /\s*\(\s*(?:herein\s*)?["“”']{0,2}\s*Property\b|["“”']{1,2}\s*Property Address|\bAddress["”']*\)|\bThis Property includes|\bTOGETHER\b/i,
  )[0];
}

// Street and city labels printed under the blanks: "[Street]", "(City]", "[Zip Codel".
function tidyPhrase(v: string, max: number): string | null {
  // Watermark pieces ("UNCERTIFIED COPY" read as "NCERT", "UNC") are not part of the text.
  const t = stripWatermark(v, 3)
    .replace(
      /[[(|]\s*(?:Str\w*|Ci[lt]\w*|Zip\s*Cod\w*|State|County)\s*[\])|]?|\b(?:city|street)l\b|\bIStre\w*/gi,
      " ",
    )
    .replace(/[[(]\s*(?:Type|Name) of Recording Jurisd\w*\s*[\])|]/gi, " ")
    .replace(/\s[|!]+(?=\s)/g, " ")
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
    /"?Trustee"?\s+is\s+(.+?)(?:\.\s+Trustee'?s (?:mailing )?address|,?\s+whose address|\.\s+The term|\s+Trustee'?s address|\s+with an address|\.\s*\(D\))/i.exec(
      flat,
    );
  if (t)
    trustee_name = tidyPhrase(
      t[1].replace(/^.*\b(?:Instrument|Agreement)\s+is\s+/i, ""),
      120,
    );
  // '...; Soto Law, as trustee ("Trustee"); and ...'
  if (!trustee_name) {
    const named = namedBefore(flat, "Trustee");
    if (named) trustee_name = tidyPhrase(named, 120);
  }
  if (!trustee_name) {
    const to =
      /\bto\s+([A-Z][A-Za-z0-9 .,&'-]{3,80}?),\s+(?:as\s+)?trustee\b/.exec(
        flat,
      );
    if (to) trustee_name = tidyPhrase(to[1], 120);
  }
  // "which currently has the address of 1 Main St [Street] City [City], Texas 75001 [Zip Code]
  // ("Property Address")", "which has the address of ... (herein "Property Address")".
  let property_address: string | null = null;
  // A party's own mailing address ("MERS ... which has the address of P.O. Box 2026") is not
  // the property's; nor is any P.O. Box.
  for (const a of flat.matchAll(
    /\bhas the address of\s+(.+?)(?=\(\s*(?:herein\s+)?["“]{0,2}Property Address|TO HAVE AND TO HOLD|TOGETHER WITH|Borrower covenants|\bhas the address of|$)/gi,
  )) {
    const before = flat
      .slice(Math.max(0, a.index - 160), a.index)
      .split(/[.;]\s/)
      .at(-1)!; // the same sentence only
    // '... ("MERS"), which has the address of', '..., Inc., which has the address of'
    if (
      /(?:\([^()]{0,80}\)|\b(?:Inc|LLC|Corporation|Company|MERS|Bank|N\.A)\.?)\s*,?\s*(?:which|who|that)?\s*$/i.test(
        before,
      )
    )
      continue;
    const v = tidyPhrase(trimAddress(a[1].slice(0, 200)), 200);
    // A street, not only "Texas 77070"; never a P.O. Box.
    if (v && v.split(/\s+/).length >= 3 && !/^P\.?\s?O\.?\s*Box\b/i.test(v)) {
      property_address = v;
      break;
    }
  }
  if (!property_address) {
    // A "Property Address: 1 Main St, City, ST 12345" line in the header or beside the parcel.
    const line = /^.*?\bProperty Address\s*[:#]\s*(\d[^\n]{8,150})$/im.exec(
      text,
    );
    if (line) property_address = tidyPhrase(line[1], 200);
  }
  // Legal description as written (often "See Exhibit A") before the address clause.
  let legal_description: string | null = null;
  const l =
    /(?:described property located in the|following described (?:real )?property)(?:(?!APN|A\.P\.N|Parcel|Tax\b)[^:]){0,160}?(?::|County of [A-Za-z]+\s*\.|(?:[[(]\s*(?:Type|Name) of Recording Jurisd\w*\s*[\])|]\s*){2})\s*(.{6,1500}?)(?=\s+(?:APN|A\.P\.N|Parcel ID|Tax\s*\/?\s*Parcel|(?:which\s+)?(?:currently\s+)?has the address|Property Address|TOGETHER WITH|TO HAVE AND TO HOLD))/i.exec(
      flat,
    );
  if (l) legal_description = tidyPhrase(l[1], 600);
  if (!legal_description) {
    // The lead-in was lost but the instrument points to its exhibit: 'SEE LEGAL DESCRIPTION
    // ATTACHED HERETO AND MADE A PART HEREOF AS "EXHIBIT A".', 'more particularly described
    // on Exhibit A attached hereto and incorporated herein'.
    const see =
      /\b(SEE\s+(?:ATTACHED\s+)?(?:LEGAL DESCRIPTION|EXHIBIT|SCHEDULE)\b.{0,120}?)(?:\.(?=\s)|(?=\s+(?:APN|A\.P\.N|Parcel|which|BORROWER|TOGETHER|TO HAVE)))/i.exec(
        flat,
      ) ??
      /more particularly described (?:on|in)\s+((?:the\s+)?Exhibit\s*"?A"?.{0,80}?)(?=\s*\(|\.\s)/i.exec(
        flat,
      );
    if (see) legal_description = tidyPhrase(see[1], 600);
  }
  // A page footer read into the text ("TEXAS-Single Family-Fannie Mae/Freddie Mac UNIFORM
  // INSTRUMENT") is not part of the description.
  if (legal_description)
    legal_description = tidyPhrase(
      legal_description.split(
        /\s+\S{0,8}\s*-?\s*(?:Sing\w*\s+Famil|Fannie\s*Ma[ce]|UNIFORM INSTRUMENT)/i,
      )[0],
      600,
    );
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
  String.raw`A\.?\s?P\.?\s?N\.?\s*\/\s*Tax\s*I\.?D\.?`,
  String.raw`A\.?\s?P\.?\s?N\.?`,
  String.raw`Assessor'?s?\s+Parcel\s*(?:No\.?|Number|#|I\.?D\.?)`,
  String.raw`Tax\s*\/?\s*Parcel\s*(?:I\.?D\.?)?\s*(?:No\.?|Number\(?s?\)?|#)?`,
  String.raw`Parcel\s*(?:I\.?D\.?|Identification)\s*(?:No\.?|Number\s*\(?s?\)?|#)?`,
  String.raw`Tax\s+Account\s+Number\(?s?\)?(?:\s+of\s+Real\s+Property)?`,
  String.raw`Tax\s+I\.?D\.?\s+or\s+PIN\s*#?`,
  String.raw`(?:Property|Folio)\s*(?:I\.?D\.?|No\.?|Number)`,
  String.raw`(?:Real Property\s+)?tax identification number is`,
  String.raw`\bRE\s?#`, // Duval County real estate number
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
