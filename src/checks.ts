// Consistency checks that need no model and no second source: they compare what the
// instrument says with itself and with the county index. They do not change any field;
// they label each record so a county gate (and the transform) can judge the extraction.
import { similarity } from "./parser.ts";

export type Verdict = "pass" | "fail" | "warn" | "skip";
export type Checks = {
  amount_words: Verdict; // loan amount in figures equals the amount written in words
  dates: Verdict; // note date on or before recording; maturity after note date
  term: Verdict; // whole years, at most 50
  engines: Verdict; // Vision and LiveText agree on amount and dates
};

const SMALL: Record<string, number> = {
  ZERO: 0,
  ONE: 1,
  TWO: 2,
  THREE: 3,
  FOUR: 4,
  FIVE: 5,
  SIX: 6,
  SEVEN: 7,
  EIGHT: 8,
  NINE: 9,
  TEN: 10,
  ELEVEN: 11,
  TWELVE: 12,
  THIRTEEN: 13,
  FOURTEEN: 14,
  FIFTEEN: 15,
  SIXTEEN: 16,
  SEVENTEEN: 17,
  EIGHTEEN: 18,
  NINETEEN: 19,
  TWENTY: 20,
  THIRTY: 30,
  FORTY: 40,
  FIFTY: 50,
  SIXTY: 60,
  SEVENTY: 70,
  EIGHTY: 80,
  NINETY: 90,
};
const SCALE: Record<string, number> = {
  THOUSAND: 1e3,
  MILLION: 1e6,
  BILLION: 1e9,
};
const WORDS = [...Object.keys(SMALL), "HUNDRED", ...Object.keys(SCALE)];

// Map an OCR token to a number word, tolerating one slip ("THOUSAN", "SEVENTV").
function numberWord(token: string): string | null {
  const t = token.toUpperCase().replace(/[^A-Z]/g, "");
  if (t.length < 3) return t === "AND" ? "AND" : null;
  if (t === "AND") return "AND";
  if (WORDS.includes(t)) return t;
  // OCR reads a capital T as I: "IWO", "Iwo", "IHIRTY".
  if (t[0] === "I" && WORDS.includes("T" + t.slice(1))) return "T" + t.slice(1);
  let best: string | null = null;
  let score = 0.85;
  for (const w of WORDS) {
    const r = similarity(t, w);
    if (r >= score) [best, score] = [w, r];
  }
  return best;
}

// The loan amount as written in words before "Dollars", e.g.
// "TWO HUNDRED NINE THOUSAND AND 00/100 Dollars (U.S. $209,000.00)". Null when absent.
export function amountInWords(text: string): number | null {
  const flat = text.replace(/\s+/g, " ");
  for (const m of flat.matchAll(/Dollars/gi)) {
    // "... DOLLARS AND 85 CENTS": the cents follow; read at the next "Dollars".
    if (
      /^\s*AND\s+(?:\d{2}|NO)\s+CENTS/i.test(
        flat.slice(m.index + 7, m.index + 30),
      )
    )
      continue;
    const before = flat.slice(Math.max(0, m.index - 260), m.index);
    // Cents: "AND 00/100", "AND NO/100", "and 95/100ths"; asterisks and dashes are filler.
    const cents =
      /(\d{2}|NO)\s*\/\s*100(?:THS)?[\s*.-]*$/i.exec(before) ??
      /DOLLARS\s+AND\s+(\d{2}|NO)\s+CENTS[\s*.-]*$/i.exec(before); // "... DOLLARS AND 85 CENTS Dollars"
    const head = cents ? before.slice(0, cents.index) : before;
    const tokens = head
      .replace(/[*_.,]/g, " ")
      .replace(/&/g, " AND ")
      .split(/[\s-]+/)
      .filter(Boolean);
    const run: string[] = [];
    for (let i = tokens.length - 1; i >= 0; i--) {
      const w = numberWord(tokens[i]);
      if (!w) break;
      run.unshift(w);
    }
    while (run[0] === "AND") run.shift();
    if (!run.some((w) => w !== "AND")) continue;
    let total = 0;
    let current = 0;
    for (const w of run) {
      if (w === "AND") continue;
      if (w in SMALL) current += SMALL[w];
      else if (w === "HUNDRED") current = (current || 1) * 100;
      else {
        total += (current || 1) * SCALE[w];
        current = 0;
      }
    }
    const value =
      total +
      current +
      (cents && /\d/.test(cents[1]) ? Number(cents[1]) / 100 : 0);
    if (value >= 1000) return value;
  }
  return null;
}

const days = (a: string, b: string) =>
  (Date.parse(b) - Date.parse(a)) / 86400000;

export function checkRecord(
  record: {
    loan_amount: number | null;
    note_date: string | null;
    end_date: string | null;
    term_months: number | null;
    review: string[];
  },
  texts: string[], // reading-order text of each engine
  recordDate: string, // from the county index receipt
): Checks {
  let amount_words: Verdict = "skip";
  if (record.loan_amount !== null) {
    const written = texts
      .map(amountInWords)
      .filter((v): v is number => v !== null);
    if (written.length)
      amount_words = written.some(
        (v) => Math.abs(v - record.loan_amount!) < 0.5,
      )
        ? "pass"
        : "fail";
  }
  let dates: Verdict = "skip";
  const recorded = /^\d{4}-\d{2}-\d{2}/.exec(recordDate)?.[0];
  if (record.note_date || record.end_date) {
    dates = "pass";
    if (record.note_date && recorded && days(record.note_date, recorded) < -1)
      dates = "fail";
    if (
      record.note_date &&
      record.end_date &&
      record.end_date <= record.note_date
    )
      dates = "fail";
    // A note years older than its recording is possible (modifications) but worth a look.
    if (
      dates === "pass" &&
      record.note_date &&
      recorded &&
      days(record.note_date, recorded) > 730
    )
      dates = "warn";
  }
  const term: Verdict =
    record.term_months === null
      ? "skip"
      : record.term_months % 12 === 0 && record.term_months <= 600
        ? "pass"
        : "warn";
  const engines: Verdict = record.review.some((r) =>
    r.startsWith("engines disagree"),
  )
    ? "fail"
    : "pass";
  return { amount_words, dates, term, engines };
}
