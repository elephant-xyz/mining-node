// Extraction record -> Elephant lexicon `loan` (Mortgage data group).
//
// Follows the published `loan` class (lexicon manifest, 2026-12): 23 required keys, all
// nullable except `loan_identifier` ("<FIPS>:<instrument>"). Values come from the document
// as extracted, or from the county index receipt (recording date). Nothing is inferred
// beyond the parser's own rules; a field the document did not show stays null.

export const loanKeys = [
  "borrower_count",
  "condominium_rider_indicator",
  "end_date",
  "interest_rate_type",
  "legal_description_as_written",
  "lender_name",
  "lien_priority_type",
  "loan_amount",
  "loan_closing_date",
  "loan_identifier",
  "loan_purpose_type",
  "loan_term_months",
  "mers_mortgage_identification_number",
  "mortgage_type",
  "note_amount",
  "note_date",
  "note_rate_percent",
  "occupancy",
  "planned_unit_development_rider_indicator",
  "prepayment_penalty_indicator",
  "property_address_as_written",
  "recording_date",
  "trustee_name",
] as const;
export type Loan = Record<(typeof loanKeys)[number], unknown>;

type Extracted = Record<string, unknown> & {
  instrumentNumber: string;
  recordDate: string;
};

const list = (v: unknown) => (Array.isArray(v) && v.length ? v : null);

// Dates that cannot be true are left out rather than published: a note dated after its own
// recording, a maturity on or before the note date, or a term over 50 years (an OCR misread
// such as 2086 for 2056). The extraction record keeps them, flagged by its checks.
function possibleDates(record: Extracted) {
  let note = (record.note_date as string | null) ?? null;
  let end = (record.end_date as string | null) ?? null;
  let term = (record.term_months as number | null) ?? null;
  const recorded = /^\d{4}-\d{2}-\d{2}/.exec(record.recordDate)?.[0];
  if (note && recorded && Date.parse(note) - Date.parse(recorded) > 86400000) {
    note = null;
    term = null;
  }
  if ((note && end && end <= note) || (term !== null && term > 600)) {
    end = null;
    term = null;
  }
  return { note, end, term };
}

export function toLoan(record: Extracted, fips: string): Loan {
  const names = list(record.borrower_names);
  const dates = possibleDates(record);
  return {
    borrower_count: names ? names.length : null,
    condominium_rider_indicator: record.condominium_rider ?? null,
    end_date: dates.end,
    interest_rate_type: record.interest_rate_type ?? null,
    legal_description_as_written: record.legal_description ?? null,
    lender_name: record.lender_name ?? null,
    lien_priority_type: record.lien_priority ?? null,
    loan_amount: record.loan_amount ?? null,
    loan_closing_date: null, // not stated separately on a recorded instrument
    loan_identifier: `${fips}:${record.instrumentNumber}`,
    loan_purpose_type: record.loan_purpose ?? null,
    loan_term_months: dates.term,
    mers_mortgage_identification_number: record.mers_min ?? null,
    mortgage_type: record.mortgage_type ?? null,
    note_amount: record.note_amount ?? null,
    note_date: dates.note,
    note_rate_percent: null, // a recorded instrument does not state the note rate
    occupancy: record.occupancy ?? null,
    planned_unit_development_rider_indicator: record.pud_rider ?? null,
    prepayment_penalty_indicator: record.prepayment_penalty_indicator ?? null,
    property_address_as_written: record.property_address ?? null,
    recording_date: /^\d{4}-\d{2}-\d{2}/.exec(record.recordDate)?.[0] ?? null,
    trustee_name: record.trustee_name ?? null,
  };
}

// The `loan` class constraints, checked locally (elephant-cli validates the full group).
const ENUMS: Partial<Record<keyof Loan, readonly string[]>> = {
  interest_rate_type: ["Fixed", "Adjustable"],
  lien_priority_type: ["FirstLien", "SecondLien", "ThirdLien", "FourthLien"],
  loan_purpose_type: [
    "Refinance",
    "Purchase",
    "MortgageModification",
    "Unknown",
  ],
  mortgage_type: [
    "Conventional",
    "Va",
    "UsdaRuralDevelopment",
    "LocalAgency",
    "Fha",
    "PublicAndIndianHousing",
    "StateAgency",
  ],
  occupancy: ["SecondHome", "PrimaryResidence", "Investment"],
};
const DATES = [
  "end_date",
  "loan_closing_date",
  "note_date",
  "recording_date",
] as const;
const NUMBERS = ["loan_amount", "note_amount", "note_rate_percent"] as const;
const INTEGERS = ["borrower_count", "loan_term_months"] as const;
const BOOLEANS = [
  "condominium_rider_indicator",
  "planned_unit_development_rider_indicator",
  "prepayment_penalty_indicator",
] as const;

export function validateLoan(loan: Loan): string[] {
  const errors: string[] = [];
  for (const k of loanKeys) if (!(k in loan)) errors.push(`${k}: missing`);
  if (
    typeof loan.loan_identifier !== "string" ||
    !/^[0-9]{5}:\S(.*\S)?$/.test(loan.loan_identifier)
  )
    errors.push("loan_identifier: must be <5-digit FIPS>:<instrument>");
  const mers = loan.mers_mortgage_identification_number;
  if (mers !== null && !(typeof mers === "string" && /^[0-9]{18}$/.test(mers)))
    errors.push("mers_mortgage_identification_number: 18 digits");
  for (const [k, allowed] of Object.entries(ENUMS)) {
    const v = loan[k as keyof Loan];
    if (v !== null && !allowed!.includes(v as string))
      errors.push(`${k}: ${String(v)} not allowed`);
  }
  for (const k of DATES) {
    const v = loan[k];
    if (
      v !== null &&
      !(
        typeof v === "string" &&
        /^\d{4}-\d{2}-\d{2}$/.test(v) &&
        !isNaN(Date.parse(v))
      )
    )
      errors.push(`${k}: not a date`);
  }
  for (const k of NUMBERS) {
    const v = loan[k];
    if (
      v !== null &&
      !(
        typeof v === "number" &&
        isFinite(v) &&
        v >= 0 &&
        Math.abs(Math.round(v * 100) - v * 100) < 1e-6 // whole cents, despite float error
      )
    )
      errors.push(`${k}: not a currency amount`);
  }
  for (const k of INTEGERS)
    if (loan[k] !== null && !Number.isInteger(loan[k]))
      errors.push(`${k}: not an integer`);
  for (const k of BOOLEANS)
    if (loan[k] !== null && typeof loan[k] !== "boolean")
      errors.push(`${k}: not true/false`);
  for (const k of [
    "lender_name",
    "trustee_name",
    "property_address_as_written",
    "legal_description_as_written",
  ] as const)
    if (loan[k] !== null && typeof loan[k] !== "string")
      errors.push(`${k}: not text`);
  return errors;
}

// Share of loans with each key filled.
export function completion(loans: Loan[]) {
  const n = loans.length || 1;
  return Object.fromEntries(
    loanKeys.map((k) => [
      k,
      Math.round((loans.filter((l) => l[k] !== null).length / n) * 100) / 100,
    ]),
  );
}
