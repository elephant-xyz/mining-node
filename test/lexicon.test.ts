// Mapping an extraction record to the lexicon `loan` class; invented values only.
import { test } from "node:test";
import assert from "node:assert/strict";
import { completion, loanKeys, toLoan, validateLoan } from "../src/lexicon.ts";

const record = {
  instrumentNumber: "D1",
  recordDate: "2026-07-22T00:00:00.000Z",
  borrower_names: ["JANE SAMPLE", "JOHN SAMPLE"],
  lender_name: "Example Home Loans, LLC",
  loan_amount: 41104.41,
  note_amount: 41104.41,
  note_date: "2026-07-17",
  end_date: "2056-08-01",
  term_months: 360,
  mers_min: null,
  mortgage_type: "Conventional",
  prepayment_penalty_indicator: false,
  condominium_rider: false,
  pud_rider: null,
  interest_rate_type: "Fixed",
  property_address: "1 Oak St, Testville, TX 75001",
};

test("map a record to a valid lexicon loan", () => {
  const loan = toLoan(record, "48439");
  assert.deepEqual(Object.keys(loan).sort(), [...loanKeys].sort());
  assert.equal(loan.loan_identifier, "48439:D1");
  assert.equal(loan.borrower_count, 2);
  assert.equal(loan.recording_date, "2026-07-22");
  assert.equal(loan.loan_term_months, 360);
  assert.equal(loan.note_rate_percent, null);
  // 41104.41 * 100 is not exactly an integer in floating point; it is still whole cents.
  assert.deepEqual(validateLoan(loan), []);
  assert.equal(completion([loan]).loan_amount, 1);
});

test("leave impossible dates out of the loan", () => {
  // Note dated after its own recording (OCR read 2028 for 2026).
  const late = toLoan({ ...record, note_date: "2028-07-17" }, "48439");
  assert.equal(late.note_date, null);
  assert.equal(late.loan_term_months, null);
  assert.equal(late.end_date, "2056-08-01");
  // A 60-year term (2086 for 2056).
  const long = toLoan(
    { ...record, end_date: "2086-08-01", term_months: 720 },
    "48439",
  );
  assert.equal(long.end_date, null);
  assert.equal(long.loan_term_months, null);
  assert.equal(long.note_date, "2026-07-17");
  // Maturity before the note.
  assert.equal(
    toLoan({ ...record, end_date: "2025-01-01", term_months: null }, "48439")
      .end_date,
    null,
  );
});

test("reject values the class does not allow", () => {
  const loan = toLoan(record, "48439");
  assert.deepEqual(
    validateLoan({
      ...loan,
      loan_identifier: "D1",
      mers_mortgage_identification_number: "123",
      interest_rate_type: "Variable",
      loan_amount: 10.005,
    }),
    [
      "loan_identifier: must be <5-digit FIPS>:<instrument>",
      "mers_mortgage_identification_number: 18 digits",
      "interest_rate_type: Variable not allowed",
      "loan_amount: not a currency amount",
    ],
  );
});
