// A stand-in for county-scripts' mortgage package in node tests: the node's job is OCR, storage,
// pinning and running the CLI, whatever the rules are. The real rules are tested in county-scripts.
import type {
  LoadedPackage,
  MortgagePackage,
  OcrItem,
} from "../src/mortgage-package.ts";

export const fakePackage: MortgagePackage = {
  version: "test-1",
  pagesToRead: 3,
  orderPage: (items: OcrItem[]) => items.map((i) => i[0]).join("\n"),
  // "AMOUNT 1000" on any page is the loan amount; "PARCEL x", "ADDRESS y" likewise.
  record(pages, recordDate) {
    const text = pages.map((p) => p.vision ?? p.livetext ?? "").join("\n");
    const pick = (label: string) =>
      new RegExp(label + " (.+)").exec(text)?.[1] ?? null;
    const amount = pick("AMOUNT");
    return {
      fields: {
        loan_amount: amount ? Number(amount) : null,
        parcel_id: pick("PARCEL"),
        property_address: pick("ADDRESS"),
        borrower_names: pick("BORROWER") ? [pick("BORROWER")] : null,
      },
      sources: (amount ? { loan_amount: "vision" } : {}) as Record<
        string,
        "vision" | "livetext"
      >,
      review: amount ? [] : ["missing loan_amount"],
      checks: { dates: recordDate ? "pass" : "skip" },
      pages: pages.map((_, i) => i + 1),
    };
  },
  seed(record, parcelIdentifier) {
    if (!record.parcel_id) return { held: "no parcel number on the document" };
    if (!parcelIdentifier) return { held: "no parcel rule for this county" };
    const parcel = parcelIdentifier(String(record.parcel_id));
    if (!parcel) return { held: "not in the county's form" };
    if (!record.property_address) return { held: "no property address" };
    return { parcel, address: String(record.property_address) };
  },
  gateThresholds: { minFill: 0.5 },
  gateReport(docs, thresholds) {
    const read = docs.filter((d) => d.record);
    const fill =
      read.filter((d) => d.record!.loan_amount !== null).length /
      (read.length || 1);
    const ok = fill >= thresholds.minFill;
    return {
      verdict: ok ? "PASS" : "FAIL",
      reasons: ok ? [] : [`loan_amount filled on ${Math.round(fill * 100)}%`],
      documents: docs.length,
    };
  },
};

export const fakeLoaded: LoadedPackage = {
  pkg: fakePackage,
  packagePath: "/packages/mortgage.zip",
  sha256: "b".repeat(64),
};
