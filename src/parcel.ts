// A printed parcel number in the exact form the county's Atlas `county` group publishes it.
//
// The Mortgage group links a loan to its parcel by content: a `parcel` record holds only
// `parcel_identifier`, so writing the same identifier the county published gives the same
// CID, and the loan joins the county's parcel (and through it the property) by design, with
// no lookup. That works only when the identifier is byte-identical, so each county's
// published form is known here; a printed number that cannot be put into that form is held
// back rather than written as a parcel no county record shares.

// Letters and digits only: "102-78-396" and "RE# 126462-0000" compare as printed.
export const parcelKey = (id: string) =>
  id.toUpperCase().replace(/[^A-Z0-9]/g, "");

// The published forms, checked against each county's Atlas parcel table (2026-12-15).
export const PARCEL_FORMS: Record<string, RegExp> = {
  "FL/duval": /^\d{10}[A-Z]$/, // 0129160305R
  "FL/hillsborough": /^[0-9A-Z]{21}[A-Z]$/, // 193135B82000037000120U
  "TX/tarrant": /^\d{8}$/, // 02899876
  "TX/dallas": /^[0-9A-Z]{17}$/, // 00000180325000000
  "TX/harris": /^\d{13}$/, // 1458620040036
  "NC/mecklenburg": /^\d{8}$/, // 05120605
  "NC/wake": /^\d{10}$/, // 1749660219
  "AZ/maricopa": /^\d{8}[A-Z]?$/, // 10278396, 21174139C
  "GA/cobb": /^\d{11}$/, // 20027400740
};

// Forms that rearrange the printed number rather than only dropping punctuation:
//   FL/hillsborough: "U-35-31-19-B82-000037-00012.0" -> "193135B82000037000120U" (section,
//     township and range reversed, the municipality letter last)
//   NC/wake: "1749.02-66-0219000" -> "1749660219" (the 10-digit PIN without the map sheet)
export function countyParcelForm(
  printed: string,
  state: string,
  county: string,
): string | null {
  const p = printed.toUpperCase().replace(/\s+/g, "");
  if (state === "FL" && county === "hillsborough") {
    const m =
      /^([A-Z0-9])-?(\d{2})-?(\d{2})-?(\d{2})-?([A-Z0-9]{3})-?(\d{6})-?(\d{5})\.?(\d)$/.exec(
        p,
      );
    if (m) return m[4] + m[3] + m[2] + m[5] + m[6] + m[7] + m[8] + m[1];
  }
  if (state === "NC" && county === "wake") {
    const m = /^(\d{4})\.\d{2}-(\d{2})-(\d{4})/.exec(p);
    if (m) return m[1] + m[2] + m[3];
  }
  return null;
}

// The county's parcel_identifier for a printed parcel number, or null when the printed
// number is not one (a lot/block code, a folio, an account of another register).
export function countyParcelIdentifier(
  printed: string,
  state: string,
  county: string,
): string | null {
  const id = parcelKey(countyParcelForm(printed, state, county) ?? printed);
  if (!id) return null;
  const form = PARCEL_FORMS[`${state}/${county}`];
  if (!form) return id; // a county not checked yet: as printed, letters and digits
  if (form.test(id)) return id;
  // Duval prints its 10-digit real estate number; the roll adds a trailing "R".
  if (state === "FL" && county === "duval" && /^\d{10}$/.test(id))
    return id + "R";
  // Tarrant prints its 8-digit accounts without their leading zeros ("2899876"). Elsewhere a
  // short number is another register (Wake's 7-digit REID is not a PIN), so no padding.
  if (state === "TX" && county === "tarrant" && /^\d{5,7}$/.test(id))
    return id.padStart(8, "0");
  return null;
}
