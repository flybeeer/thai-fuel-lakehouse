// Shared formatting. Missing values print as a dash, never as zero.
const present = (value) => value !== null && value !== undefined && !Number.isNaN(value);

export const baht = (value) => (present(value) ? value.toFixed(2) : "–");

export const percent = (value) => (present(value) ? `${(value * 100).toFixed(0)}%` : "–");

export const signedPercent = (value) =>
  present(value) ? `${value > 0 ? "+" : value < 0 ? "−" : ""}${Math.abs(value * 100).toFixed(1)}%` : "–";

export const month = (date) =>
  date.toLocaleDateString("en-GB", {month: "short", year: "numeric", timeZone: "UTC"});

export const day = (date) =>
  date.toLocaleDateString("en-GB", {day: "numeric", month: "short", year: "numeric", timeZone: "UTC"});

// "gasohol_95_e10" -> "Gasohol 95 E10"
export const productName = (code) =>
  code
    .split("_")
    .map((word) => (/^(lpg|lsd|[be]\d+)$/.test(word) ? word.toUpperCase() : word[0].toUpperCase() + word.slice(1)))
    .join(" ");
