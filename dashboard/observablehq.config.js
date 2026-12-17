// Bangchak's pump prices are not shown: its terms allow personal, non-commercial use only (ADR-015).
// EIA asks for an acknowledgment with the publication date; it releases prices every week.
const published = new Date().toLocaleDateString("en-US", {month: "short", year: "numeric"});

export default {
  title: "Thai fuel prices",
  root: "src",
  style: "style.css",
  pages: [
    {name: "Metric definitions", path: "/metrics"}
  ],
  pager: false,
  toc: false,
  search: false,
  footer: `Sources: EPPO, Bank of Thailand, U.S. Energy Information Administration (${published}).`
};
