// EIA asks for an acknowledgment with the publication date; it releases prices every week.
const published = new Date().toLocaleDateString("en-US", {month: "short", year: "numeric"});

export default {
  title: "Thai fuel prices",
  root: "src",
  style: "style.css",
  pages: [
    {name: "Monthly history", path: "/history"},
    {name: "Metric definitions", path: "/metrics"}
  ],
  pager: false,
  toc: false,
  search: false,
  footer: `Sources: EPPO via data.go.th (DGA Open Government License), Office of the Oil Fuel Fund via the Government Data Catalog (Open Data Common), Bangchak, Bank of Thailand, U.S. Energy Information Administration (${published}).`
};
