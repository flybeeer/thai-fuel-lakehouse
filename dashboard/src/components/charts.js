import * as Plot from "npm:@observablehq/plot";
import {html} from "npm:htl";
import {baht, day, month} from "./format.js";

const PRICE = "var(--series-price)";
const CRUDE = "var(--series-crude)";
const REST = "var(--series-rest)";
const TAXES = "var(--series-taxes)";
const FUND = "var(--series-fund)";
const NEUTRAL = "var(--theme-foreground-muted)";
const SURFACE = "var(--theme-background-alt)";

export function tile(label, value, note) {
  return html`<div class="card tile"><h3>${label}</h3><div class="value">${value}</div><div class="detail">${note}</div></div>`;
}

export function legend(items) {
  return html`<div class="legend">${items.map(
    ([name, color]) => html`<span><i style="background:${color}"></i>${name}</span>`
  )}</div>`;
}

export const colors = {price: PRICE, crude: CRUDE, rest: REST, taxes: TAXES, fund: FUND, neutral: NEUTRAL};

// xTicks: "day" keeps a daily chart of a few days from ticking every 12 hours; "month" suits
// a daily chart of a year.
const TICK_FORMATS = {day: "%-d %b", month: "%b %Y"};
const axes = (label, xTicks) => [
  Plot.gridY({stroke: "var(--theme-foreground-faintest)", strokeOpacity: 1}),
  Plot.axisY({label, tickSize: 0}),
  Plot.axisX({label: null, tickSize: 0, ...(xTicks ? {ticks: xTicks, tickFormat: TICK_FORMATS[xTicks]} : {})})
];

const pointer = (data, x, y, title) => [
  Plot.ruleX(data, Plot.pointerX({x, stroke: "var(--theme-foreground-muted)"})),
  Plot.tip(data, Plot.pointerX({x, y, title}))
];

// Price and crude cost share a unit, so they share the one axis.
export function priceVersusCrude(
  rows,
  {
    width,
    x = "metric_time__month",
    price = "retail_price_thb_per_litre",
    crude = "retail_crude_cost_thb_per_litre",
    margin = "retail_margin_over_crude_thb_per_litre",
    when = month,
    priceLabel = "Retail price",
    xTicks
  }
) {
  const last = (y) => rows.filter((row) => row[y] != null).slice(-1);
  const line = (y, stroke) => [
    Plot.lineY(rows, {x, y, stroke, strokeWidth: 2, strokeLinejoin: "round", strokeLinecap: "round"}),
    Plot.dot(last(y), {x, y, r: 4, fill: stroke, stroke: SURFACE, strokeWidth: 2}),
    Plot.text(last(y), {x, y, text: (row) => baht(row[y]), dx: 8, textAnchor: "start"})
  ];
  return Plot.plot({
    width,
    height: 320,
    marginRight: 48,
    x: {type: "utc"},
    y: {domain: [0, Math.max(...rows.map((row) => row[price])) * 1.08]},
    marks: [
      ...axes("THB per litre", xTicks),
      ...line(crude, CRUDE),
      ...line(price, PRICE),
      ...pointer(rows, x, price, (row) =>
        [
          when(row[x]),
          `${priceLabel}: ${baht(row[price])}`,
          `Crude cost: ${baht(row[crude])}`,
          `Difference: ${baht(row[margin])}`
        ].join("\n")
      )
    ]
  });
}

export function singleLine(rows, {width, x = "metric_time__month", y, label, stroke, zero = false, height = 220}) {
  const known = rows.filter((row) => row[y] != null);
  return Plot.plot({
    width,
    height,
    marginRight: 48,
    x: {type: "utc"},
    y: {zero, nice: true},
    marks: [
      ...axes(label),
      zero ? Plot.ruleY([0], {stroke: "var(--theme-foreground-muted)"}) : null,
      Plot.lineY(known, {x, y, stroke, strokeWidth: 2, strokeLinejoin: "round", strokeLinecap: "round"}),
      Plot.dot(known.slice(-1), {x, y, r: 4, fill: stroke, stroke: SURFACE, strokeWidth: 2}),
      Plot.text(known.slice(-1), {x, y, text: (row) => baht(row[y]), dx: 8, textAnchor: "start"}),
      ...pointer(known, x, y, (row) => `${month(row[x])}\n${label}: ${baht(row[y])}`)
    ]
  });
}

// Each bar is one price, split into crude, taxes, the oil fund and everything else (refining,
// margins, the conservation fund). Where OFFO lists no structure the bar is crude and the rest.
// A negative oil fund is a subsidy: the parts then add up to more than the price, and the
// hatched end past the price is what the fund pays.
export function pumpBars(rows, {width}) {
  const name = "pump_price__bangchak_product_name";
  const price = "pump_price_thb_per_litre";
  const parts = rows.map((row) => {
    const crude = row[price] - row.pump_margin_over_crude_thb_per_litre;
    const taxes = row.pump_taxes_thb_per_litre ?? 0;
    const fund = row.pump_oil_fund_thb_per_litre ?? 0;
    const levied = Math.max(fund, 0);
    const rest = row[price] - crude - taxes - fund;
    return {
      row,
      crude: [0, crude],
      taxes: [crude, crude + taxes],
      fund: [crude + taxes, crude + taxes + levied],
      rest: [crude + taxes + levied, crude + taxes + levied + rest],
      subsidy: fund < 0 ? [row[price], row[price] - fund] : null,
      end: Math.max(row[price], row[price] - fund)
    };
  });
  const title = ({row}) =>
    [
      row[name],
      `Pump price: ${baht(row[price])}`,
      `Crude cost: ${baht(row[price] - row.pump_margin_over_crude_thb_per_litre)}`,
      `Taxes (excise, VAT): ${baht(row.pump_taxes_thb_per_litre)}`,
      `Oil fund: ${baht(row.pump_oil_fund_thb_per_litre)}${row.pump_oil_fund_thb_per_litre < 0 ? " (subsidy)" : ""}${row.pump_price__oil_fund_effective_date ? `, rate from ${day(row.pump_price__oil_fund_effective_date)}` : ""}`,
      `Refining, margins, other: ${baht(row[price] - (row[price] - row.pump_margin_over_crude_thb_per_litre) - (row.pump_taxes_thb_per_litre ?? 0) - (row.pump_oil_fund_thb_per_litre ?? 0))}`
    ].join("\n");
  const segment = (key, fill, extra = {}) =>
    Plot.barX(parts.filter((part) => part[key] && part[key][1] - part[key][0] > 0), {
      y: (part) => part.row[name],
      x1: (part) => part[key][0],
      x2: (part) => part[key][1],
      fill,
      insetLeft: 1,
      insetRight: 1,
      ...extra
    });
  return Plot.plot({
    width,
    height: rows.length * 38 + 8,
    marginTop: 4,
    marginBottom: 4,
    marginLeft: 170,
    marginRight: 48,
    x: {domain: [0, Math.max(...parts.map((part) => part.end))], axis: null},
    y: {label: null, domain: rows.map((row) => row[name]), tickSize: 0, padding: 0.4},
    marks: [
      segment("crude", CRUDE),
      segment("taxes", TAXES),
      segment("fund", FUND),
      segment("rest", REST, {rx2: 4}),
      segment("subsidy", SURFACE, {stroke: FUND, strokeWidth: 1.5, strokeDasharray: "3,2", rx2: 4}),
      Plot.text(parts, {y: (part) => part.row[name], x: (part) => part.end, text: (part) => baht(part.row[price]), dx: 6, textAnchor: "start"}),
      Plot.tip(parts, Plot.pointerY({y: (part) => part.row[name], x: (part) => part.end, title, anchor: "right"}))
    ]
  });
}

// The oil fund levy per litre of one product per day: a step at each change, zero marked, so a
// subsidy shows below the line.
export function fundRate(rows, {width, x = "metric_time__day", y = "pump_oil_fund_thb_per_litre", height = 220}) {
  const known = rows.filter((row) => row[y] != null);
  return Plot.plot({
    width,
    height,
    marginRight: 48,
    x: {type: "utc"},
    y: {nice: true},
    marks: [
      ...axes("THB per litre", "month"),
      Plot.ruleY([0], {stroke: "var(--theme-foreground-muted)"}),
      Plot.lineY(known, {x, y, stroke: FUND, strokeWidth: 2, curve: "step-after"}),
      Plot.dot(known.slice(-1), {x, y, r: 4, fill: FUND, stroke: SURFACE, strokeWidth: 2}),
      Plot.text(known.slice(-1), {x, y, text: (row) => baht(row[y]), dx: 8, textAnchor: "start"}),
      ...pointer(known, x, y, (row) =>
        [
          day(row[x]),
          `Oil fund: ${baht(row[y])}${row[y] < 0 ? " (subsidy)" : ""}`,
          `Rate from ${day(row.pump_price__oil_fund_effective_date)}`
        ].join("\n")
      )
    ]
  });
}
