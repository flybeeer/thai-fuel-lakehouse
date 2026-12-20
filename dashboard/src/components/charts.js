import * as Plot from "npm:@observablehq/plot";
import {html} from "npm:htl";
import {baht, month} from "./format.js";

const PRICE = "var(--series-price)";
const CRUDE = "var(--series-crude)";
const REST = "var(--series-rest)";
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

export const colors = {price: PRICE, crude: CRUDE, rest: REST, neutral: NEUTRAL};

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

// Each bar is one price, split into crude and everything else; the gap is drawn with insets.
export function pumpBars(rows, {width}) {
  const name = "pump_price__bangchak_product_name";
  const price = "pump_price_thb_per_litre";
  const crude = (row) => row[price] - row.pump_margin_over_crude_thb_per_litre;
  const title = (row) =>
    [
      row[name],
      `Pump price: ${baht(row[price])}`,
      `Crude cost: ${baht(crude(row))}`,
      `Taxes, oil fund, refining, margins: ${baht(row.pump_margin_over_crude_thb_per_litre)}`
    ].join("\n");
  return Plot.plot({
    width,
    height: rows.length * 38 + 8,
    marginTop: 4,
    marginBottom: 4,
    marginLeft: 170,
    marginRight: 48,
    x: {domain: [0, Math.max(...rows.map((row) => row[price]))], axis: null},
    y: {label: null, domain: rows.map((row) => row[name]), tickSize: 0, padding: 0.4},
    marks: [
      Plot.barX(rows, {y: name, x1: 0, x2: crude, fill: CRUDE, insetRight: 1}),
      Plot.barX(rows, {y: name, x1: crude, x2: price, fill: REST, insetLeft: 1, rx2: 4}),
      Plot.text(rows, {y: name, x: price, text: (row) => baht(row[price]), dx: 6, textAnchor: "start"}),
      Plot.tip(rows, Plot.pointerY({y: name, x: price, title, anchor: "right"}))
    ]
  });
}
