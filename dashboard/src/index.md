---
title: Today
---

# Thai pump prices and the crude oil behind them

What a litre costs at Bangchak today, and how much of that is crude oil. For the average across all brands since 2003, see the [monthly history](./history).

```js
import {colors, fundRate, legend, priceVersusCrude, pumpBars, tile} from "./components/charts.js";
import {baht, day, month, percent, signedPercent} from "./components/format.js";

const pump = await FileAttachment("data/pump_daily.csv").csv({typed: true});
const market = await FileAttachment("data/market_monthly.csv").csv({typed: true});
```

```js
const name = "pump_price__bangchak_product_name";
const price = "pump_price_thb_per_litre";
const withCrude = pump.map((row) => {
  const crude = row[price] - row.pump_margin_over_crude_thb_per_litre;
  return {...row, crude_cost_thb_per_litre: crude, crude_share: crude / row[price]};
});
const latestDay = d3.max(withCrude, (row) => row.metric_time__day);
const firstDay = d3.min(withCrude, (row) => row.metric_time__day);
const today = d3.sort(
  withCrude.filter((row) => +row.metric_time__day === +latestDay),
  (row) => -row[price]
);
const byProduct = d3.group(d3.sort(withCrude, (row) => row.metric_time__day), (row) => row[name]);
const products = today.map((row) => row[name]);
const latestMarket = d3.greatest(market, (row) => row.metric_time__month);
// The oil fund office's files reach the data catalog late, so its latest rate can be older than
// the day shown; every figure that uses it names the day the rate took effect.
const rateFrom = "pump_price__oil_fund_effective_date";
const latestRateFrom = d3.max(withCrude, (row) => row[rateFrom]);
```

```js
const product = view(
  Inputs.select(products, {label: "Product", value: products.includes("Gasohol 95 S EVO") ? "Gasohol 95 S EVO" : products[0]})
);
```

```js
const rows = byProduct.get(product);
const latest = rows.at(-1);
const first = rows[0];
const fundRows = rows.filter((row) => row.pump_oil_fund_thb_per_litre != null);
```

<div class="grid grid-cols-4">
  ${tile("Pump price, THB per litre", baht(latest[price]), day(latest.metric_time__day))}
  ${tile("Change over the period", signedPercent(latest[price] / first[price] - 1), `against ${day(first.metric_time__day)}`)}
  ${tile("Crude share of the price", percent(latest.crude_share), "latest Brent in baht ÷ pump price")}
  ${tile("Brent, USD per barrel", baht(latestMarket?.brent_usd_per_bbl), `average for ${month(latestMarket.metric_time__month)} so far`)}
</div>

<div class="card">
  <h2>Every product on ${day(latestDay)}</h2>
  <h3>THB per litre. Crude cost is the latest Brent spot price in baht, up to about a week old. Taxes are excise and municipal tax from the oil fund office's price structure plus the 7% VAT; the oil fund is its levy per litre, and a dashed end past the price is what the fund pays where it subsidises the fuel. Everything else is refining, marketing margins and the conservation fund. Premium 98 and premium diesel are not in the price structure, so they show crude and the rest only. ${latestRateFrom ? `Oil fund and excise are from the price structure in force from ${day(latestRateFrom)}, the latest one published on the data catalog.` : ""}</h3>
  ${legend([["Crude cost (Brent)", colors.crude], ["Taxes", colors.taxes], ["Oil fund", colors.fund], ["Everything else", colors.rest]])}
  ${resize((width) => pumpBars(today, {width}))}
</div>

<div class="card">
  <h2>${product}: pump price and crude cost</h2>
  <h3>Each day since ${day(firstDay)}, THB per litre. Days before 13 Dec 2026 come from Bangchak's price history page; later days are fetched daily.</h3>
  ${legend([["Pump price", colors.price], ["Crude cost (Brent)", colors.crude]])}
  ${resize((width) => priceVersusCrude(rows, {width, x: "metric_time__day", price, crude: "crude_cost_thb_per_litre", margin: "pump_margin_over_crude_thb_per_litre", when: day, priceLabel: "Pump price", xTicks: rows.length > 60 ? "month" : "day"}))}
</div>

<div class="card">
  <h2>${product}: oil fund levy per litre</h2>
  <h3>${fundRows.length ? `THB per litre under the price structure in force each day since ${day(fundRows[0].metric_time__day)}. Below zero, the fund pays a subsidy. The latest structure on the data catalog took effect on ${day(fundRows.at(-1)[rateFrom])}; later days carry its rate until the Office of the Oil Fuel Fund publishes a newer file there, so the line can be flat while the real rate has changed.` : "The oil fund office's price structure does not list this product."}</h3>
  ${fundRows.length ? resize((width) => fundRate(rows, {width})) : ""}
</div>

## Every day so far

```js
Inputs.table(
  d3.sort(withCrude, (row) => -row.metric_time__day, (row) => row[name]),
  {
    columns: ["metric_time__day", name, price, "crude_cost_thb_per_litre", "pump_taxes_thb_per_litre", "pump_oil_fund_thb_per_litre", rateFrom, "pump_margin_over_crude_thb_per_litre", "crude_share"],
    header: {
      metric_time__day: "Day",
      [name]: "Product",
      [price]: "Pump price",
      crude_cost_thb_per_litre: "Crude cost",
      pump_taxes_thb_per_litre: "Taxes",
      pump_oil_fund_thb_per_litre: "Oil fund",
      [rateFrom]: "Rate from",
      pump_margin_over_crude_thb_per_litre: "Price minus crude",
      crude_share: "Crude share"
    },
    format: {
      metric_time__day: day,
      [price]: baht,
      crude_cost_thb_per_litre: baht,
      pump_taxes_thb_per_litre: baht,
      pump_oil_fund_thb_per_litre: baht,
      [rateFrom]: (value) => (value ? day(value) : "–"),
      pump_margin_over_crude_thb_per_litre: baht,
      crude_share: percent
    },
    select: false
  }
)
```
