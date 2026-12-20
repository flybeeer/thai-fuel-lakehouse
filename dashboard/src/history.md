---
title: Monthly history
---

# Monthly history since 2003

What a litre cost in Bangkok each month, across all brands, and how much of that was crude oil. EPPO publishes these averages two to three months after the month ends.

```js
import {colors, legend, priceVersusCrude, singleLine, tile} from "./components/charts.js";
import {baht, month, percent, productName, signedPercent} from "./components/format.js";

const retail = await FileAttachment("data/retail_monthly.csv").csv({typed: true});
const market = await FileAttachment("data/market_monthly.csv").csv({typed: true});
```

```js
// A product that left the market keeps rows for a year, with only last year's price to compare.
const sold = retail.filter((row) => row.retail_price_thb_per_litre != null);
const latestMonth = d3.max(sold, (row) => row.metric_time__month);
const byProduct = d3.group(sold, (row) => row.product);
const isOnSale = (code) => +byProduct.get(code).at(-1).metric_time__month === +latestMonth;
// Products still on sale come first.
const products = d3.sort(byProduct.keys(), (code) => !isOnSale(code), (code) => code);
```

```js
const product = view(
  Inputs.select(products, {
    label: "Product",
    value: byProduct.has("gasohol_95_e10") ? "gasohol_95_e10" : products[0],
    format: (code) => productName(code) + (isOnSale(code) ? "" : ` (until ${month(byProduct.get(code).at(-1).metric_time__month)})`)
  })
);
```

```js
const rows = byProduct.get(product);
const latest = rows.at(-1);
const latestMarket = market.find((row) => +row.metric_time__month === +latest.metric_time__month);
```

<div class="grid grid-cols-4">
  ${tile("Retail price, THB per litre", baht(latest.retail_price_thb_per_litre), month(latest.metric_time__month))}
  ${tile("Change on the year", signedPercent(latest.retail_price_yoy_change), "against the same month a year earlier")}
  ${tile("Crude share of the price", percent(latest.crude_share_of_retail_price), "Brent in baht ÷ retail price")}
  ${tile("Brent, USD per barrel", baht(latestMarket?.brent_usd_per_bbl), `at ${baht(latestMarket?.usd_thb_rate)} THB per USD`)}
</div>

<div class="card">
  <h2>${productName(product)}: retail price and crude cost</h2>
  <h3>Monthly average, THB per litre.</h3>
  ${legend([["Retail price", colors.price], ["Crude cost (Brent)", colors.crude]])}
  ${resize((width) => priceVersusCrude(rows, {width}))}
</div>

<div class="card">
  <h2>${productName(product)}: what is left after crude</h2>
  <h3>Retail price minus crude cost, THB per litre: taxes, the oil fund, refining and retail margins together. Below zero, the pump price did not even cover crude.</h3>
  ${resize((width) => singleLine(rows, {width, y: "retail_margin_over_crude_thb_per_litre", label: "THB per litre", stroke: colors.rest, zero: true}))}
</div>

<div class="grid grid-cols-2">
  <div class="card">
    <h2>Brent crude</h2>
    <h3>Monthly average of Europe Brent spot prices. The last month may be incomplete.</h3>
    ${resize((width) => singleLine(market, {width, y: "brent_usd_per_bbl", label: "USD per barrel", stroke: colors.crude}))}
  </div>
  <div class="card">
    <h2>US dollar in baht</h2>
    <h3>Monthly average of the Bank of Thailand reference rate.</h3>
    ${resize((width) => singleLine(market, {width, y: "usd_thb_rate", label: "THB per USD", stroke: colors.neutral}))}
  </div>
</div>

## The numbers

```js
Inputs.table(rows.toReversed(), {
  columns: [
    "metric_time__month",
    "retail_price_thb_per_litre",
    "retail_crude_cost_thb_per_litre",
    "retail_margin_over_crude_thb_per_litre",
    "crude_share_of_retail_price",
    "retail_price_yoy_change"
  ],
  header: {
    metric_time__month: "Month",
    retail_price_thb_per_litre: "Retail price",
    retail_crude_cost_thb_per_litre: "Crude cost",
    retail_margin_over_crude_thb_per_litre: "Price minus crude",
    crude_share_of_retail_price: "Crude share",
    retail_price_yoy_change: "On the year"
  },
  format: {
    metric_time__month: month,
    retail_price_thb_per_litre: baht,
    retail_crude_cost_thb_per_litre: baht,
    retail_margin_over_crude_thb_per_litre: baht,
    crude_share_of_retail_price: percent,
    retail_price_yoy_change: signedPercent
  },
  select: false
})
```
