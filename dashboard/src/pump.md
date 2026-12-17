---
title: Pump prices
---

# Bangchak pump prices

```js
import {colors, legend, pumpBars} from "./components/charts.js";
import {baht, day} from "./components/format.js";

const pump = await FileAttachment("data/pump_daily.csv").csv({typed: true});
```

```js
const name = "pump_price__bangchak_product_name";
const latestDay = d3.max(pump, (row) => row.metric_time__day);
const firstDay = d3.min(pump, (row) => row.metric_time__day);
const today = d3.sort(
  pump.filter((row) => +row.metric_time__day === +latestDay),
  (row) => -row.pump_price_thb_per_litre
);
```

<div class="card">
  <h2>Prices on ${day(latestDay)}</h2>
  <h3>THB per litre. Crude cost is the latest Brent spot price in baht, up to about a week old; the rest covers taxes, the oil fund, refining and retail margins.</h3>
  ${legend([["Crude cost (Brent)", colors.crude], ["Everything else", colors.rest]])}
  ${resize((width) => pumpBars(today, {width}))}
</div>

## Every day so far

Bangchak's prices cannot be fetched for past days, so this history starts on ${day(firstDay)}, the first day of collection.

```js
Inputs.table(
  d3.sort(pump, (row) => -row.metric_time__day, (row) => row[name]),
  {
    columns: ["metric_time__day", name, "pump_price_thb_per_litre", "pump_margin_over_crude_thb_per_litre"],
    header: {
      metric_time__day: "Day",
      [name]: "Product",
      pump_price_thb_per_litre: "Pump price",
      pump_margin_over_crude_thb_per_litre: "Price minus crude"
    },
    format: {
      metric_time__day: day,
      pump_price_thb_per_litre: baht,
      pump_margin_over_crude_thb_per_litre: baht
    },
    select: false
  }
)
```
