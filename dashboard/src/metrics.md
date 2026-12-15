---
title: Metric definitions
---

# Metric definitions

Every number on this site is one of these metrics. They are defined once, in the semantic layer (`dbt/models/semantic`), and this page is written from it.

```js
const metrics = await FileAttachment("data/metrics.json").json();
```

```js
html`<table>
  <thead><tr><th>Metric</th><th>Name in queries</th><th>Definition</th></tr></thead>
  <tbody>${metrics.map(
    (metric) => html`<tr><td>${metric.label}</td><td><code>${metric.name}</code></td><td>${metric.description}</td></tr>`
  )}</tbody>
</table>`
```
