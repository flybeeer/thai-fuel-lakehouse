# A fuel price lakehouse on free tiers, and what went wrong on the way

*Draft.*

In September 2026, a litre of Gasohol 95 cost 39.33 baht in Bangkok on average, and crude oil was
61% of that. To be able to write that sentence, I built a lakehouse: public data sources, Kafka,
Apache Iceberg, dbt, a dashboard, and a server that lets an AI assistant query the result.

I work with Azure Databricks. The platform takes care of storage, scheduling and access control for
me, and I wanted to understand those parts by putting them together myself. I set two rules: an open
stack, and free tiers only. I built it with Claude Code as my pair programmer, and every design
choice is written down in the repository.

This post is about the parts that did not go as planned.

## The short version of the design

1. dlt loads pump prices, the USD/THB rate, Brent and EPPO's monthly history into bronze.
2. Kafka carries market ticks and announced price changes. A consumer writes them to bronze in
   small batches.
3. dbt builds silver and gold on DuckDB. The tables are Iceberg files on Cloud Storage.
4. Dagster defines the assets, and GitHub Actions runs them.
5. Metrics are defined once, for both the dashboard and the AI assistant.

There is no cluster and no catalog service. Each table has exactly one writer, so a catalog would
have been one more thing to run without solving a problem I had.

## One repeated message could have stopped the stream for good

Delivery from Kafka is at least once, so the same event can arrive twice. The design allowed for
that: every event has a deterministic id, and bronze is written with an upsert on it.

The upsert handles an id that is already in the table. It does not handle the same id twice in one
batch. In that case it raises an error before the offsets are committed, the next run reads the
same batch, and it fails again, every time.

This came up while building a later feature, before it happened on real data. The fix is a few
lines that keep the last copy of each id. The lesson is that "idempotent" needs two tests: the same
event in two batches, and the same event twice in one.

## Publish only what passed

dbt runs its tests after it builds a table. If dashboards read that table directly, they can see
bad data before the test fails.

So dbt builds into a DuckDB file that is thrown away. Only when every test has passed are the
tables copied to Iceberg. A failed test changes nothing that anyone reads, and since bronze is the
only state, silver and gold can be rebuilt at any time.

## The scheduler that never started

I scheduled the jobs with GitHub's cron trigger. Manual runs worked. In the first day, not one
scheduled run started, and I did not find out why.

I could not wait for an answer. The pump price API has no history, so a missed day is lost, and the
free Kafka service powers off after a day without traffic. An external cron service now calls
GitHub's API instead. The change was small, because the schedule was never part of the pipeline
itself.

## A password reset that broke something else

After I reset a Kafka password and updated it where it was used, the stream failed with an
authorization error. The jobs do not log in to Kafka with that password. They use a client
certificate, and the reset had most likely replaced that too: the old certificate could still
connect, but it was no longer allowed to do anything. A new certificate solved it.

## The dashboard tool changed under me

My plan said Evidence. By the time I got there, its current version expected a cloud warehouse, and
the template for the older one, which builds a site from files, said it was deprecated. I built the
same test page with the old version and with Observable Framework, compared them, and switched.

The switch cost little, because the dashboard only reads files exported from the metrics layer. It
does not calculate any metric.

## Letting an AI assistant in

The last part is an MCP server, which lets an assistant query the data. An obvious safeguard is to
check that each query is a SELECT. In DuckDB, this counts as one:

```sql
with gone as (delete from prices returning *) select * from gone
```

So the server does not rely on reading the query. Three things do the work:

1. Every column in silver and gold is classified. Only public columns of chosen tables are copied
   into the server's memory. A hidden column cannot be queried, because it is not there.
2. Queries run in a read-only transaction, on a database that cannot reach files or the network.
3. Every call is logged, and an answer that cannot be logged is not given.

One classification is less obvious than the others. Ships broadcast their destination as free text
that the crew types. Anyone with a transmitter can put a sentence in there, and an assistant would
read it. That column is restricted for what it could say to the assistant, not for what it reveals.

## Reading the terms after the site was public

I put the dashboard on a public site first and read the sources' terms second. That was the wrong
order.

1. Yahoo Finance, where Brent came from, does not allow redistribution. Brent now comes from the
   U.S. Energy Information Administration, whose data is in the public domain.
2. EPPO's website policy does not allow derived works or access by script. The same retail prices
   are on Thailand's open data portal under a licence that allows reuse with credit. When I compared
   the two, 10,434 values matched, and the few that did not were wrong in the file I had been using.
3. Bangchak allows personal, non-commercial use only. I kept its pump prices on the site, wrote
   down why, and asked Bangchak for permission. If it says no, the page comes down.

Changing a source took a day each, because every source is one module with its own contract test.
Next time I will read the terms before writing the first loader.

## What it costs

After a week, the tables hold about 9 MB. The scheduled jobs need about 300 minutes of GitHub
Actions a month. By my estimate everything fits into free allowances; the closest limit is the
number of write and list operations on Cloud Storage, not the amount of data.

## What is not finished

1. The AIS ship feed has been unreachable since I built the bridge for it, so the tanker tables are
   empty. I have asked the Norwegian Coastal Administration whether it is still in service.
2. The price alert on LINE is built but has not sent a message yet.
3. Bangchak has not answered yet about its pump prices on the site.
4. EPPO's open data runs two to three months behind, so the latest month on the dashboard is not
   last month.

The code, the decision records and a way to run it on recorded data without any account are in
[the repository](https://github.com/flybeeer/thai-fuel-lakehouse). Please let me know if you would
have done something differently.
