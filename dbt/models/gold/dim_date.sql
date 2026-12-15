-- One row per day from the start of EPPO's history to today. MetricFlow joins on it as its time
-- spine, for metrics that compare a period with an earlier one.
select
    cast(calendar_days.generated_at as date) as date_day,
    cast(date_trunc('month', calendar_days.generated_at) as date) as month_start,
    cast(date_part('year', calendar_days.generated_at) as integer) as calendar_year
from
    generate_series(timestamp '2003-01-01', cast(current_date as timestamp), interval 1 day)
        as calendar_days (generated_at)
