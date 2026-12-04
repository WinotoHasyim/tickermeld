# TickerMeld

I'm using GCS here mostly to show the object-storage part of a data stack where dlt writes Parquet files there before loading native BigQuery raw tables. Honest tradeoff tho, for five symbols and these small batch jobs I'd probably skip GCS in a real production decision and load straight into BigQuery, since dlt already uses load jobs and the extra bucket adds duplicate storage etc. GCS only really earns its place if I later use those files for another processing engine, or it has non tabular data, or hit api rate limit/putting load in production OLTP database.
