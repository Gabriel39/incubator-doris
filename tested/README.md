# End-to-end histories for Doris PR 72849

These JSON files group the 50 histories exercised locally by connector.
Each history starts with a fresh table. Load one file per suite using the matching regression setting.

| Suite | File | Setting |
| --- | --- | --- |
| test_iceberg_stateful | iceberg.json | icebergHistoryFile |
| test_hive_stateful | hive.json | hiveHistoryFile |
| test_paimon_stateful | paimon.json | paimonHistoryFile |
| test_lance_stateful | lance.json | lanceHistoryFile |

Read [the fixture requirements](https://github.com/apache/doris/blob/8038f5eb09078ad570c3ad79eb66fba382d00f9a/regression-test/framework/STATEFUL.md) first.
These plans include optional Spark, Hive SQL and PyLance actions. The local Hive SQL run used Spark ThriftServer with the same Hive 2 metastore. Native HiveServer2 is unverified.

The files combine the smoke, extended, operations (Paimon) and workload examples with these additional inputs.

- Iceberg seeds 800 to 811 pair sorted and unordered insert and overwrite for each combination of v1, v2, v3 and ORC or Parquet. Inputs include ties, duplicate rows and nulls.
- Paimon seed 612 exercises repeated static appends to an aggregation key with an initial INT maximum.
- Lance seed 812 checks all twelve query types on the same five rows.

The counts in `coverage.json` come from successful executions. Each step contributes one operation name and one extra query. Counts exclude retries, profile queries and repeated reader checks. The histories are sequential. Covering every operation name does not cover every combination.
