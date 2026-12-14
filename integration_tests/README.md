# snowplow-normalize-integration-tests

Integration test suite for the snowplow-normalize dbt package.

When using `ci/profiles.yml` with the `spark_iceberg` target, set `SPARK_SCHEMA` to a prefix reserved for your tests. Cleanup drops tables in every schema that starts with that prefix.

The `./scripts` directory contains one scripts:

- `integration_tests.sh`: This tests the macros of the snowplow-normalize package. It checks the compiled output of the macros to ensure it matches what we expect, but doesn't actually process any data directly.

Run the scripts using:

```bash
bash integration_tests.sh -d {warehouse}
```
