#!/bin/bash

# Expected input:
# -d (database) target database for dbt

while getopts 'd:' opt
do
  case $opt in
    d) DATABASE=$OPTARG
  esac
done

declare -a SUPPORTED_DATABASES=("bigquery" "databricks" "snowflake" "spark_iceberg")

# set to lower case
DATABASE="$(echo "$DATABASE" | tr '[:upper:]' '[:lower:]')"

if [[ $DATABASE == "all" ]]; then
  DATABASES=( "${SUPPORTED_DATABASES[@]}" )
else
  DATABASES=("$DATABASE")
fi

for db in "${DATABASES[@]}"; do

  if [[ "$db" == "bigquery" || "$db" == "snowflake" || "$db" == "databricks" ]]; then
      echo "Snowplow integration tests: Seeding data"
      dbt seed --target "$db" --full-refresh || exit 1

      if [[ "${REQUIRE_V1_BOOTSTRAP:-false}" == "true" ]]; then
        if [[ -z "${DBT_INITIAL_RUN:-}" || ! -x "${DBT_INITIAL_RUN}" ]]; then
          echo "ERROR: REQUIRE_V1_BOOTSTRAP=true but DBT_INITIAL_RUN is unset or not executable."
          exit 1
        fi
        initial_version=$("${DBT_INITIAL_RUN}" --version 2>&1 || true)
        if ! echo "$initial_version" | grep -Eq "installed:[[:space:]]*1\." || echo "$initial_version" | grep -Eq "^dbt 2\."; then
          echo "ERROR: Expected DBT_INITIAL_RUN to be dbt Core 1.x, got:"
          echo "$initial_version"
          exit 1
        fi
      fi

      echo "Snowplow integration tests: Initial full-refresh run"
      # The v2 jobs resume from a manifest and tables built with dbt v1.
      "${DBT_INITIAL_RUN:-dbt}" run --target "$db" --full-refresh --vars '{snowplow__allow_refresh: true}' || exit 1

      echo "Snowplow integration tests: Incremental continuation run"
      dbt run --target "$db" || exit 1
  fi

  echo "Snowplow normalize integration tests: snakeify case"

  dbt run-operation test_snakeify_case --target "$db" || exit 1

  echo "Snowplow normalize integration tests: normalize events"

  dbt run-operation test_normalize_events --target "$db" || exit 1

  echo "Snowplow normalize integration tests: users table"

  dbt run-operation test_users_table --target "$db" || exit 1

  echo "Snowplow normalize integration tests: All tests passed"

done
