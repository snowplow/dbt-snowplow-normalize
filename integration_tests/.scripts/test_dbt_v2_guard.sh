#!/usr/bin/env bash
set -euo pipefail

# Verifies snowplow_utils.check_dbt_v2_support() registration, hook ordering, runtime checks,
# and zero macro schema warnings on dbt v2 (Fusion) — and optionally dbt Core 1.x when DBT_V1_BIN
# is set — without requiring warehouse credentials or touching caller's target/ directory.
DBT_BIN="${DBT_BIN:-dbt}"
DBT_V1_BIN="${DBT_V1_BIN:-}"
DBT_V1_TARGET="${DBT_V1_TARGET:-databricks_hive_explicit}"
SKIP_DEPS="${SKIP_DEPS:-false}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
INTEGRATION_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
REPO_ROOT="$(cd "$INTEGRATION_DIR/.." && pwd)"
cd "$INTEGRATION_DIR"

TMP_DIR=$(mktemp -d)
trap 'rm -rf "$TMP_DIR"' EXIT

cat <<'EOF' > "$TMP_DIR/profiles.yml"
integration_tests:
  target: snowflake_valid
  outputs:
    postgres_unsupported:
      type: postgres
      host: localhost
      user: dummy_user
      pass: dummy_pass
      port: 5432
      dbname: dummy_db
      schema: dummy_schema
      threads: 1

    redshift_unsupported:
      type: redshift
      host: localhost
      user: dummy_user
      pass: dummy_pass
      port: 5439
      dbname: dummy_db
      schema: dummy_schema
      threads: 1

    databricks_hive_default:
      type: databricks
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    databricks_hive_explicit:
      type: databricks
      catalog: hive_metastore
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    databricks_hive_mixed_case:
      type: databricks
      catalog: "  HIVE_METASTORE  "
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    databricks_spark_catalog:
      type: databricks
      catalog: spark_catalog
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    databricks_uc:
      type: databricks
      catalog: unity_dest_catalog
      host: dummy.cloud.databricks.com
      http_path: /sql/1.0/warehouses/dummy
      token: dummy_token
      schema: dummy_schema
      threads: 1

    snowflake_valid:
      type: snowflake
      account: dummy_account
      user: dummy_user
      password: dummy_password
      role: dummy_role
      database: dummy_db
      warehouse: dummy_wh
      schema: dummy_schema
      threads: 1

    bigquery_valid:
      type: bigquery
      method: oauth
      project: dummy_project
      location: US
      schema: dummy_schema
      threads: 1
EOF

if [ "$SKIP_DEPS" != "true" ]; then
  "$DBT_BIN" deps --profiles-dir "$TMP_DIR"
fi

GUARD_HOOK_FILE="$TMP_DIR/guard_hook_code.txt"

for parse_target in snowflake_valid bigquery_valid databricks_uc; do
  echo "=== Guard test: verify hook registration, ordering, and zero dbt1506 warnings ($parse_target) ==="
  PARSE_TARGET="$TMP_DIR/target_parse_$parse_target"
  set +e
  PARSE_OUT=$(DATABRICKS_TEST_CATALOG="unity_source_catalog" "$DBT_BIN" parse --profiles-dir "$TMP_DIR" --target-path "$PARSE_TARGET" --target "$parse_target" 2>&1)
  PARSE_STATUS=$?
  set -e
  if [ "$PARSE_STATUS" -ne 0 ]; then
    echo "FAIL [dbt parse ($parse_target)]: exited $PARSE_STATUS"
    echo "$PARSE_OUT"
    exit 1
  fi
  if [[ "$PARSE_OUT" == *"dbt1506"* ]]; then
    echo "FAIL [dbt1506 schema check ($parse_target)]: found macro schema validation warning:"
    echo "$PARSE_OUT"
    exit 1
  fi

  python3 - "$PARSE_TARGET/manifest.json" "$parse_target" "$GUARD_HOOK_FILE" <<'PY'
import json, pathlib, sys

manifest = json.loads(pathlib.Path(sys.argv[1]).read_text())
target_name = sys.argv[2]
guard_hook_out = pathlib.Path(sys.argv[3])
nodes = manifest.get("nodes", {})

prefix = "operation.snowplow_normalize.snowplow_normalize-on-run-start-"
on_run_start_ops = sorted(
    (
        (int(key.removeprefix(prefix)), key, node)
        for key, node in nodes.items()
        if key.startswith(prefix)
    ),
    key=lambda item: item[0],
)
assert len(on_run_start_ops) == 3, (
    f"Expected 3 on-run-start hooks, found {len(on_run_start_ops)}: "
    f"{[(i, k, n.get('raw_code')) for i, k, n in on_run_start_ops]}"
)

expected_order = [
    "license_check",
    "snowplow_utils.check_dbt_v2_support",
    "snowplow_delete_from_manifest",
]
for idx, expected_token in enumerate(expected_order):
    hook_idx, unique_id, node = on_run_start_ops[idx]
    raw_code = node.get("raw_code") or ""
    assert expected_token in raw_code, (
        f"Expected hook index {idx} ({unique_id}) to call '{expected_token}', got: {raw_code!r}"
    )

guard_node = on_run_start_ops[1][2]
guard_code = guard_node.get("raw_code") or ""
for required_fragment in (
    "package_name='snowplow_normalize'",
    "manifest_relation=ref('snowplow_normalize_incremental_manifest')",
    "supported_warehouses=['snowflake', 'bigquery', 'databricks']",
    "source_catalog=var('snowplow__databricks_catalog', 'hive_metastore')",
):
    assert required_fragment in guard_code, (
        f"Expected check_dbt_v2_support hook to include {required_fragment!r}, got: {guard_code!r}"
    )

guard_deps = guard_node.get("depends_on", {}).get("nodes", [])
assert "model.snowplow_normalize.snowplow_normalize_incremental_manifest" in guard_deps, (
    f"Expected check_dbt_v2_support hook to depend on snowplow_normalize_incremental_manifest, got: {guard_deps}"
)

guard_hook_out.write_text(guard_code)

end_prefix = "operation.snowplow_normalize.snowplow_normalize-on-run-end-"
on_run_end_ops = [
    node.get("raw_code") or ""
    for key, node in nodes.items()
    if key.startswith(end_prefix)
]
assert any(
    "snowplow__grant_schema_usage" in code and "snowplow__grant_schemas" in code
    for code in on_run_end_ops
), (
    f"Expected on-run-end grant hook to honor snowplow__grant_schema_usage and snowplow__grant_schemas, got: {on_run_end_ops}"
)

print(f"PASS [hook order, manifest ref, grant hook, zero dbt1506 ({target_name})]: " + " -> ".join(expected_order))
PY
done

make_test_project() {
  local project_dir="$1"
  local model_block="${2:-}"
  local extra_flags="${3:-}"

  mkdir -p "$project_dir/dbt_packages/snowplow_normalize/macros"
  for item in models macros data tests; do
    if [ -e "$INTEGRATION_DIR/$item" ]; then
      ln -s "$INTEGRATION_DIR/$item" "$project_dir/$item"
    fi
  done
  for pkg in "$INTEGRATION_DIR"/dbt_packages/*; do
    if [ -e "$pkg" ]; then
      pkg_name="$(basename "$pkg")"
      if [ "$pkg_name" = "snowplow_normalize" ]; then
        continue
      fi
      pkg_target="$(cd "$pkg" && pwd -P)"
      ln -s "$pkg_target" "$project_dir/dbt_packages/$pkg_name"
    fi
  done

  # Mirror snowplow_normalize in TMP_DIR so the guard runner executes inside snowplow_normalize's
  # package var scope (matching on-run-start) without mutating the repository.
  for item in dbt_project.yml models docs selectors.yml; do
    if [ -e "$REPO_ROOT/$item" ]; then
      ln -s "$REPO_ROOT/$item" "$project_dir/dbt_packages/snowplow_normalize/$item"
    fi
  done
  for m in "$REPO_ROOT"/macros/*; do
    if [ -e "$m" ]; then
      ln -s "$m" "$project_dir/dbt_packages/snowplow_normalize/macros/$(basename "$m")"
    fi
  done

  # Invoke the exact check_dbt_v2_support expression registered in snowplow_normalize's on-run-start.
  {
    echo '{% macro _test_run_normalize_dbt_v2_guard() %}'
    cat "$GUARD_HOOK_FILE"
    echo ''
    echo '{% endmacro %}'
  } > "$project_dir/dbt_packages/snowplow_normalize/macros/_test_run_normalize_dbt_v2_guard.sql"

  python3 - "$INTEGRATION_DIR/dbt_project.yml" "$project_dir/dbt_project.yml" "$model_block" "$extra_flags" <<'PY'
import pathlib, sys
src, dst, block, extra_flags = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]), sys.argv[3], sys.argv[4]
text = src.read_text()
if block:
    anchor = "\nmodels:\n"
    assert text.count(anchor) == 1, f"Expected unique models anchor in {src}"
    text = text.replace(anchor, "\nmodels:\n" + block + "\n", 1)
if extra_flags:
    flags_anchor = "\nflags:\n"
    assert text.count(flags_anchor) == 1, f"Expected unique flags anchor in {src}"
    text = text.replace(flags_anchor, "\nflags:\n" + extra_flags + "\n", 1)
dst.write_text(text)
PY
}

BASE_RUNNER_DIR="$TMP_DIR/runner_base"
make_test_project "$BASE_RUNNER_DIR"

CASE_NUM=0

assert_fails_with() {
  local label="$1"
  local target_name="$2"
  local catalog_env="$3"
  local experimental_env="$4"
  local expected_substring="$5"
  local project_dir="${6:-$BASE_RUNNER_DIR}"
  local dbt_bin="${7:-$DBT_BIN}"

  CASE_NUM=$((CASE_NUM + 1))
  local target_dir="$TMP_DIR/target_$CASE_NUM"

  echo "=== Guard test (expect fail): $label ==="
  set +e
  output=$(DATABRICKS_TEST_CATALOG="$catalog_env" DBT_ALLOW_EXPERIMENTAL_ADAPTERS="$experimental_env" "$dbt_bin" run-operation snowplow_normalize._test_run_normalize_dbt_v2_guard --project-dir "$project_dir" --profiles-dir "$TMP_DIR" --target-path "$target_dir" --target "$target_name" 2>&1)
  status=$?
  set -e

  if [ "$status" -eq 0 ]; then
    echo "FAIL [$label]: expected guard to fail, but it exited 0"
    echo "$output"
    exit 1
  fi

  if [[ "$output" != *"$expected_substring"* ]]; then
    echo "FAIL [$label]: expected error containing: $expected_substring"
    echo "Actual output:"
    echo "$output"
    exit 1
  fi

  echo "PASS [$label]"
}

assert_passes() {
  local label="$1"
  local target_name="$2"
  local catalog_env="$3"
  local project_dir="${4:-$BASE_RUNNER_DIR}"
  local dbt_bin="${5:-$DBT_BIN}"

  CASE_NUM=$((CASE_NUM + 1))
  local target_dir="$TMP_DIR/target_$CASE_NUM"

  echo "=== Guard test (expect pass): $label ==="
  set +e
  output=$(DATABRICKS_TEST_CATALOG="$catalog_env" DBT_ALLOW_EXPERIMENTAL_ADAPTERS="false" "$dbt_bin" run-operation snowplow_normalize._test_run_normalize_dbt_v2_guard --project-dir "$project_dir" --profiles-dir "$TMP_DIR" --target-path "$target_dir" --target "$target_name" 2>&1)
  status=$?
  set -e

  if [ "$status" -ne 0 ]; then
    echo "FAIL [$label]: expected guard to pass, exited $status"
    echo "$output"
    exit 1
  fi

  echo "PASS [$label]"
}

# 1. Unsupported warehouses (Postgres & Redshift)
assert_fails_with \
  "Postgres unsupported on dbt v2 (with experimental adapter enabled)" \
  "postgres_unsupported" \
  "" \
  "true" \
  "Snowplow Error: dbt v2 (Fusion) is not currently supported by snowplow_normalize on 'postgres'. Supported warehouses on dbt v2 are Snowflake, BigQuery, and Databricks (Unity Catalog only)."

assert_fails_with \
  "Redshift unsupported on dbt v2" \
  "redshift_unsupported" \
  "" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is not currently supported by snowplow_normalize on 'redshift'. Supported warehouses on dbt v2 are Snowflake, BigQuery, and Databricks (Unity Catalog only)."

# 2. Databricks catalog checks (profile catalog & snowplow__databricks_catalog)
assert_fails_with \
  "Databricks omitted target catalog with valid UC source" \
  "databricks_hive_default" \
  "unity_source_catalog" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_normalize"

assert_fails_with \
  "Databricks explicit hive_metastore target with UC source" \
  "databricks_hive_explicit" \
  "unity_source_catalog" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_normalize"

assert_fails_with \
  "Databricks mixed-case/whitespace HIVE_METASTORE target with UC source" \
  "databricks_hive_mixed_case" \
  "unity_source_catalog" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_normalize"

assert_fails_with \
  "Databricks spark_catalog target with UC source" \
  "databricks_spark_catalog" \
  "unity_source_catalog" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_normalize"

assert_fails_with \
  "Databricks UC target with hive_metastore source" \
  "databricks_uc" \
  "hive_metastore" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_normalize"

assert_fails_with \
  "Databricks UC target with spark_catalog source" \
  "databricks_uc" \
  "spark_catalog" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_normalize"

assert_fails_with \
  "Databricks UC target with literal none source" \
  "databricks_uc" \
  "none" \
  "false" \
  "Snowplow Error: dbt v2 (Fusion) is only supported on Databricks with Unity Catalog in snowplow_normalize"

# 3. Model-level +database override checks
make_test_project "$TMP_DIR/override_hive_manifest" \
"  snowplow_normalize:
    base:
      manifest:
        +database: hive_metastore"

assert_fails_with \
  "Databricks UC profile + UC source with +database: hive_metastore on manifest" \
  "databricks_uc" \
  "unity_source_catalog" \
  "false" \
  "snowplow_normalize_incremental_manifest (hive_metastore)" \
  "$TMP_DIR/override_hive_manifest"

make_test_project "$TMP_DIR/override_spark_scratch" \
"  snowplow_normalize:
    base:
      scratch:
        +database: spark_catalog"

assert_fails_with \
  "Databricks UC profile + UC source with +database: spark_catalog on scratch models" \
  "databricks_uc" \
  "unity_source_catalog" \
  "false" \
  "snowplow_normalize_base_events_this_run (spark_catalog)" \
  "$TMP_DIR/override_spark_scratch"

# 4. Valid supported warehouse passes
assert_passes \
  "Databricks UC target with distinct UC source" \
  "databricks_uc" \
  "unity_source_catalog"

assert_passes \
  "Databricks UC target with identical UC source" \
  "databricks_uc" \
  "unity_dest_catalog"

assert_passes \
  "Snowflake supported on dbt v2" \
  "snowflake_valid" \
  ""

assert_passes \
  "BigQuery supported on dbt v2" \
  "bigquery_valid" \
  ""

# 5. Optional dbt Core 1.x validation (no-op + zero snowplow_normalize macro schema warnings)
if [ -n "$DBT_V1_BIN" ]; then
  V1_RUNNER_DIR="$TMP_DIR/runner_v1"
  make_test_project "$V1_RUNNER_DIR" "" "  validate_macro_args: true"
  # Core 1.x checks installed package count against packages.yml/package-lock.yml.
  python3 - "$V1_RUNNER_DIR/dbt_packages" "$V1_RUNNER_DIR/package-lock.yml" <<'PY'
import pathlib, sys
pkgs_dir, lock_path = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
lines = ["packages:"]
for p in sorted(pkgs_dir.iterdir()):
    if p.is_dir():
        lines.append(f"  - local: {p}")
        lines.append(f"    name: {p.name}")
lines.append("sha1_hash: local-guard-test")
lock_path.write_text("\n".join(lines) + "\n")
PY

  echo "=== Guard test: dbt Core 1.x zero macro schema warnings ($DBT_V1_TARGET) ==="
  set +e
  V1_PARSE_OUT=$(DATABRICKS_TEST_CATALOG="hive_metastore" "$DBT_V1_BIN" parse --project-dir "$V1_RUNNER_DIR" --profiles-dir "$TMP_DIR" --target-path "$TMP_DIR/target_v1_parse" --target "$DBT_V1_TARGET" 2>&1)
  V1_PARSE_STATUS=$?
  set -e
  if [ "$V1_PARSE_STATUS" -ne 0 ]; then
    echo "FAIL [dbt Core 1.x parse]: exited $V1_PARSE_STATUS"
    echo "$V1_PARSE_OUT"
    exit 1
  fi
  if [[ "$V1_PARSE_OUT" == *"has an invalid type"* ]] || [[ "$V1_PARSE_OUT" == *"not a valid type"* ]] || [[ "$V1_PARSE_OUT" == *"Invalid value for"* ]]; then
    echo "FAIL [dbt Core 1.x parse]: unexpected macro schema warning found:"
    echo "$V1_PARSE_OUT"
    exit 1
  fi
  echo "PASS [dbt Core 1.x zero macro schema warnings]"

  assert_passes \
    "dbt Core 1.x is a no-op on $DBT_V1_TARGET with hive_metastore" \
    "$DBT_V1_TARGET" \
    "hive_metastore" \
    "$V1_RUNNER_DIR" \
    "$DBT_V1_BIN"
fi

echo "All dbt v2 guard checks passed."
