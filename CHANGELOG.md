# Changelog - pyspark-data-toolkit

All significant changes to this project will be documented in this file.

The format follows the guidelines from [Keep a Changelog](https://keepachangelog.com/en/1.0.0/)
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---
## [0.1.0] - 2025-08-08
### Added
- **Audit Utilities** (`audit_utils`)
  - Add control columns (`add_control_columns`)
  - Validate control columns (`validate_control_columns`)
  - Add audit trail columns (`add_audit_trail_columns`)
  - Check row duplicates (`check_row_duplicates`)

- **DataFrame Utilities** (`dataframe_utils`)
  - Column renaming, selection, addition
  - Repartition and caching helper
  - Explode array columns
  - Transform nested key/value columns

- **Datetime Utilities** (`datetime_utils`)
  - Safe parsing to `date` and `timestamp`
  - Timezone conversion
  - Flexible date formatting
  - Native date validation

- **Delta Lake Utilities** (`delta_table_utils`)
  - Write, merge, replace, optimize, vacuum
  - Z-Order optimization helper
  - Partition overwrite with `replace_where`

- **Diff Utilities** (`diff_utils`)
  - Compare DataFrames (`diff_dataframes`)
  - Compare schemas (`diff_schemas`)
  - Summarize differences (`summarize_diff`)
  - Tag row-level changes (`tag_row_changes`)

- **JSON Utilities** (`json_utils`)
  - Extract fields from JSON columns
  - Flatten nested JSON structures
  - Infer JSON schema dynamically
  - UDF-based JSON extraction

- **Normalization Utilities** (`normalization_utils`)
  - String normalization (remove accents, trim, lowercase)
  - Column name normalization
  - Safe string-to-double conversion

- **Profiling Utilities** (`profiling_utils`)
  - Null analysis
  - Numeric statistics
  - Outlier detection
  - Schema change detection
  - Cardinality profiling
  - Duplicate counting

- **Schema Utilities** (`schema_utils`)
  - Apply schema from dict specification
  - Cast columns by schema definition
  - Validate DataFrame schema

- **Union Utilities** (`union_utils`)
  - Union multiple DataFrames with schema alignment
  - Merge JSON/dict/list objects

- **Window Utilities** (`window_utils`)
  - Get latest record per key (`get_latest_records`)
  - Drop duplicates keeping latest (`drop_duplicates_keep_latest`)

### Notes
- First public release.
- Designed for modular imports — only load the modules you need.
- Compatible with Python >= 3.8, PySpark >= 3.0.