# Configuration Reference

Pista configuration is defined by typed entries in the JVM source. Source definitions and generated inventories are authoritative; this document explains namespaces and safety rules.

## Namespaces

| Namespace | Purpose |
|---|---|
| `spark.pista.*` | Batch execution, SQL files, parameters, processors, output, errors, and metrics |
| `spark.pista.params.*` | Template and typed SQL parameters |
| `spark.pista.output.*` | Output format, path, mode, partition columns, and options |
| `spark.pista.clickhouse.*` | ClickHouse reader/writer and cluster options |
| `spark.pista.doris.*` | Doris reader/writer, connector, transaction, and partition options |
| `spark.pista.meta.*` | Optional connector metadata database |
| `spark.sql.catalog.*` | Spark catalog configuration |
| `spark.sql.catalog.*` | Spark Catalog configuration, including native Iceberg Catalogs |

## SQL input

The batch submitter accepts `spark.pista.pipeline.enabled`, which defaults to `false`.
Pipeline mode accepts exactly one input. Use `spark.pista.sqlFile_` for a SQL file,
`spark.pista.pipeline.input.table` for a Catalog table, or
`spark.pista.pipeline.input.format` for a Spark data source or a registered Pista reader.
A format can use `spark.pista.pipeline.input.path`, a DDL schema in `spark.pista.pipeline.input.schema`,
and source options under `spark.pista.pipeline.input.options.*`.

The pipeline evaluates `spark.pista.pipeline.input.filter` before selecting
`spark.pista.pipeline.input.columns`. Column lists contain comma-separated literal names in
the desired order. Reader-specific metadata and transport probes can occur while creating the input.
Set `spark.pista.pipeline.materialize.path` to materialize the prepared input before processors run.
Pista cleans up its per-job materialization directory when the pipeline exits and logs cleanup failures.

For example, to deliver the `customer_id` column from active rows in a Catalog table to Parquet,
pass the following values as Spark configuration when submitting the Pista batch JAR.

```properties
spark.pista.pipeline.enabled=true
spark.pista.pipeline.input.table=warehouse.sales.customers
spark.pista.pipeline.input.filter=active = true
spark.pista.pipeline.output.columns=customer_id
spark.pista.output.format=parquet
spark.pista.output.path=./active-customer-ids
```

`spark.pista.sqlFile_` selects the SQL file. Template parameters use `spark.pista.params.<name>`. A corresponding `.type` key enables typed Spark parameters.

## Pipeline YAML

Set `spark.pista.pipeline.config` to a `.yaml` or `.yml` file to submit one batch pipeline.
The file selection enables pipeline mode. An explicit `spark.pista.pipeline.enabled=false` is an error with a YAML file.

```yaml
input:
  sqlFile: job.sql
output:
  format: parquet
  path: ./active-customers
  mode: overwrite
  columns: [customer_id]
params:
  min_id: {value: 100, type: int}
```

The final query in `job.sql` can reference `:min_id` using the existing Spark SQL parameter syntax.
Distribute both files to Spark and reference their basenames.

```bash
spark-submit --class com.pista.spark.sql.batch.SparkSQLSubmitter \
  --files pipeline.yaml,job.sql \
  --conf spark.pista.pipeline.config=pipeline.yaml \
  --conf spark.pista.params.min_id=200 \
  pista-assembly/target/pista-2.8.0-SNAPSHOT.jar
```

For each file reference Pista first checks for a readable driver-local file, then tries the
Spark-localized copy when the reference is a plain filename. A relative SQL path resolves from
the driver's working directory. Use distinct file basenames and verify file localization with your
cluster manager.

| Section | Fields |
| --- | --- |
| `input` | One of `sqlFile`, `table` or `format`. With `format`, use `path`, `schema` and `options` as needed. `filter`, `columns` and `materializePath` use the batch pipeline semantics above. |
| `transformation` | `processors` configures and enables the existing processor chain in list order. `stages` configures ordered native Spark MLlib feature stages. |
| `output` | `table` for an existing V2 table, or `format` and `path` for a writer. Also accepts `mode`, `partitionBy`, `columns`, `options` and engine settings under `clickhouse` or `doris`. |
| `params` | Named scalar values or mappings with `value` and optional `type`. Existing FreeMarker and typed SQL parameter rules apply. |

### MLlib feature stages

Use `transformation.stages` to apply native Spark MLlib feature operators as the final
transformation stage. Stages run in list order after configured processors and before output
column selection. Each stage names a supported operator by its Spark MLlib class name and passes
parameters using Spark's native parameter names and types.

```yaml
transformation:
  stages:
    - name: Imputer
      params:
        inputCols: [flux]
        outputCols: [flux_filled]
        strategy: mean
    - name: StringIndexer
      params:
        inputCol: category
        outputCol: category_idx
        handleInvalid: error
    - name: StandardScaler
      params:
        inputCol: flux_filled
        outputCol: flux_scaled
        withMean: true
        withStd: true
    - name: MinMaxScaler
      params:
        inputCol: flux_filled
        outputCol: flux_minmax
```

Supported operators are `Imputer`, `StringIndexer`, `VectorAssembler`, `StandardScaler`, and
`MinMaxScaler`. Spark MLlib transformers are applied directly. Estimators are fitted on the
pipeline input within the current job and then applied to the same job. The pipeline runs without
requiring intermediate materialization or external model files. Spark MLlib validates operator
parameters and schemas.

`StandardScaler` and `MinMaxScaler` scale numeric scalar columns per row while preserving nulls,
which is suitable for direct delivery to supported Pista destinations. `MinMaxScaler` excludes NaN
values when computing bounds while preserving NaN and null outputs. Positive and negative infinity
are not specially supported. If the configured input column is a Spark `Vector` column, they keep
the native Spark MLlib vector behavior. `StandardScaler` defaults to `withMean=true` in Pista for
z-score semantics unless `withMean=false` is configured explicitly; `withStd` keeps the Spark
default of `true`. `VectorAssembler` remains available for vector-valued workflows. Columns
whose output type is Spark `Vector` require an output destination that can represent them, so choose
compatible columns under `output` or convert the values before delivery.

In pipeline mode, data-quality `Observation` is attached after configured processors, MLlib stages,
and output column selection. It is completed by the final output write action, so data-quality
metrics describe the final delivered columns rather than intermediate MLlib actions.

Use non-empty YAML sequences for column, partition, processor and stage lists. Use mappings of scalar
values for provider options. Engine settings use the existing Pista key suffixes, for example
`output.clickhouse.host` maps to `spark.pista.clickhouse.host`. Dotted keys such as
`machine.count` are literal settings within the engine mapping.

Pista settings already present in the Spark session take precedence over YAML values for the same
key. Pista defaults apply when neither source supplies a value. An override of one option preserves
unrelated options from the YAML. The effective input and output selectors must
satisfy the same validation as a Spark configuration-only pipeline. Driver, executor and Catalog
settings remain Spark submission settings. Supply credentials through your deployment's credential
configuration and keep secrets out of distributable files.

## Output

In pipeline mode, `spark.pista.pipeline.output.columns` selects columns after the processor chain and any configured MLlib stages.
The same batch Writer options and mode apply to routed outputs. To write to an existing Spark
DataSource V2 table such as Iceberg, set `spark.pista.pipeline.output.table` instead of the format,
path, and partition options. Table output defaults to `append`. An explicit `overwrite` replaces
all table rows through the Catalog writer. The table supplies the schema and partitioning.

```text
spark.pista.output.format=parquet
spark.pista.output.path=/data/output
spark.pista.output.mode=overwrite
spark.pista.output.partitionBy=partition_date
```

Custom target settings use `spark.pista.output.options.<key>`. Never store real credentials in tracked configuration.

### Iceberg write results

From a JVM application, call `SparkSQLSubmitter.submitIcebergPipeline(spark)` with the configured
Spark session. It accepts the same pipeline settings or YAML for Append and whole-table Overwrite
on an existing Iceberg catalog table. The result contains the qualified table, a write ID, and an
optional 64-bit `snapshotId` for Iceberg time travel while the snapshot is retained.

Pista reserves `snapshot-property.pista.run_id` for this entry point. If the write completes and
the snapshot cannot be identified, the result's `snapshot` contains a lookup diagnostic. Use the
write ID to investigate the completed write before considering a retry.

## Doris overwrite and metadata

`spark.pista.output.mode=overwrite` and `spark.pista.doris.overwrite=true` both select Doris atomic replacement through the Spark connector, including small datasets and `force.jdbc=true` requests. Configure the Doris connector destination with `spark.pista.doris.fenodes`, `spark.pista.doris.database`, and `spark.pista.doris.table`. For overwrite, `spark.pista.output.path` must name that same table; an unqualified table name is resolved within the configured Doris database. Conflicting targets are rejected before metadata registration or Doris preparation. A non-empty `spark.pista.doris.partition.dateValue` selects partition replacement; an empty value selects whole-table replacement. Set these options on the DataFrame's SparkSession before writing, or supply them at submission.

For append, `spark.pista.doris.connector.enable2PC=true` also selects the official Spark connector, even below the 100,000-row JDBC threshold. It passes `doris.sink.enable-2pc=true` to the connector. Set the connector connection and destination settings on the DataFrame's SparkSession. The output path must match the configured database and table. As with JDBC append, an unqualified table name resolves in the `default` database. Use `db.table` when the configured database differs from `default`. These connection settings must identify the intended cluster: matching table names alone does not verify that JDBC and Connector endpoints belong to the same cluster.

Explicit 2PC append with `spark.pista.output.options.force.jdbc=true` is rejected before target writes, transaction cleanup, or metadata registration. Missing connector settings and conflicting target names also fail before these operations. The existing Spark cache/count evaluation may already have run. Overwrite retains its Connector precedence, including when JDBC is forced. With 2PC disabled, ordinary append retains its existing automatic or forced JDBC routing.

When 2PC is enabled and overwrite is not requested, `spark.pista.output.mode` must be `append`. Other modes, including `ignore` and `errorifexists`, are rejected before target writes, transaction cleanup, or metadata registration. With 2PC disabled, their existing routing and mode handling remain unchanged.

On the connector and atomic-overwrite paths, PostgreSQL metadata is optional only when no `spark.pista.meta.*` settings are supplied. Once requested on these paths, all of the following keys are required:

- `spark.pista.meta.host`
- `spark.pista.meta.database`
- `spark.pista.meta.username`
- `spark.pista.meta.password` (the key must exist; an empty value is allowed)
- `spark.pista.doris.clusterName`

`spark.pista.meta.port` defaults to 5432. On these paths, partial configuration, an unavailable configured store, and failed metadata state transitions are errors. Cluster identity alone does not enable PostgreSQL metadata. With 2PC disabled, the small-data or forced JDBC append path does not use this metadata flow. The Doris metadata relation is `public.doris_task_info`.

Explicit 2PC append uses the same optional metadata flow as other Connector writes. When metadata is enabled, reuse the logical cluster, label prefix, target, and partition selector only for retries of the same business task: a successful task identity is skipped without inspecting the new input. Give each distinct business batch a distinct label prefix. A transaction committed before a metadata failure can be written again by a blind retry; reconcile the target first. Two-phase commit alone does not provide cross-run exactly-once delivery.

Existing stores must widen `rdate` and `partition_filter` to `TEXT` before storing selectors or predicates that exceed their old limits. Configure standard PostgreSQL connection environment variables through the deployment's credential provider, then apply the non-destructive migration from the repository root:

```bash
psql --set ON_ERROR_STOP=1 --file sqls/postgre/migrations/doris_task_metadata_text.sql
```

The migration preserves task rows, keys, indexes, triggers, and partition-record foreign keys. Schedule it during a maintenance window because [ALTER TABLE acquires a table lock](https://www.postgresql.org/docs/16/sql-altertable.html). Do not rerun the table-initialization scripts against an existing store; those scripts recreate tables. Applications do not migrate the store automatically. If a selector exceeds a legacy column limit, the error identifies the column, requested character count, and migration path before Doris preparation begins.

## Doris transaction labels

With `spark.pista.doris.connector.enable2PC=true`, each actual connector write derives a fresh runtime label prefix from `spark.pista.doris.labelPrefix`. The prefix is `pista_<16 hexadecimal digest characters>_<32 hexadecimal run ID characters>`. It contains 55 ASCII characters, leaving room for the stage, task-attempt, partition and timestamp suffix added by Connector 25.2.0. The configured prefix still contributes to the stable metadata task key; the random run ID does not.

Transaction queries, visibility checks and failure cleanup use only this invocation's namespace, with a literal prefix-and-separator check on returned labels. A shared configured prefix or a table name in a 2PC URL is not evidence of transaction ownership. Writes no longer abort earlier runs before starting. Reconcile historical transactions by exact transaction ID or allow Doris to expire them according to its configured timeout.

Runtime namespaces isolate transaction control between writes; they do not establish the accepted task-attempt set, safe replay after publication, or cross-run exactly-once delivery. Visibility checks retain their existing treatment of failed attempts within the current run. The non-2PC path is unchanged.

## Error policies

The global policy and SQL, processor, output, and materialization overrides accept `fail-fast` or `continue-on-error`. Continue policies control scheduling only; they do not convert required failures into success.

## Secrets

Passwords, tokens, access keys, complete connection strings, and business SQL literals must come from deployment-managed secrets or environment references. Logs, exceptions, reports, metrics, and manifests must redact them.

## Validation

Configuration changes require tests for defaults, explicit values, invalid input, missing required dependencies, and redaction. Connector configuration also requires real target validation.
