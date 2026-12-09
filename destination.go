// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pgvector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-pgvector/destination"
	"github.com/conduitio/conduit-connector-pgvector/internal"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// Destination writes embedding records into a pgvector table. Each record is
// upserted by its stable key (chunk_id) so redelivery under at-least-once
// converges to a single row (Invariant 3; see design doc §6).
type Destination struct {
	sdk.UnimplementedDestination

	config       destination.Config
	getTableName destination.TableFn

	conn *pgx.Conn

	// checkedTables caches the templated (per-record) tables whose text,
	// chunk-index and legacy-row checks already passed. Write is single-threaded.
	checkedTables map[string]struct{}
}

func (d *Destination) Config() sdk.DestinationConfig {
	return &d.config
}

// NewDestination returns the pgvector destination wrapped with the SDK's
// default destination middleware.
func NewDestination() sdk.Destination {
	return sdk.DestinationWithMiddleware(&Destination{})
}

// Open connects to the target database and performs fail-fast dimension
// validation: for a statically-named target table it reads the vector column's
// declared dimension and refuses to start if it does not match the configured
// embedding dimension (Invariant 6; design doc §5). A templated (per-record)
// table name cannot be introspected at startup, so validation for that case is
// deferred to the per-record guard in Write, and the deferral is logged rather
// than hidden.
func (d *Destination) Open(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, d.config.URL)
	if err != nil {
		return internal.NewCodedError(internal.CodeConnectionFailed, "failed to connect to the target database").
			WithConfigPath("url").
			WithSuggestion("verify the database is reachable and the credentials in \"url\" are correct").
			Wrapping(err)
	}
	d.conn = conn

	d.getTableName, err = d.config.TableFunction()
	if err != nil {
		return internal.NewCodedError(internal.CodeInvalidConfig, "invalid table name or table template").
			WithConfigPath("table").
			Wrapping(err)
	}

	// Register pgvector's `vector` type with this connection's type map so a
	// formatted vector literal binds as a text-encoded `vector` parameter. This
	// makes the upsert rely on the prepared-statement's parameter OIDs (which
	// Postgres reports as the real column types) rather than fragile SQL-cast
	// type inference, and avoids a hard dependency on a pgvector-specific pgx
	// client library.
	d.registerVectorType(ctx)

	if d.config.Sweep.AllowStale {
		sdk.Logger(ctx).Warn().
			Str("config", "sweep.allowStale").
			Msg("sweep.allowStale is set: the stale-chunk sweep is OFF, an update that shrinks a document leaves its obsolete chunks in the table, retrievable and wrong; not for new pipelines")
	}

	if table, ok := d.staticTable(); ok {
		return d.validateDimension(ctx, table)
	}

	sdk.Logger(ctx).Warn().
		Str("table", d.config.Table).
		Msg("target table is templated (resolved per record); deferring vector dimension validation to the per-record write guard; the text-column, chunk-index-column and legacy-row (pgvector.legacy_rows_unindexed) checks run on the first write to each resolved table, while the key-column and source_key-column checks have no backstop — a missing key or source_key column surfaces as a raw Postgres error on first write instead of a coded one")
	return nil
}

// registerVectorType looks up pgvector's `vector` type OID and registers it on
// the connection with a text codec, so a formatted vector literal (a Go string)
// encodes correctly for a `vector` column. If pgvector is not installed the OID
// lookup returns no rows; registration is skipped and a clear pgx encode error
// surfaces at write time for any vector column (static tables are already
// caught earlier by validateDimension).
func (d *Destination) registerVectorType(ctx context.Context) {
	var oid uint32
	err := d.conn.QueryRow(ctx, `SELECT oid FROM pg_type WHERE typname = $1`, internal.PgVectorTypeName).Scan(&oid)
	if err != nil {
		sdk.Logger(ctx).Warn().Err(err).
			Msg("could not resolve the pgvector 'vector' type OID; vector binding falls back to default pgx encoding")
		return
	}
	d.conn.TypeMap().RegisterType(&pgtype.Type{
		Name:  internal.PgVectorTypeName,
		OID:   oid,
		Codec: pgtype.TextCodec{},
	})
}

// validateDimension is the canonical fail-fast check. It distinguishes a
// missing table, a missing/wrong-typed vector column, and a true dimension
// mismatch, and returns a coded, actionable error naming both the table's
// dimension and the configured dimension for the mismatch case.
func (d *Destination) validateDimension(ctx context.Context, table string) error {
	exists, err := internal.TableExists(ctx, d.conn, table)
	if err != nil {
		return internal.NewCodedError(internal.CodeConnectionFailed, "failed to introspect the target table").
			WithConfigPath("table").
			Wrapping(err)
	}
	if !exists {
		return internal.NewCodedError(internal.CodeTargetTableMissing,
			fmt.Sprintf("target table %q does not exist or is not visible to the connection role", table)).
			WithConfigPath("table").
			WithSuggestion(fmt.Sprintf("create the table, e.g. CREATE TABLE %s (%s text PRIMARY KEY, %s vector(%d), %s jsonb%s)",
				internal.QuoteTable(table), internal.QuoteIdent(d.config.KeyColumn),
				internal.QuoteIdent(d.config.VectorColumn), d.config.Dimension,
				metadataColumnForHint(d.config.MetadataColumn), sourceKeyColumnForHint(d.config.SourceKeyColumn)))
	}

	info, err := internal.GetVectorColumnInfo(ctx, d.conn, table, d.config.VectorColumn)
	if err != nil {
		if errors.Is(err, internal.ErrColumnNotFound) {
			return internal.NewCodedError(internal.CodeVectorColumnMissing,
				fmt.Sprintf("vector column %q does not exist on table %q", d.config.VectorColumn, table)).
				WithConfigPath("vectorColumn").
				WithSuggestion(fmt.Sprintf("add the column, e.g. ALTER TABLE %s ADD COLUMN %s vector(%d)",
					internal.QuoteTable(table), internal.QuoteIdent(d.config.VectorColumn), d.config.Dimension))
		}
		return internal.NewCodedError(internal.CodeConnectionFailed, "failed to introspect the target vector column").
			WithConfigPath("vectorColumn").
			Wrapping(err)
	}

	if info.TypeName != internal.PgVectorTypeName {
		return internal.NewCodedError(internal.CodeVectorColumnTypeMismatch,
			fmt.Sprintf("column %q on table %q is of type %q, not pgvector %q",
				d.config.VectorColumn, table, info.TypeName, internal.PgVectorTypeName)).
			WithConfigPath("vectorColumn").
			WithSuggestion("point \"vectorColumn\" at a column declared as vector(N), or install the pgvector extension and recreate the column")
	}

	if info.Dimension == internal.DimensionUnspecified {
		sdk.Logger(ctx).Warn().
			Str("table", table).
			Str("column", d.config.VectorColumn).
			Msg("target vector column has no declared dimension; skipping strict startup validation (per-record dimension guard still applies)")
		return nil
	}

	// Invariant 6: never silently write a mismatched vector. A dimension
	// mismatch is a coded, actionable startup failure — not a first-upsert
	// surprise, and never a silent truncate/pad.
	if info.Dimension != d.config.Dimension {
		return internal.NewCodedError(internal.CodeVectorDimensionMismatch,
			fmt.Sprintf("configured embedding dimension %d does not match target column %q.%q dimension %d",
				d.config.Dimension, table, d.config.VectorColumn, info.Dimension)).
			WithConfigPath("dimension").
			WithSuggestion(fmt.Sprintf("set \"dimension\" to %d to match the table, or point \"table\" at a vector(%d) column, or migrate with ALTER TABLE %s ALTER COLUMN %s TYPE vector(%d)",
				info.Dimension, d.config.Dimension,
				internal.QuoteTable(table), internal.QuoteIdent(d.config.VectorColumn), d.config.Dimension))
	}

	// The upsert uses ON CONFLICT (keyColumn), which requires a single-column
	// unique/PK constraint on that column. Verify it at Open so a missing
	// constraint fails fast with an actionable error rather than failing every
	// upsert at execute time. Only checkable for static tables (same deferral
	// as the dimension check for templated tables).
	hasUnique, err := internal.HasSingleColumnUniqueConstraint(ctx, d.conn, table, d.config.KeyColumn)
	if err != nil {
		return internal.NewCodedError(internal.CodeConnectionFailed, "failed to introspect the key column's constraints").
			WithConfigPath("keyColumn").
			Wrapping(err)
	}
	if !hasUnique {
		return internal.NewCodedError(internal.CodeMissingUniqueConstraint,
			fmt.Sprintf("key column %q on table %q has no single-column unique or primary-key constraint to back ON CONFLICT upserts", d.config.KeyColumn, table)).
			WithConfigPath("keyColumn").
			WithSuggestion(fmt.Sprintf("add a constraint, e.g. ALTER TABLE %s ADD PRIMARY KEY (%s), or point \"keyColumn\" at an existing unique/PK column",
				internal.QuoteTable(table), internal.QuoteIdent(d.config.KeyColumn)))
	}

	// Invariant 6 / design doc §5: source_key population depends on the
	// column existing. Fail fast at Open (for static tables) rather than on
	// every upsert/delete, mirroring the vector/key column checks above.
	if d.config.SourceKeyColumn != "" {
		exists, err := internal.ColumnExists(ctx, d.conn, table, d.config.SourceKeyColumn)
		if err != nil {
			return internal.NewCodedError(internal.CodeConnectionFailed, "failed to introspect the source_key column").
				WithConfigPath("sourceKeyColumn").
				Wrapping(err)
		}
		if !exists {
			return internal.NewCodedError(internal.CodeSourceKeyColumnMissing,
				fmt.Sprintf("source_key column %q does not exist on table %q", d.config.SourceKeyColumn, table)).
				WithConfigPath("sourceKeyColumn").
				WithSuggestion(fmt.Sprintf(
					"add the column, e.g. ALTER TABLE %s ADD COLUMN %s text, and consider CREATE INDEX ON %s (%s) for delete performance; or set \"sourceKeyColumn\" to \"\" to disable source_key population (not recommended: reopens the orphan gap fixed by design doc §5)",
					internal.QuoteTable(table), internal.QuoteIdent(d.config.SourceKeyColumn),
					internal.QuoteTable(table), internal.QuoteIdent(d.config.SourceKeyColumn)))
		}
	}

	if err := d.validateTextAndChunkColumns(ctx, table); err != nil {
		return err
	}

	sdk.Logger(ctx).Info().
		Str("table", table).
		Str("column", d.config.VectorColumn).
		Int("dimension", info.Dimension).
		Msg("vector dimension and key-column constraint validated against target table")
	return nil
}

// validateTextAndChunkColumns checks the optional text column and the chunk
// index column, then (with the sweep on) refuses to start while the table holds
// rows the sweep cannot classify.
func (d *Destination) validateTextAndChunkColumns(ctx context.Context, table string) error {
	if d.config.TextColumn != "" {
		ok, err := internal.ColumnExists(ctx, d.conn, table, d.config.TextColumn)
		if err != nil {
			return internal.NewCodedError(internal.CodeConnectionFailed, "failed to introspect the text column").
				WithConfigPath("textColumn").Wrapping(err)
		}
		if !ok {
			return internal.NewCodedError(internal.CodeTextColumnMissing,
				fmt.Sprintf("text column %q does not exist on table %q", d.config.TextColumn, table)).
				WithConfigPath("textColumn").
				WithSuggestion(fmt.Sprintf("add the column, e.g. ALTER TABLE %s ADD COLUMN %s text, or clear \"textColumn\" to not store the chunk text",
					internal.QuoteTable(table), internal.QuoteIdent(d.config.TextColumn)))
		}
	}

	if d.config.ChunkIndexColumn == "" {
		return nil
	}
	ok, err := internal.ColumnExists(ctx, d.conn, table, d.config.ChunkIndexColumn)
	if err != nil {
		return internal.NewCodedError(internal.CodeConnectionFailed, "failed to introspect the chunk index column").
			WithConfigPath("chunkIndexColumn").Wrapping(err)
	}
	if !ok {
		return internal.NewCodedError(internal.CodeChunkIndexColumnMissing,
			fmt.Sprintf("chunk index column %q does not exist on table %q", d.config.ChunkIndexColumn, table)).
			WithConfigPath("chunkIndexColumn").
			WithSuggestion(fmt.Sprintf("add the column, e.g. ALTER TABLE %s ADD COLUMN %s int, then backfill existing rows (the connector will print the statement); or set \"sweep.allowStale\" to true and clear \"chunkIndexColumn\" to accept stale chunks (not recommended)",
				internal.QuoteTable(table), internal.QuoteIdent(d.config.ChunkIndexColumn)))
	}
	if !d.config.SweepEnabled() {
		return nil
	}
	return d.checkLegacyRows(ctx, table)
}

// checkLegacyRows refuses to open while rows with a source key and a NULL chunk
// index exist. The sweep never deletes such rows (it cannot tell which chunk
// of the document they are), so they would stay stale after the first shrink:
// fail closed and print a deterministic backfill (chunk ids are
// "{source_key}:{index}").
func (d *Destination) checkLegacyRows(ctx context.Context, table string) error {
	t := internal.QuoteTable(table)
	sk := internal.QuoteIdent(d.config.SourceKeyColumn)
	ci := internal.QuoteIdent(d.config.ChunkIndexColumn)
	id := internal.QuoteIdent(d.config.KeyColumn)

	var n int64
	err := d.conn.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s WHERE %s IS NOT NULL AND %s IS NULL`, t, sk, ci)).Scan(&n)
	if err != nil {
		return internal.NewCodedError(internal.CodeConnectionFailed, "failed to check the table for rows without a chunk index").
			WithConfigPath("chunkIndexColumn").Wrapping(err)
	}
	if n == 0 {
		return nil
	}

	// The pattern the backfill relies on: id = source_key || ':' || digits.
	parseable := fmt.Sprintf(`left(%[1]s::text, length(%[2]s) + 1) = %[2]s || ':' AND substring(%[1]s::text from length(%[2]s) + 2) ~ '^[0-9]{1,9}$'`, id, sk)
	backfill := fmt.Sprintf(`UPDATE %s SET %s = substring(%s::text from length(%s) + 2)::int WHERE %s IS NOT NULL AND %s IS NULL AND %s`,
		t, ci, id, sk, sk, ci, parseable)

	msg := fmt.Sprintf("table %q has %d row(s) with a source key and no chunk index; the stale-chunk sweep never deletes them, so they would stay stale after a document shrinks", table, n)
	rows, qerr := d.conn.Query(ctx, fmt.Sprintf(`SELECT %s::text FROM %s WHERE %s IS NOT NULL AND %s IS NULL AND NOT (%s) ORDER BY 1 LIMIT 10`, id, t, sk, ci, parseable))
	if qerr == nil {
		var odd []string
		for rows.Next() {
			var v string
			if rows.Scan(&v) == nil {
				odd = append(odd, v)
			}
		}
		rows.Close()
		if len(odd) > 0 {
			msg += fmt.Sprintf("; rows whose id is not \"<source_key>:<index>\" and need a manual decision (delete or set the index by hand), first %d: %s", len(odd), strings.Join(odd, ", "))
		}
	}
	return internal.NewCodedError(internal.CodeLegacyRowsUnindexed, msg).
		WithConfigPath("chunkIndexColumn").
		WithSuggestion("run this backfill, then restart: " + backfill + "; or set \"sweep.allowStale\" to true to accept stale chunks (not recommended)")
}

// Write upserts embedding records and deletes tombstones.
//
// Every record is decoded and validated before anything is sent. The first
// record that fails validation stops preparation: the records before it are
// written (in one transaction, with the stale-chunk sweeps) and Write returns
// n = the number written together with that record's coded error. The SDK acks
// batch[:n] and nacks batch[n:] with that one error, so an acked record always
// durably landed (Invariants 1 and 3) and nothing is silently lost.
//
// What the operator sees for a bad record (for example a NaN vector): with the
// default DLQ policy the pipeline stops on it, and after a restart it stops on
// the same record again until it is fixed or removed. With a DLQ window and
// threshold above zero, the bad record is dead-lettered and so are the valid
// records behind it in the batch, each carrying the bad record's error; they
// were not written. The SDK acks a prefix only, so this destination cannot
// write them and report the bad record separately. See ConduitIO/conduit#3757.
// A failed transaction commits nothing and returns n = 0.
func (d *Destination) Write(ctx context.Context, recs []opencdc.Record) (int, error) {
	plan := &writePlan{batch: &pgx.Batch{}, sweeps: make(map[sweepKey]int)}

	valid := 0
	var prepErr error
	for _, rec := range recs {
		if err := d.prepare(ctx, plan, rec); err != nil {
			prepErr = err
			break
		}
		valid++
	}

	if valid > 0 {
		if err := d.commit(ctx, plan); err != nil {
			return 0, err
		}
	}
	return valid, prepErr
}

// sweepKey identifies one document in one table.
type sweepKey struct{ table, sourceKey string }

// writePlan accumulates the statements for the valid prefix of a Write call.
type writePlan struct {
	batch *pgx.Batch
	// sweeps maps a document to the chunk count of the last upsert in this
	// call; a later tombstone for the same document removes the entry.
	sweeps map[sweepKey]int
	// order keeps sweep execution deterministic (first-seen order).
	order []sweepKey
}

// prepare validates rec and queues its statement(s) on the plan. It queues
// nothing when it returns an error.
func (d *Destination) prepare(ctx context.Context, plan *writePlan, rec opencdc.Record) error {
	table, err := d.getTableName(rec)
	if err != nil {
		return internal.NewCodedError(internal.CodeInvalidConfig, "failed to resolve target table for record").
			WithConfigPath("table").
			Wrapping(err)
	}

	// Templated tables cannot be checked at Open. Fail closed: check each
	// resolved table before its first write and refuse, with the same coded
	// errors as Open, rather than sweep around rows it cannot classify.
	if _, static := d.staticTable(); !static {
		if err := d.checkTemplatedTable(ctx, table); err != nil {
			return err
		}
	}

	switch rec.Operation {
	case opencdc.OperationCreate, opencdc.OperationSnapshot, opencdc.OperationUpdate:
		count, err := d.queueUpsert(plan.batch, table, rec)
		if err != nil {
			return err
		}
		if count >= 0 {
			k := sweepKey{table: table, sourceKey: rec.Metadata[d.config.SourceKeyMetadataKey]}
			if _, seen := plan.sweeps[k]; !seen {
				plan.order = append(plan.order, k)
			}
			plan.sweeps[k] = count
		}
	case opencdc.OperationDelete:
		if err := d.queueDelete(plan.batch, table, rec); err != nil {
			return err
		}
		if d.config.SourceKeyColumn != "" {
			// The tombstone removes every chunk of the document, so a sweep
			// queued by an earlier upsert in this call has nothing left to do.
			delete(plan.sweeps, sweepKey{table: table, sourceKey: rec.Metadata[d.config.SourceKeyMetadataKey]})
		}
	default:
		return internal.NewCodedError(internal.CodeWriteFailed,
			fmt.Sprintf("unsupported record operation %q", rec.Operation))
	}
	return nil
}

// checkTemplatedTable runs the Open-time text/chunk-index/legacy-row checks for
// a table resolved from a template, once per table (successes are cached).
func (d *Destination) checkTemplatedTable(ctx context.Context, table string) error {
	if _, ok := d.checkedTables[table]; ok {
		return nil
	}
	if err := d.validateTextAndChunkColumns(ctx, table); err != nil {
		return err
	}
	if d.checkedTables == nil {
		d.checkedTables = make(map[string]struct{})
	}
	d.checkedTables[table] = struct{}{}
	return nil
}

// commit runs the plan's statements and the stale-chunk sweeps in ONE explicit
// transaction. Invariant 5 (spirit): the upsert of a document's new chunks and
// the delete of its obsolete chunks commit together or not at all, so a crash
// or error between them cannot leave the document half-updated.
func (d *Destination) commit(ctx context.Context, plan *writePlan) error {
	// guard: sweep-same-tx tests=TestSweep_DeleteFailureRollsBackUpsert
	tx, err := d.conn.Begin(ctx)
	if err != nil {
		return internal.NewCodedError(internal.CodeWriteFailed, "failed to begin the write transaction").Wrapping(err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }() // no-op after Commit

	nStatements := plan.batch.Len()
	for _, k := range plan.order {
		count, ok := plan.sweeps[k]
		if !ok {
			continue
		}
		// Rows with a NULL chunk index never match (NULL >= n is not true) and
		// are therefore never deleted: the sweep cannot classify them.
		plan.batch.Queue(fmt.Sprintf("DELETE FROM %s WHERE %s = $1 AND %s IS NOT NULL AND %s >= $2",
			internal.QuoteTable(k.table), internal.QuoteIdent(d.config.SourceKeyColumn),
			internal.QuoteIdent(d.config.ChunkIndexColumn), internal.QuoteIdent(d.config.ChunkIndexColumn)),
			k.sourceKey, count)
	}

	br := tx.SendBatch(ctx, plan.batch)
	for i := 0; i < plan.batch.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			what := "upsert/delete"
			if i >= nStatements {
				what = "stale-chunk sweep"
			}
			return internal.NewCodedError(internal.CodeWriteFailed,
				fmt.Sprintf("failed to execute %s statement %d; the transaction was rolled back and nothing was written", what, i)).
				Wrapping(err)
		}
	}
	if err := br.Close(); err != nil {
		return internal.NewCodedError(internal.CodeWriteFailed, "failed to finish the write batch").Wrapping(err)
	}
	if err := tx.Commit(ctx); err != nil {
		return internal.NewCodedError(internal.CodeWriteFailed, "failed to commit the write transaction").Wrapping(err)
	}
	return nil
}

func (d *Destination) Teardown(ctx context.Context) error {
	if d.conn != nil {
		return d.conn.Close(ctx) //nolint:wrapcheck // close error surfaced verbatim.
	}
	return nil
}

// queueUpsert builds the idempotent upsert:
//
//	INSERT INTO <table> (<key>, <vector>[, <metadata>])
//	VALUES ($1, $2::vector[, $3::jsonb])
//	ON CONFLICT (<key>) DO UPDATE SET <vector> = EXCLUDED.<vector>[, <metadata> = EXCLUDED.<metadata>]
//
// Keying the conflict on the stable chunk_id and replacing the whole
// vector+metadata pair in one statement is what makes redelivery converge to a
// single, consistent row (Invariant 3; design doc §6).
//
// It returns the document's chunk count when a stale-chunk sweep must follow
// the upsert, or -1 when none applies.
func (d *Destination) queueUpsert(batch *pgx.Batch, table string, rec opencdc.Record) (int, error) {
	key, err := d.resolveID(rec)
	if err != nil {
		return -1, err
	}

	payload, err := structuredPayload(rec)
	if err != nil {
		return -1, err
	}

	raw, ok := payload[d.config.VectorField]
	if !ok {
		return -1, internal.NewCodedError(internal.CodeMissingVectorField,
			fmt.Sprintf("record payload has no field %q carrying the embedding vector", d.config.VectorField)).
			WithConfigPath("vectorField").
			WithSuggestion("ensure the upstream embedding processor writes the vector to this payload field")
	}

	vec, err := internal.ParseVector(raw)
	if err != nil {
		return -1, internal.NewCodedError(internal.CodeMissingVectorField,
			fmt.Sprintf("field %q is not a valid embedding vector", d.config.VectorField)).
			WithConfigPath("vectorField").
			Wrapping(err)
	}

	// Per-record dimension guard (backstop to the startup check, and the only
	// dimension check available for templated tables). Invariant 6: refuse a
	// mismatched vector rather than let pgvector reject or silently coerce it.
	// This runs before source_key resolution below so a bad vector is always
	// reported as a dimension error, not masked by a missing-source_key one.
	if len(vec) != d.config.Dimension {
		return -1, internal.NewCodedError(internal.CodeVectorDimensionMismatch,
			fmt.Sprintf("record vector has dimension %d but the connector is configured for dimension %d", len(vec), d.config.Dimension)).
			WithConfigPath("dimension").
			WithSuggestion("ensure the embedding model's output dimension matches \"dimension\"")
	}

	// Invariant 6: a NaN or infinite element is refused here, per record, before
	// anything is written. Postgres rejects such a vector, which used to fail
	// the whole batch; now only this record (and the ones after it, see Write)
	// is nacked.
	if i, bad := internal.FirstNonFinite(vec); bad {
		return -1, internal.NewCodedError(internal.CodeVectorNotFinite,
			fmt.Sprintf("record vector element %d is NaN or infinite", i)).
			WithConfigPath("vectorField").
			WithSuggestion("fix the embedding source: NaN/Inf usually means a failed or overflowing embedding call")
	}

	// No SQL casts: the prepared statement's parameter OIDs (the real column
	// types — vector, jsonb) drive encoding. The vector type is registered on
	// the connection in Open; jsonb is handled by pgx's built-in codec.
	cols := []string{internal.QuoteIdent(d.config.KeyColumn), internal.QuoteIdent(d.config.VectorColumn)}
	args := []any{key, internal.FormatVector(vec)}
	setClauses := []string{fmt.Sprintf("%s = EXCLUDED.%s",
		internal.QuoteIdent(d.config.VectorColumn), internal.QuoteIdent(d.config.VectorColumn))}

	if d.config.MetadataColumn != "" {
		metaJSON, err := buildMetadata(rec)
		if err != nil {
			return -1, err
		}
		cols, args, setClauses = appendColumn(cols, args, setClauses, d.config.MetadataColumn, metaJSON)
	}

	// Design doc §5: every upsert writes the source_key column so a later
	// delete can fan out to every chunk row derived from that source record,
	// regardless of how the chunk count has changed since. Required (not
	// best-effort) whenever the column is enabled — a silently-skipped
	// source_key would leave this row unreachable by a future delete's
	// fan-out match, reopening the exact orphan gap this closes.
	if d.config.SourceKeyColumn != "" {
		sourceKey, err := d.resolveSourceKey(rec)
		if err != nil {
			return -1, err
		}
		cols, args, setClauses = appendColumn(cols, args, setClauses, d.config.SourceKeyColumn, sourceKey)
	}

	if d.config.TextColumn != "" {
		text, err := d.resolveText(payload)
		if err != nil {
			return -1, err
		}
		cols, args, setClauses = appendColumn(cols, args, setClauses, d.config.TextColumn, text)
	}

	count := -1
	if d.config.ChunkIndexColumn != "" {
		idx, cnt, err := d.resolveChunk(rec)
		if err != nil {
			return -1, err
		}
		if idx >= 0 {
			cols, args, setClauses = appendColumn(cols, args, setClauses, d.config.ChunkIndexColumn, idx)
		}
		if d.config.SweepEnabled() {
			count = cnt
		}
	}

	placeholders := make([]string, len(args))
	for i := range args {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
	}

	query := fmt.Sprintf(
		"INSERT INTO %s (%s) VALUES (%s) ON CONFLICT (%s) DO UPDATE SET %s",
		internal.QuoteTable(table),
		strings.Join(cols, ", "),
		strings.Join(placeholders, ", "),
		internal.QuoteIdent(d.config.KeyColumn),
		strings.Join(setClauses, ", "),
	)
	batch.Queue(query, args...)
	return count, nil
}

// resolveText returns the chunk text from the payload field TextField. It must
// be a string: a missing or non-string value is a coded error, never an empty
// column (invariant 6).
func (d *Destination) resolveText(payload map[string]any) (string, error) {
	v, ok := payload[d.config.TextField]
	if !ok {
		return "", internal.NewCodedError(internal.CodeMissingTextField,
			fmt.Sprintf("record payload has no field %q carrying the chunk text", d.config.TextField)).
			WithConfigPath("textField").
			WithSuggestion("set \"textField\" to the payload field the chunking processor writes (default \"text\"), or clear \"textColumn\"")
	}
	text, ok := v.(string)
	if !ok {
		return "", internal.NewCodedError(internal.CodeMissingTextField,
			fmt.Sprintf("payload field %q is %T, expected a string", d.config.TextField, v)).
			WithConfigPath("textField")
	}
	return text, nil
}

// resolveChunk reads the chunk index and count from record metadata. It returns
// idx -1 when there is no index to store. With the sweep on, both are required:
// without the count a shrinking update would leave stale chunks, so the record
// is refused (fail closed) with ai.vector_missing_chunk_count.
func (d *Destination) resolveChunk(rec opencdc.Record) (idx, count int, err error) {
	idx, count = -1, -1
	rawIdx, hasIdx := rec.Metadata[d.config.ChunkIndexMetadataKey]
	rawCnt, hasCnt := rec.Metadata[d.config.ChunkCountMetadataKey]
	sweep := d.config.SweepEnabled()

	if sweep && (!hasIdx || rawIdx == "" || !hasCnt || rawCnt == "") {
		return -1, -1, internal.NewCodedError(internal.CodeMissingChunkCount,
			fmt.Sprintf("record has no %q / %q metadata; without the chunk count an update that shrinks a document leaves stale chunks in the table",
				d.config.ChunkIndexMetadataKey, d.config.ChunkCountMetadataKey)).
			WithConfigPath("chunkCountMetadataKey").
			WithSuggestion("upgrade the ai.chunk processor to a release that emits ai.chunk.count, or set \"sweep.allowStale\" to true to accept stale chunks (not recommended)")
	}
	if hasIdx && rawIdx != "" {
		n, perr := strconv.Atoi(rawIdx)
		if perr != nil || n < 0 {
			return -1, -1, internal.NewCodedError(internal.CodeInvalidChunkMetadata,
				fmt.Sprintf("%q is %q, expected a non-negative integer", d.config.ChunkIndexMetadataKey, rawIdx)).
				WithConfigPath("chunkIndexMetadataKey")
		}
		idx = n
	}
	if sweep {
		n, perr := strconv.Atoi(rawCnt)
		if perr != nil || n < 1 || idx >= n {
			return -1, -1, internal.NewCodedError(internal.CodeInvalidChunkMetadata,
				fmt.Sprintf("%q is %q with chunk index %d, expected an integer >= 1 greater than the index", d.config.ChunkCountMetadataKey, rawCnt, idx)).
				WithConfigPath("chunkCountMetadataKey")
		}
		count = n
	}
	return idx, count, nil
}

// appendColumn appends a column/value pair to the running upsert's column
// list, argument list, and ON CONFLICT SET clauses. Extracted so queueUpsert's
// optional columns (metadata, source_key) stay in lockstep with each other
// without hand-counting placeholder positions.
func appendColumn(cols []string, args []any, setClauses []string, column string, value any) ([]string, []any, []string) {
	quoted := internal.QuoteIdent(column)
	cols = append(cols, quoted)
	args = append(args, value)
	setClauses = append(setClauses, fmt.Sprintf("%s = EXCLUDED.%s", quoted, quoted))
	return cols, args, setClauses
}

// queueDelete removes every row derived from a tombstone's source record.
//
// When source_key population is enabled (the default), the delete matches on
// SourceKeyColumn rather than the record's own key: chunk count can vary per
// source record across updates (a document that shrinks produces fewer
// chunks), so "delete the chunk_id this record happens to carry" would leave
// prior chunks — from a chunk count that has since changed — orphaned in the
// table. Matching on source_key removes every chunk ever derived from that
// source record in one statement (design doc §5).
//
// When source_key population is disabled (SourceKeyColumn == ""), this falls
// back to a delete-by-id match — the slice-1 behavior, which is orphan-prone
// and documented as such in the README.
func (d *Destination) queueDelete(batch *pgx.Batch, table string, rec opencdc.Record) error {
	if d.config.SourceKeyColumn != "" {
		sourceKey, err := d.resolveSourceKey(rec)
		if err != nil {
			return err
		}
		query := fmt.Sprintf("DELETE FROM %s WHERE %s = $1",
			internal.QuoteTable(table), internal.QuoteIdent(d.config.SourceKeyColumn))
		batch.Queue(query, sourceKey)
		return nil
	}

	key, err := d.resolveID(rec)
	if err != nil {
		return err
	}
	query := fmt.Sprintf("DELETE FROM %s WHERE %s = $1",
		internal.QuoteTable(table), internal.QuoteIdent(d.config.KeyColumn))
	batch.Queue(query, key)
	return nil
}

// resolveID returns the upsert/delete conflict key (the stable chunk_id).
// The chunking processor's metadata contract (config.IDMetadataKey, default
// "ai.chunk.id") is authoritative when present on the record; otherwise the
// record's own Key is used (slice-1 behavior), so records written outside the
// chunking pipeline still work unmodified.
func (d *Destination) resolveID(rec opencdc.Record) (any, error) {
	if d.config.IDMetadataKey != "" {
		if v, ok := rec.Metadata[d.config.IDMetadataKey]; ok && v != "" {
			return v, nil
		}
	}
	return extractKey(rec)
}

// resolveSourceKey extracts the source record's key from metadata
// (config.SourceKeyMetadataKey, set by the chunking processor as
// ai.chunk.source_key and preserved by the embedding processor). It is
// required whenever source_key population is enabled: without it, neither the
// upsert can populate the delete-matching column nor can a delete resolve its
// fan-out, so a missing value is a coded error — never a silent skip that
// would reopen the orphan gap design doc §5 closes.
func (d *Destination) resolveSourceKey(rec opencdc.Record) (string, error) {
	v, ok := rec.Metadata[d.config.SourceKeyMetadataKey]
	if !ok || v == "" {
		return "", internal.NewCodedError(internal.CodeMissingSourceKey,
			fmt.Sprintf("record has no %q metadata to derive the source_key delete-fan-out column", d.config.SourceKeyMetadataKey)).
			WithConfigPath("sourceKeyMetadataKey").
			WithSuggestion("ensure the upstream chunking processor tags records with source_key metadata, or set \"sourceKeyColumn\" to \"\" to disable source_key population and fall back to delete-by-id (not recommended: reopens the orphan gap fixed by design doc §5)")
	}
	return v, nil
}

// staticTable returns the configured table name and true when it is a static
// identifier (not a Go template), the case that can be dimension-validated at
// startup.
func (d *Destination) staticTable() (string, bool) {
	t := d.config.Table
	if strings.HasPrefix(t, "{{") || strings.HasSuffix(t, "}}") {
		return "", false
	}
	if strings.TrimSpace(t) == "" {
		return "", false
	}
	return t, true
}

// extractKey derives the upsert/delete key (the stable chunk_id) from the
// record key. It accepts a raw key (used verbatim as text) or structured data
// (the configured key field, or a lone field). A record with no usable key is a
// coded error rather than a silent skip (Invariant 3: no silent drop).
func extractKey(rec opencdc.Record) (any, error) {
	switch k := rec.Key.(type) {
	case opencdc.RawData:
		if len(k.Bytes()) == 0 {
			return nil, missingKeyErr()
		}
		return string(k.Bytes()), nil
	case opencdc.StructuredData:
		if len(k) == 0 {
			return nil, missingKeyErr()
		}
		if len(k) == 1 {
			for _, v := range k {
				return v, nil
			}
		}
		// Multiple key fields but no single obvious chunk_id: serialize
		// deterministically so redelivery still converges to one conflict key.
		b, err := json.Marshal(k)
		if err != nil {
			return nil, internal.NewCodedError(internal.CodeMissingKey, "failed to serialize composite record key").Wrapping(err)
		}
		return string(b), nil
	case nil:
		return nil, missingKeyErr()
	default:
		return nil, missingKeyErr()
	}
}

func missingKeyErr() error {
	return internal.NewCodedError(internal.CodeMissingKey,
		"record has no key to use as the upsert conflict target (chunk_id)").
		WithSuggestion("ensure the record carries a stable key (e.g. the chunk_id set by the chunking processor)")
}

// structuredPayload returns the record's after-payload as a map, JSON-decoding
// raw payloads. An embedding processor emits structured payloads; raw JSON is
// accepted defensively.
func structuredPayload(rec opencdc.Record) (map[string]any, error) {
	switch p := rec.Payload.After.(type) {
	case opencdc.StructuredData:
		return p, nil
	case opencdc.RawData:
		if len(p.Bytes()) == 0 {
			return map[string]any{}, nil
		}
		m := make(map[string]any)
		if err := json.Unmarshal(p.Bytes(), &m); err != nil {
			return nil, internal.NewCodedError(internal.CodeMissingVectorField, "failed to decode record payload as JSON").Wrapping(err)
		}
		return m, nil
	case nil:
		return map[string]any{}, nil
	default:
		return nil, internal.NewCodedError(internal.CodeMissingVectorField,
			fmt.Sprintf("unexpected payload type %T", rec.Payload.After))
	}
}

// buildMetadata serializes the record metadata to a JSON object for the JSONB
// metadata column. Slice 1 writes the full OpenCDC metadata map; configurable
// field selection and typed mapping is a later slice.
func buildMetadata(rec opencdc.Record) ([]byte, error) {
	md := rec.Metadata
	if md == nil {
		md = opencdc.Metadata{}
	}
	b, err := json.Marshal(md)
	if err != nil {
		return nil, internal.NewCodedError(internal.CodeWriteFailed, "failed to serialize record metadata to JSON").Wrapping(err)
	}
	return b, nil
}

// metadataColumnForHint returns a metadata column name to use in a CREATE TABLE
// hint, defaulting to "metadata" when metadata writes are disabled so the hint
// is still valid, illustrative SQL.
func metadataColumnForHint(col string) string {
	if col == "" {
		return "metadata"
	}
	return col
}

// sourceKeyColumnForHint returns the trailing ", <col> text" clause to append
// to a CREATE TABLE hint when source_key population is enabled, or "" when
// disabled so the hint doesn't suggest a column the connector won't write to.
func sourceKeyColumnForHint(col string) string {
	if col == "" {
		return ""
	}
	return fmt.Sprintf(", %s text", col)
}
