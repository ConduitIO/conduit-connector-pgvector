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
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-pgvector/internal"
	"github.com/conduitio/conduit-connector-pgvector/test"
	"github.com/jackc/pgx/v5"
	"github.com/matryer/is"
)

// These tests need the pgvector Postgres (see test/docker-compose.yml, or
// PGVECTOR_TEST_URL); they skip when it is unreachable.

var vec4 = []float32{0.1, 0.2, 0.3, 0.4}

type fixture struct {
	ctx   context.Context
	conn  *pgx.Conn
	table string
	q     string // quoted table
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx := test.Context(t)
	conn := test.Connect(ctx, t)
	test.EnsureExtension(ctx, t, conn)
	table := test.RandomIdentifier(t)
	test.SetupVectorTable(ctx, t, conn, table, 4)
	return &fixture{ctx: ctx, conn: conn, table: table, q: quoteForTest(table)}
}

func (f *fixture) open(t *testing.T, extra map[string]string) interface {
	Write(context.Context, []opencdc.Record) (int, error)
	Teardown(context.Context) error
} {
	t.Helper()
	is := is.New(t)
	settings := map[string]string{"url": test.ConnString, "table": f.table, "dimension": "4"}
	for k, v := range extra {
		settings[k] = v
	}
	d := openDestination(f.ctx, t, settings)
	is.NoErr(d.Open(f.ctx))
	t.Cleanup(func() { _ = d.Teardown(context.Background()) })
	return d
}

func (f *fixture) tryOpen(t *testing.T, extra map[string]string) error {
	t.Helper()
	settings := map[string]string{"url": test.ConnString, "table": f.table, "dimension": "4"}
	for k, v := range extra {
		settings[k] = v
	}
	d := openDestination(f.ctx, t, settings)
	err := d.Open(f.ctx)
	_ = d.Teardown(f.ctx)
	return err
}

// chunks writes the chunks of one document version: count chunks, vector value
// v in the first element so a rewrite is visible.
func chunks(doc string, count int, v float32) []opencdc.Record {
	out := make([]opencdc.Record, count)
	for i := 0; i < count; i++ {
		rec := embeddingRecord(opencdc.OperationUpdate, fmt.Sprintf("%s:%d", doc, i),
			[]float32{v, 0.2, 0.3, 0.4}, chunkMeta(doc, i, count))
		rec.Payload.After.(opencdc.StructuredData)["text"] = fmt.Sprintf("%s chunk %d v%v", doc, i, v)
		out[i] = rec
	}
	return out
}

func (f *fixture) ids(t *testing.T, doc string) []string {
	t.Helper()
	is := is.New(t)
	rows, err := f.conn.Query(f.ctx, "SELECT id FROM "+f.q+" WHERE source_key = $1 ORDER BY id", doc)
	is.NoErr(err)
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		is.NoErr(rows.Scan(&id))
		ids = append(ids, id)
	}
	is.NoErr(rows.Err())
	return ids
}

func (f *fixture) count(t *testing.T) int {
	t.Helper()
	var n int
	is.New(t).NoErr(f.conn.QueryRow(f.ctx, "SELECT count(*) FROM "+f.q).Scan(&n))
	return n
}

// ---- #8, consumer side: the stale-chunk sweep ------------------------------

// TestSweep_ShrinkingDocument is the regression test for
// ConduitIO/conduit-processor-ai#8 on the consumer side: a document updated
// from 5 chunks to 2 must leave exactly 2 chunks in the table.
func TestSweep_ShrinkingDocument(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	d := f.open(t, nil)

	n, err := d.Write(f.ctx, chunks("doc1", 5, 1))
	is.NoErr(err)
	is.Equal(n, 5)
	is.Equal(len(f.ids(t, "doc1")), 5)

	n, err = d.Write(f.ctx, chunks("doc1", 2, 9))
	is.NoErr(err)
	is.Equal(n, 2)
	is.Equal(f.ids(t, "doc1"), []string{"doc1:0", "doc1:1"})

	// The survivors carry the new content, not the old one.
	var vecText string
	is.NoErr(f.conn.QueryRow(f.ctx, "SELECT embedding::text FROM "+f.q+" WHERE id = 'doc1:1'").Scan(&vecText))
	is.Equal(vecText, "[9,0.2,0.3,0.4]")
}

func TestSweep_GrowingDocument(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	d := f.open(t, nil)

	_, err := d.Write(f.ctx, chunks("doc1", 2, 1))
	is.NoErr(err)
	_, err = d.Write(f.ctx, chunks("doc1", 5, 2))
	is.NoErr(err)
	is.Equal(len(f.ids(t, "doc1")), 5)
}

// TestSweep_ExactMatchOnly: a source key that is a prefix of another is not
// swept by the shorter one.
func TestSweep_ExactMatchOnly(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	d := f.open(t, nil)

	_, err := d.Write(f.ctx, append(chunks("doc1", 3, 1), chunks("doc10", 4, 1)...))
	is.NoErr(err)
	_, err = d.Write(f.ctx, chunks("doc1", 1, 2))
	is.NoErr(err)
	is.Equal(len(f.ids(t, "doc1")), 1)
	is.Equal(len(f.ids(t, "doc10")), 4)
}

// TestSweep_NeverDeletesNullIndexRows: a row with a source key and a NULL chunk
// index cannot be classified, so the sweep leaves it alone.
func TestSweep_NeverDeletesNullIndexRows(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	d := f.open(t, nil)

	_, err := f.conn.Exec(f.ctx, "INSERT INTO "+f.q+" (id, embedding, source_key) VALUES ('legacy-row', '[1,1,1,1]', 'doc1')")
	is.NoErr(err)
	_, err = d.Write(f.ctx, chunks("doc1", 3, 1))
	is.NoErr(err)
	_, err = d.Write(f.ctx, chunks("doc1", 1, 2))
	is.NoErr(err)
	is.Equal(f.ids(t, "doc1"), []string{"doc1:0", "legacy-row"})
}

// TestSweep_LastRecordInBatchDecides: two versions of a document in one batch
// (5 chunks, then 2) leave 2; a tombstone after an upsert leaves nothing, and
// a re-create after a tombstone leaves the new version only.
func TestSweep_LastRecordInBatchDecides(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	d := f.open(t, nil)

	batch := append(chunks("a", 5, 1), chunks("a", 2, 2)...)
	n, err := d.Write(f.ctx, batch)
	is.NoErr(err)
	is.Equal(n, len(batch))
	is.Equal(f.ids(t, "a"), []string{"a:0", "a:1"})

	tomb := opencdc.Record{Operation: opencdc.OperationDelete, Key: opencdc.RawData("a"),
		Metadata: map[string]string{"ai.chunk.source_key": "a"}}
	batch = append(chunks("b", 3, 1), tomb)
	batch[len(batch)-1].Metadata["ai.chunk.source_key"] = "b"
	_, err = d.Write(f.ctx, batch)
	is.NoErr(err)
	is.Equal(len(f.ids(t, "b")), 0)

	tomb.Metadata = map[string]string{"ai.chunk.source_key": "a"}
	batch = append([]opencdc.Record{tomb}, chunks("a", 3, 7)...)
	_, err = d.Write(f.ctx, batch)
	is.NoErr(err)
	is.Equal(len(f.ids(t, "a")), 3)
}

// TestSweep_SplitAcrossBatches: a document whose chunks straddle two Write
// calls converges to the new chunk set.
func TestSweep_SplitAcrossBatches(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	d := f.open(t, nil)

	_, err := d.Write(f.ctx, chunks("doc1", 6, 1))
	is.NoErr(err)
	v2 := chunks("doc1", 4, 2)
	_, err = d.Write(f.ctx, v2[:2])
	is.NoErr(err)
	_, err = d.Write(f.ctx, v2[2:])
	is.NoErr(err)
	is.Equal(f.ids(t, "doc1"), []string{"doc1:0", "doc1:1", "doc1:2", "doc1:3"})
}

// TestSweep_DeleteFailureRollsBackUpsert is the atomicity proof (invariant 5
// in spirit): when the sweep's DELETE fails, the document's upserts must roll
// back with it, so there is no moment where new chunks are in and the obsolete
// ones are not yet gone and the write was reported as failed. The failure is
// forced with a trigger that raises on DELETE.
func TestSweep_DeleteFailureRollsBackUpsert(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	d := f.open(t, nil)

	_, err := d.Write(f.ctx, chunks("doc1", 5, 1))
	is.NoErr(err)

	_, err = f.conn.Exec(f.ctx, fmt.Sprintf(`
		CREATE FUNCTION %[1]s() RETURNS trigger AS $$ BEGIN RAISE EXCEPTION 'forced sweep failure'; END $$ LANGUAGE plpgsql;
		CREATE TRIGGER %[1]s BEFORE DELETE ON %[2]s FOR EACH ROW EXECUTE FUNCTION %[1]s();`, quoteForTest(f.table+"_trg"), f.q))
	is.NoErr(err)
	t.Cleanup(func() {
		_, _ = f.conn.Exec(context.Background(), "DROP FUNCTION IF EXISTS "+quoteForTest(f.table+"_trg")+" CASCADE")
	})

	n, err := d.Write(f.ctx, chunks("doc1", 2, 9))
	is.Equal(n, 0) // nothing acked
	assertCode(t, err, internal.CodeWriteFailed)
	is.True(strings.Contains(err.Error(), "forced sweep failure"))

	// All five old chunks, none rewritten: the upserts rolled back.
	is.Equal(len(f.ids(t, "doc1")), 5)
	var changed int
	is.NoErr(f.conn.QueryRow(f.ctx, "SELECT count(*) FROM "+f.q+" WHERE embedding::text LIKE '[9,%'").Scan(&changed))
	is.Equal(changed, 0)
}

// TestSweep_CountAbsent_FailsClosed: a record without ai.chunk.count is
// refused with a coded error and nothing is written for it; sweep.allowStale
// is the only way past it.
func TestSweep_CountAbsent_FailsClosed(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	d := f.open(t, nil)

	rec := embeddingRecord(opencdc.OperationCreate, "doc1:0", vec4,
		map[string]string{"ai.chunk.source_key": "doc1", "ai.chunk.index": "0"})
	n, err := d.Write(f.ctx, []opencdc.Record{rec})
	is.Equal(n, 0)
	assertCode(t, err, internal.CodeMissingChunkCount)
	is.Equal(f.count(t), 0)

	// Metadata that is present but wrong is a different coded error.
	rec.Metadata["ai.chunk.count"] = "0"
	_, err = d.Write(f.ctx, []opencdc.Record{rec})
	assertCode(t, err, internal.CodeInvalidChunkMetadata)
	rec.Metadata["ai.chunk.count"] = "x"
	_, err = d.Write(f.ctx, []opencdc.Record{rec})
	assertCode(t, err, internal.CodeInvalidChunkMetadata)
}

func TestSweep_CountAbsent_AllowStale(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	d := f.open(t, map[string]string{"sweep.allowStale": "true"})

	rec := embeddingRecord(opencdc.OperationCreate, "doc1:0", vec4,
		map[string]string{"ai.chunk.source_key": "doc1", "ai.chunk.index": "0"})
	n, err := d.Write(f.ctx, []opencdc.Record{rec})
	is.NoErr(err)
	is.Equal(n, 1)

	// No sweep: a shrink leaves the old chunk.
	_, err = d.Write(f.ctx, chunks("doc1", 3, 1))
	is.NoErr(err)
	_, err = d.Write(f.ctx, chunks("doc1", 1, 2))
	is.NoErr(err)
	is.Equal(len(f.ids(t, "doc1")), 3)
}

// ---- legacy rows at Open ---------------------------------------------------

func (f *fixture) insertLegacy(t *testing.T, id, sk string) {
	t.Helper()
	_, err := f.conn.Exec(f.ctx, "INSERT INTO "+f.q+" (id, embedding, source_key) VALUES ($1, '[1,1,1,1]', $2)", id, sk)
	is.New(t).NoErr(err)
}

func backfillFrom(t *testing.T, err error) string {
	t.Helper()
	var ce *internal.CodedError
	is.New(t).True(errors.As(err, &ce))
	const pre = "run this backfill, then restart: "
	s := ce.Suggestion
	i := strings.Index(s, pre)
	is.New(t).True(i >= 0)
	s = s[i+len(pre):]
	if j := strings.Index(s, "; or set"); j >= 0 {
		s = s[:j]
	}
	return s
}

func TestOpen_LegacyRowsRefused(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	f.insertLegacy(t, "doc1:0", "doc1")
	f.insertLegacy(t, "doc1:1", "doc1")

	err := f.tryOpen(t, nil)
	assertCode(t, err, internal.CodeLegacyRowsUnindexed)
	is.True(strings.Contains(err.Error(), "2 row(s)"))
	is.True(strings.Contains(err.Error(), "UPDATE"))

	// sweep.allowStale is the loud opt-out.
	is.NoErr(f.tryOpen(t, map[string]string{"sweep.allowStale": "true"}))
}

// TestOpen_LegacyRowsAfterBackfillPasses runs the printed statement, including
// for a source key that itself contains ':' and digits.
func TestOpen_LegacyRowsAfterBackfillPasses(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	f.insertLegacy(t, "doc1:0", "doc1")
	f.insertLegacy(t, "doc1:12", "doc1")
	f.insertLegacy(t, `{"id":"a:1","shard":7}:3`, `{"id":"a:1","shard":7}`)
	f.insertLegacy(t, "a:1:2", "a:1")

	err := f.tryOpen(t, nil)
	assertCode(t, err, internal.CodeLegacyRowsUnindexed)

	_, xerr := f.conn.Exec(f.ctx, backfillFrom(t, err))
	is.NoErr(xerr)
	is.NoErr(f.tryOpen(t, nil))

	got := map[string]int{}
	rows, qerr := f.conn.Query(f.ctx, "SELECT id, chunk_index FROM "+f.q)
	is.NoErr(qerr)
	for rows.Next() {
		var id string
		var ci int
		is.NoErr(rows.Scan(&id, &ci))
		got[id] = ci
	}
	rows.Close()
	is.Equal(got, map[string]int{"doc1:0": 0, "doc1:12": 12, `{"id":"a:1","shard":7}:3`: 3, "a:1:2": 2})
}

// TestOpen_LegacyRowIDNotParseable_Listed: rows whose id is not
// "<source_key>:<index>" are listed by the refusal and are not touched by the
// backfill, so the operator must decide.
func TestOpen_LegacyRowIDNotParseable_Listed(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	f.insertLegacy(t, "doc1:0", "doc1")
	f.insertLegacy(t, "weird-id", "doc1")

	err := f.tryOpen(t, nil)
	assertCode(t, err, internal.CodeLegacyRowsUnindexed)
	is.True(strings.Contains(err.Error(), "weird-id"))
	is.True(!strings.Contains(err.Error(), "doc1:0,")) // parseable rows are not listed

	_, xerr := f.conn.Exec(f.ctx, backfillFrom(t, err))
	is.NoErr(xerr)
	// Still refused: the unparseable row keeps a NULL index.
	err = f.tryOpen(t, nil)
	assertCode(t, err, internal.CodeLegacyRowsUnindexed)
}

func TestOpen_ColumnsMissing(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)

	_, err := f.conn.Exec(f.ctx, "ALTER TABLE "+f.q+" DROP COLUMN chunk_index")
	is.NoErr(err)
	assertCode(t, f.tryOpen(t, nil), internal.CodeChunkIndexColumnMissing)

	_, err = f.conn.Exec(f.ctx, "ALTER TABLE "+f.q+" ADD COLUMN chunk_index int")
	is.NoErr(err)
	_, err = f.conn.Exec(f.ctx, "ALTER TABLE "+f.q+" DROP COLUMN text")
	is.NoErr(err)
	assertCode(t, f.tryOpen(t, map[string]string{"textColumn": "text"}), internal.CodeTextColumnMissing)
	is.NoErr(f.tryOpen(t, nil)) // text column is off by default
}

// ---- #40: the chunk text ---------------------------------------------------

// TestWrite_ChunkText_ReadBack is the regression test for
// ConduitIO/conduit-connector-pgvector#40: the chunk text lands in the
// configured column and reads back verbatim.
func TestWrite_ChunkText_ReadBack(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	d := f.open(t, map[string]string{"textColumn": "text"})

	text := "naïve café — 日本語 \"quotes\" 'single'\nnewline"
	rec := embeddingRecord(opencdc.OperationCreate, "doc1:0", vec4, chunkMeta("doc1", 0, 1))
	rec.Payload.After.(opencdc.StructuredData)["text"] = text
	n, err := d.Write(f.ctx, []opencdc.Record{rec})
	is.NoErr(err)
	is.Equal(n, 1)

	var got string
	is.NoErr(f.conn.QueryRow(f.ctx, "SELECT text FROM "+f.q+" WHERE id = 'doc1:0'").Scan(&got))
	is.Equal(got, text)

	// An update replaces the text with the vector.
	rec.Payload.After.(opencdc.StructuredData)["text"] = "edited"
	_, err = d.Write(f.ctx, []opencdc.Record{rec})
	is.NoErr(err)
	is.NoErr(f.conn.QueryRow(f.ctx, "SELECT text FROM "+f.q+" WHERE id = 'doc1:0'").Scan(&got))
	is.Equal(got, "edited")
}

func TestWrite_ChunkText_MissingOrWrongType(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	d := f.open(t, map[string]string{"textColumn": "text"})

	rec := embeddingRecord(opencdc.OperationCreate, "doc1:0", vec4, chunkMeta("doc1", 0, 1))
	n, err := d.Write(f.ctx, []opencdc.Record{rec})
	is.Equal(n, 0)
	assertCode(t, err, internal.CodeMissingTextField)

	rec.Payload.After.(opencdc.StructuredData)["text"] = 42
	_, err = d.Write(f.ctx, []opencdc.Record{rec})
	assertCode(t, err, internal.CodeMissingTextField)
	is.Equal(f.count(t), 0)
}

// ---- #41: non-finite vectors -----------------------------------------------

func recWithVec(key string, vec any) opencdc.Record {
	return opencdc.Record{
		Operation: opencdc.OperationCreate,
		Metadata:  chunkMeta("doc1", 0, 1),
		Key:       opencdc.RawData(key),
		Payload:   opencdc.Change{After: opencdc.StructuredData{"vector": vec}},
	}
}

// TestWrite_NonFinite_RejectedPerRecord is the regression test for
// ConduitIO/conduit-connector-pgvector#41: one NaN/Inf must not fail the whole
// batch. The records before it are written and acked (n), the bad record is
// reported with ai.vector_not_finite, and nothing after it is written.
func TestWrite_NonFinite_RejectedPerRecord(t *testing.T) {
	bad := map[string]any{
		"nan":        []float32{0.1, float32(math.NaN()), 0.3, 0.4},
		"+inf":       []float32{0.1, 0.2, float32(math.Inf(1)), 0.4},
		"-inf":       []float32{float32(math.Inf(-1)), 0.2, 0.3, 0.4},
		"f64 nan":    []float64{0.1, math.NaN(), 0.3, 0.4},
		"f64 over":   []float64{0.1, 0.2, 1e300, 0.4}, // float32 overflow becomes +Inf
		"any nan":    []any{0.1, math.NaN(), 0.3, 0.4},
		"any string": []any{0.1, "NaN", 0.3, 0.4}, // not a number at all: coded error too
	}
	for name, v := range bad {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			f := newFixture(t)
			d := f.open(t, nil)

			recs := []opencdc.Record{
				recWithVec("doc1:0", vec4),
				recWithVec("doc1:1", vec4),
				recWithVec("doc1:2", v),
				recWithVec("doc1:3", vec4),
			}
			n, err := d.Write(f.ctx, recs)
			is.Equal(n, 2)
			is.True(err != nil)
			if name == "any string" {
				assertCode(t, err, internal.CodeMissingVectorField)
			} else {
				assertCode(t, err, internal.CodeVectorNotFinite)
			}
			is.Equal(f.ids(t, "doc1"), []string{"doc1:0", "doc1:1"})
		})
	}
}

func TestWrite_NonFinite_FirstRecord_NothingWritten(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	d := f.open(t, nil)

	n, err := d.Write(f.ctx, []opencdc.Record{
		recWithVec("doc1:0", []float32{float32(math.NaN()), 0, 0, 0}),
		recWithVec("doc1:1", vec4),
	})
	is.Equal(n, 0)
	assertCode(t, err, internal.CodeVectorNotFinite)
	is.Equal(f.count(t), 0)
}

// TestTemplatedTable_LegacyRowsRefusedOnFirstWrite: a templated table name is not
// checked at Open, so the legacy-row check must run before the first write to the
// resolved table and refuse (fail closed), not just log.
func TestTemplatedTable_LegacyRowsRefusedOnFirstWrite(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	f.insertLegacy(t, "doc1:0", "doc1")
	f.insertLegacy(t, "doc1:1", "doc1")

	d := f.open(t, map[string]string{"table": `{{ index .Metadata "tbl" }}`})
	rec := chunks("doc1", 1, 1)[0]
	rec.Metadata["tbl"] = f.table

	n, err := d.Write(f.ctx, []opencdc.Record{rec})
	is.Equal(n, 0)
	assertCode(t, err, internal.CodeLegacyRowsUnindexed)
	is.True(strings.Contains(err.Error(), "UPDATE"))
	is.Equal(f.count(t), 2) // nothing written, nothing swept

	// After the printed backfill the same write goes through (and is cached).
	_, xerr := f.conn.Exec(f.ctx, backfillFrom(t, err))
	is.NoErr(xerr)
	n, err = d.Write(f.ctx, []opencdc.Record{rec})
	is.NoErr(err)
	is.Equal(n, 1)
	is.Equal(f.ids(t, "doc1"), []string{"doc1:0"}) // sweep ran: count 1 removed doc1:1
}

// TestTemplatedTable_RefusedTwiceBeforeBackfill: a refused first write must not
// mark the table as checked; a second write before the backfill is refused again.
func TestTemplatedTable_RefusedTwiceBeforeBackfill(t *testing.T) {
	is := is.New(t)
	f := newFixture(t)
	f.insertLegacy(t, "doc1:0", "doc1")

	d := f.open(t, map[string]string{"table": `{{ index .Metadata "tbl" }}`})
	rec := chunks("doc1", 1, 1)[0]
	rec.Metadata["tbl"] = f.table

	for i := 0; i < 2; i++ {
		n, err := d.Write(f.ctx, []opencdc.Record{rec})
		is.Equal(n, 0)
		assertCode(t, err, internal.CodeLegacyRowsUnindexed)
	}
	is.Equal(f.count(t), 1)
}

// TestTemplatedTable_CheckIsPerTable: a clean table written first must not
// exempt a different, legacy table resolved later by the same template.
func TestTemplatedTable_CheckIsPerTable(t *testing.T) {
	is := is.New(t)
	clean := newFixture(t)
	dirty := newFixture(t)
	dirty.insertLegacy(t, "doc1:0", "doc1")

	d := clean.open(t, map[string]string{"table": `{{ index .Metadata "tbl" }}`})
	recClean := chunks("doc1", 1, 1)[0]
	recClean.Metadata["tbl"] = clean.table
	recDirty := chunks("doc1", 1, 1)[0]
	recDirty.Metadata["tbl"] = dirty.table

	n, err := d.Write(clean.ctx, []opencdc.Record{recClean})
	is.NoErr(err)
	is.Equal(n, 1)

	n, err = d.Write(clean.ctx, []opencdc.Record{recDirty})
	is.Equal(n, 0)
	assertCode(t, err, internal.CodeLegacyRowsUnindexed)
	is.Equal(dirty.count(t), 1)
}
