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

package destination_test

import (
	"context"
	"errors"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-pgvector/destination"
	"github.com/conduitio/conduit-connector-pgvector/internal"
	"github.com/matryer/is"
)

func record() opencdc.Record {
	return opencdc.Record{
		Operation: opencdc.OperationCreate,
		Metadata:  opencdc.Metadata{},
	}
}

func validConfig() destination.Config {
	// The URL below is a syntactically valid DSN that is never dialed - these
	// tests only exercise config parsing and validation. gosec attributes
	// G101 to the composite literal rather than to the string, which is why
	// the directive sits here and not on the field.
	//
	// Annotated rather than excluded in .golangci.yml so the exemption stays
	// attached to the one literal that needs it: a real credential appearing
	// elsewhere in this file still gets flagged.
	return destination.Config{ //nolint:gosec // G101: fake DSN, parsing-only test
		URL:                  "postgres://user:pass@127.0.0.1:5432/db?sslmode=disable",
		Table:                "docs",
		Dimension:            768,
		VectorColumn:         "embedding",
		KeyColumn:            "id",
		VectorField:          "vector",
		MetadataColumn:       "metadata",
		SourceKeyColumn:      "source_key",
		SourceKeyMetadataKey: "ai.chunk.source_key",
		IDMetadataKey:        "ai.chunk.id",

		ChunkIndexColumn:      "chunk_index",
		ChunkIndexMetadataKey: "ai.chunk.index",
		ChunkCountMetadataKey: "ai.chunk.count",
		TextField:             "text",
	}
}

func codeOf(t *testing.T, err error) string {
	t.Helper()
	var ce *internal.CodedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected a *internal.CodedError, got %T: %v", err, err)
	}
	return ce.Code
}

func TestConfig_Validate_OK(t *testing.T) {
	is := is.New(t)
	c := validConfig()
	is.NoErr(c.Validate(context.Background()))
}

func TestConfig_Validate_InvalidURL(t *testing.T) {
	is := is.New(t)
	c := validConfig()
	c.URL = "://not a url"
	err := c.Validate(context.Background())
	is.True(err != nil)
	is.Equal(codeOf(t, err), internal.CodeInvalidConfig)
}

func TestConfig_Validate_DimensionMustBePositive(t *testing.T) {
	is := is.New(t)
	c := validConfig()
	c.Dimension = 0
	err := c.Validate(context.Background())
	is.True(err != nil)
	is.Equal(codeOf(t, err), internal.CodeInvalidConfig)

	var ce *internal.CodedError
	is.True(errors.As(err, &ce))
	is.Equal(ce.ConfigPath, "dimension")
}

func TestConfig_Validate_EmptyVectorColumn(t *testing.T) {
	is := is.New(t)
	c := validConfig()
	c.VectorColumn = "  "
	err := c.Validate(context.Background())
	is.True(err != nil)
	is.Equal(codeOf(t, err), internal.CodeInvalidConfig)
}

func TestConfig_Validate_EmptyKeyColumn(t *testing.T) {
	is := is.New(t)
	c := validConfig()
	c.KeyColumn = ""
	err := c.Validate(context.Background())
	is.True(err != nil)
	is.Equal(codeOf(t, err), internal.CodeInvalidConfig)
}

func TestConfig_Validate_SourceKeyColumnSameAsKeyColumn(t *testing.T) {
	is := is.New(t)
	c := validConfig()
	c.SourceKeyColumn = c.KeyColumn
	err := c.Validate(context.Background())
	is.True(err != nil)
	is.Equal(codeOf(t, err), internal.CodeInvalidConfig)

	var ce *internal.CodedError
	is.True(errors.As(err, &ce))
	is.Equal(ce.ConfigPath, "sourceKeyColumn")
}

func TestConfig_Validate_SourceKeyColumnEmpty_Allowed(t *testing.T) {
	// Disabling source_key population (empty sourceKeyColumn) is a valid,
	// documented opt-out — it must not fail validation even though it equals
	// the empty KeyColumn check's "same value" shape trivially avoided here.
	is := is.New(t)
	c := validConfig()
	c.SourceKeyColumn = ""
	// Without a source key there is nothing to sweep by: the loud opt-in is
	// required, otherwise Validate refuses (fail closed).
	is.True(c.Validate(context.Background()) != nil)
	c.Sweep.AllowStale = true
	is.NoErr(c.Validate(context.Background()))
}

func TestConfig_Validate_SourceKeyMetadataKeyEmptyWhileEnabled(t *testing.T) {
	is := is.New(t)
	c := validConfig()
	c.SourceKeyMetadataKey = ""
	err := c.Validate(context.Background())
	is.True(err != nil)
	is.Equal(codeOf(t, err), internal.CodeInvalidConfig)

	var ce *internal.CodedError
	is.True(errors.As(err, &ce))
	is.Equal(ce.ConfigPath, "sourceKeyMetadataKey")
}

func TestConfig_TableFunction_Static(t *testing.T) {
	is := is.New(t)
	c := validConfig()
	fn, err := c.TableFunction()
	is.NoErr(err)
	got, err := fn(record())
	is.NoErr(err)
	is.Equal(got, "docs")
}

func TestConfig_TableFunction_Template(t *testing.T) {
	is := is.New(t)
	c := validConfig()
	c.Table = `{{ index .Metadata "opencdc.collection" }}`
	fn, err := c.TableFunction()
	is.NoErr(err)
	r := record()
	r.Metadata = map[string]string{"opencdc.collection": "chunks"}
	got, err := fn(r)
	is.NoErr(err)
	is.Equal(got, "chunks")
}
