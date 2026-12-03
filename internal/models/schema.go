package models

import (
	"regexp"
	"strconv"
	"strings"
)

// Schema represents a complete ClickHouse schema
type Schema struct {
	Databases         []Database
	Functions         []Function
	Dictionaries      []Dictionary
	MaterializedViews []MaterializedView
	Views             []View
}

// Function represents a SQL user-defined function
type Function struct {
	Name        string
	CreateQuery string
}

// Dictionary represents a ClickHouse dictionary. The full CREATE DICTIONARY
// statement is kept verbatim because dictionary bodies (SOURCE, LAYOUT,
// LIFETIME, ...) are not parsed; diffs compare the raw query.
type Dictionary struct {
	Database    string
	Name        string
	CreateQuery string
}

// MaterializedView represents a ClickHouse materialized view. The full
// CREATE MATERIALIZED VIEW statement (including the TO target and AS SELECT
// body) is kept verbatim because reconstructing it from column metadata
// alone would drop the transformation query and target-table linkage —
// ClickHouse exposes both via system.tables.create_table_query.
type MaterializedView struct {
	Database    string
	Name        string
	CreateQuery string
}

// View represents a ClickHouse (non-materialized) view. The full CREATE VIEW
// statement (including the AS SELECT body) is kept verbatim: a view has no
// stored columns of its own — its shape derives from the query — so it cannot
// be reconstructed from system.columns. ClickHouse exposes the definition via
// system.tables.create_table_query (engine = 'View').
type View struct {
	Database    string
	Name        string
	CreateQuery string
}

// Database represents a ClickHouse database with its tables
type Database struct {
	Name   string
	Tables []Table
}

// Table represents a ClickHouse table with its columns
// Includes all table types: Table, View, MaterializedView, Dictionary, etc.
//
// Projections are name → body, where body is the SELECT clause inside
// the ALTER TABLE ADD PROJECTION name (...) parens — e.g.
// "SELECT * ORDER BY wio_root_id_from". ClickHouse exposes this via
// system.projections.query.
//
// Indexes are data skipping indexes in declaration order. ClickHouse exposes
// them via system.data_skipping_indices.
type Table struct {
	Name        string
	Engine      string
	EngineArgs  string
	Columns     []Column
	OrderBy     []string
	PrimaryKey  []string
	PartitionBy string
	Settings    map[string]string
	Projections map[string]string
	Indexes     []Index
	// TTL is the table TTL expression without the TTL keyword, e.g. "d + toIntervalDay(7)".
	TTL string
}

// Index represents a data skipping index. Definition is the text after the
// index name, e.g. "user_id TYPE bloom_filter GRANULARITY 1".
type Index struct {
	Name       string
	Definition string
}

// NormalizeEngine strips cloud-specific prefixes from engine names.
// e.g. SharedMergeTree -> MergeTree, SharedReplacingMergeTree -> ReplacingMergeTree
func NormalizeEngine(engine string) string {
	return strings.TrimPrefix(engine, "Shared")
}

var columnTypeTZQuoteRe = regexp.MustCompile(`,\s*'([\w/+\-]+)'`)

// NormalizeDefaultExpression canonicalizes default expression representations.
// ClickHouse may quote simple literals differently across versions:
// '0' and 0 are equivalent for numeric columns; 'false' and false for Bool.
// Outer quotes are stripped only for simple numeric and boolean literals — complex
// string defaults like 'hello' are left untouched to avoid false equivalences.
func NormalizeDefaultExpression(expr string) string {
	if len(expr) < 2 || expr[0] != '\'' || expr[len(expr)-1] != '\'' {
		return expr
	}
	inner := expr[1 : len(expr)-1]
	if strings.Contains(inner, "'") {
		return expr // contains embedded quotes — not a simple literal
	}
	if inner == "true" || inner == "false" {
		return inner
	}
	if _, err := strconv.ParseFloat(inner, 64); err == nil {
		return inner
	}
	return expr
}

// NormalizeColumnType resolves ClickHouse type aliases and formatting variants so that
// equivalent types compare equal.
//
// aliases is a map of uppercase alias name → canonical type name, as returned by
// LoadTypeAliases (queried from system.data_type_families). Pass nil to skip alias resolution.
//
// Two normalizations are always applied regardless of the alias map:
//   - DateTime64/DateTime timezone quotes: DateTime64(3, 'UTC') → DateTime64(3, UTC)
func NormalizeColumnType(t string, aliases map[string]string) string {
	// Strip quotes from timezone names inside DateTime/DateTime64 types.
	// system.columns.type returns DateTime64(3, UTC) but DDL often uses DateTime64(3, 'UTC').
	if strings.HasPrefix(t, "DateTime") {
		t = columnTypeTZQuoteRe.ReplaceAllString(t, ", $1")
	}
	// Resolve SQL-style aliases (case-insensitive) to their canonical ClickHouse type.
	if len(aliases) > 0 {
		if canonical, ok := aliases[strings.ToUpper(t)]; ok {
			return canonical
		}
	}
	return t
}

// Column represents a table column
type Column struct {
	Name string
	Type string
	// DefaultKind is DEFAULT, MATERIALIZED, ALIAS or EPHEMERAL (system.columns.default_kind).
	// Empty means the column has no default. Empty with a non-empty expression is treated as DEFAULT.
	DefaultKind       string
	DefaultExpression string
	CompressionCodec  string
	Comment           string
	// TTL is the column TTL expression without the TTL keyword, e.g. "d + toIntervalDay(1)".
	TTL string
}
