package models

import (
	"reflect"
	"testing"
)

// expectedOperation describes what operation we expect to find in the generated plan
type expectedOperation struct {
	level       OperationLevel
	action      OperationAction
	canLoseData *bool    // nil means don't check, true/false means must match
	statements  []string // nil means don't check, otherwise must match exactly
}

func TestSyncPlanGenerator_ColumnPositionOperations(t *testing.T) {
	// baseSchema users table has columns: [id, name]

	tests := []struct {
		name           string
		from           func() Schema
		to             func() Schema
		wantOperations []expectedOperation
	}{
		{
			// target [email, id, name] → new column at front
			name: "new column added FIRST",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "email", "String", 0).
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionCreate, statements: []string{"ALTER TABLE `db1`.`users` ADD COLUMN `email` String FIRST;"}},
			},
		},
		{
			// target [id, email, name] → new column inserted after id
			name: "new column added AFTER a specific column",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "email", "String", 1).
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionCreate, statements: []string{"ALTER TABLE `db1`.`users` ADD COLUMN `email` String AFTER `id`;"}},
			},
		},
		{
			// source [id, name, email], target [id, email, name] → email moved forward, no other change
			name: "existing column moved only",
			from: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "email", "String").
					build()
			},
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "email", "String", 1).
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionAlter, statements: []string{"ALTER TABLE `db1`.`users` MODIFY COLUMN `email` String AFTER `id`;"}},
			},
		},
		{
			// Regression: source has an extra column between id and name; when it is removed
			// the target index of name shifts from 2 → 1 but name has not actually moved.
			// No MOVE operation should be emitted — only the DROP for extra.
			name: "no move when preceding source-only column is removed (idempotency)",
			from: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "extra", "String", 1). // [id, extra, name]
					build()
			},
			to: func() Schema { return baseSchema().build() }, // [id, name]
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionDrop, statements: []string{"ALTER TABLE `db1`.`users` DROP COLUMN IF EXISTS `extra`;"}},
			},
		},
		{
			// source [id, old_name, email], target [id, email, name]
			// old_name → name: rename detected (name similarity 0.8, type match → combined 0.86 ≥ 0.70)
			// email: position moves from 2 → 1 (AFTER id)
			name: "column moved and renamed",
			from: func() Schema {
				return baseSchema().
					removeColumn("db1", "users", "name").
					addColumn("db1", "users", "old_name", "String").
					addColumn("db1", "users", "email", "String").
					build()
			},
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "email", "String", 1).
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionRename, statements: []string{"ALTER TABLE `db1`.`users` RENAME COLUMN `old_name` TO `name`;"}},
				{level: LevelColumn, action: ActionAlter, statements: []string{"ALTER TABLE `db1`.`users` MODIFY COLUMN `email` String AFTER `id`;"}},
			},
		},
	}

	runTests(t, tests)
}

func TestSyncPlanGenerator_ColumnOperations(t *testing.T) {
	boolPtr := func(b bool) *bool { return &b }

	tests := []struct {
		name           string
		from           func() Schema
		to             func() Schema
		wantOperations []expectedOperation
	}{
		{
			name: "column added",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "email", "String").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionCreate, canLoseData: boolPtr(false), statements: []string{"ALTER TABLE `db1`.`users` ADD COLUMN `email` String AFTER `name`;"}},
			},
		},
		{
			name: "column removed",
			from: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "email", "String").
					build()
			},
			to: func() Schema { return baseSchema().build() },
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionDrop, canLoseData: boolPtr(true), statements: []string{"ALTER TABLE `db1`.`users` DROP COLUMN IF EXISTS `email`;"}},
			},
		},
		{
			name: "column type changed",
			from: func() Schema {
				return baseSchema().
					setColumnType("db1", "users", "id", "Int32").
					build()
			},
			to: func() Schema {
				return baseSchema().
					setColumnType("db1", "users", "id", "Int64").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionAlter, statements: []string{"ALTER TABLE `db1`.`users` MODIFY COLUMN `id` Int64;"}},
			},
		},
		{
			name: "column default added",
			from: func() Schema {
				return baseSchema().
					setColumnDefault("db1", "users", "name", "").
					build()
			},
			to: func() Schema {
				return baseSchema().
					setColumnDefault("db1", "users", "name", "'unknown'").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionAlter, statements: []string{"ALTER TABLE `db1`.`users` MODIFY COLUMN `name` String DEFAULT 'unknown';"}},
			},
		},
		{
			name: "column default expression changed",
			from: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "end_time", "DateTime").
					setColumnDefault("db1", "users", "end_time", "addHours(start_time, 6)").
					build()
			},
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "end_time", "DateTime").
					setColumnDefault("db1", "users", "end_time", "addHours(end_time, 6)").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionAlter, statements: []string{"ALTER TABLE `db1`.`users` MODIFY COLUMN `end_time` DateTime DEFAULT addHours(end_time, 6);"}},
			},
		},
		{
			name: "column default removed",
			from: func() Schema {
				return baseSchema().
					setColumnDefault("db1", "users", "name", "'unknown'").
					build()
			},
			to: func() Schema {
				return baseSchema().
					setColumnDefault("db1", "users", "name", "").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionAlter, statements: []string{"ALTER TABLE `db1`.`users` MODIFY COLUMN `name` REMOVE DEFAULT;"}},
			},
		},
		{
			name: "column added with DEFAULT literal",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "tags", "Array(String)").
					setColumnDefault("db1", "users", "tags", "[]").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionCreate, statements: []string{"ALTER TABLE `db1`.`users` ADD COLUMN `tags` Array(String) DEFAULT [] AFTER `name`;"}},
			},
		},
		{
			name: "column added with DEFAULT expression",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "w", "Nullable(DateTime('UTC'))").
					setColumnDefault("db1", "users", "w", "toDateTime(d, 'America/New_York')").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionCreate, statements: []string{"ALTER TABLE `db1`.`users` ADD COLUMN `w` Nullable(DateTime('UTC')) DEFAULT toDateTime(d, 'America/New_York') AFTER `name`;"}},
			},
		},
		{
			name: "column added with MATERIALIZED",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "o", "Bool").
					setColumnDefaultKind("db1", "users", "o", "MATERIALIZED", "a = b").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionCreate, statements: []string{"ALTER TABLE `db1`.`users` ADD COLUMN `o` Bool MATERIALIZED a = b AFTER `name`;"}},
			},
		},
		{
			name: "column added with ALIAS",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "x", "UInt64").
					setColumnDefaultKind("db1", "users", "x", "ALIAS", "a + 1").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionCreate, statements: []string{"ALTER TABLE `db1`.`users` ADD COLUMN `x` UInt64 ALIAS a + 1 AFTER `name`;"}},
			},
		},
		{
			name: "column added with CODEC and COMMENT",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "c", "String").
					setColumnCodec("db1", "users", "c", "CODEC(ZSTD(3))").
					setColumnComment("db1", "users", "c", "it's x").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionCreate, statements: []string{"ALTER TABLE `db1`.`users` ADD COLUMN `c` String CODEC(ZSTD(3)) COMMENT 'it\\'s x' AFTER `name`;"}},
			},
		},
		{
			// source [id, name, r], target [id, r, name] → r moved forward, keeps its DEFAULT
			name: "column with DEFAULT moved only",
			from: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "r", "DateTime64(3, 'UTC')").
					setColumnDefault("db1", "users", "r", "now64(3, 'UTC')").
					build()
			},
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "r", "DateTime64(3, 'UTC')", 1).
					setColumnDefault("db1", "users", "r", "now64(3, 'UTC')").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionAlter, statements: []string{"ALTER TABLE `db1`.`users` MODIFY COLUMN `r` DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC') AFTER `id`;"}},
			},
		},
		{
			name: "column type changed keeps DEFAULT",
			from: func() Schema {
				return baseSchema().
					setColumnType("db1", "users", "name", "LowCardinality(String)").
					setColumnDefault("db1", "users", "name", "''").
					build()
			},
			to: func() Schema {
				return baseSchema().
					setColumnDefault("db1", "users", "name", "''").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionAlter, statements: []string{"ALTER TABLE `db1`.`users` MODIFY COLUMN `name` String DEFAULT '';"}},
			},
		},
		{
			name: "column type changed and default removed",
			from: func() Schema {
				return baseSchema().
					setColumnType("db1", "users", "name", "LowCardinality(String)").
					setColumnDefault("db1", "users", "name", "''").
					build()
			},
			to: func() Schema { return baseSchema().build() },
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionAlter, statements: []string{
					"ALTER TABLE `db1`.`users` MODIFY COLUMN `name` String;",
					"ALTER TABLE `db1`.`users` MODIFY COLUMN `name` REMOVE DEFAULT;",
				}},
			},
		},
		{
			name: "column added with TTL",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "s", "String").
					setColumnCodec("db1", "users", "s", "CODEC(ZSTD(1))").
					setColumnTTL("db1", "users", "s", "d + toIntervalDay(1)").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionCreate, statements: []string{"ALTER TABLE `db1`.`users` ADD COLUMN `s` String CODEC(ZSTD(1)) TTL d + toIntervalDay(1) AFTER `name`;"}},
			},
		},
		{
			name: "column TTL added",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					setColumnTTL("db1", "users", "name", "d + toIntervalDay(1)").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionAlter, statements: []string{"ALTER TABLE `db1`.`users` MODIFY COLUMN `name` String TTL d + toIntervalDay(1);"}},
			},
		},
		{
			name: "column TTL changed keeps DEFAULT",
			from: func() Schema {
				return baseSchema().
					setColumnDefault("db1", "users", "name", "'x'").
					setColumnTTL("db1", "users", "name", "d + toIntervalDay(1)").
					build()
			},
			to: func() Schema {
				return baseSchema().
					setColumnDefault("db1", "users", "name", "'x'").
					setColumnTTL("db1", "users", "name", "d + toIntervalDay(2)").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionAlter, statements: []string{"ALTER TABLE `db1`.`users` MODIFY COLUMN `name` String DEFAULT 'x' TTL d + toIntervalDay(2);"}},
			},
		},
		{
			name: "column TTL removed",
			from: func() Schema {
				return baseSchema().
					setColumnTTL("db1", "users", "name", "d + toIntervalDay(1)").
					build()
			},
			to: func() Schema { return baseSchema().build() },
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionAlter, statements: []string{"ALTER TABLE `db1`.`users` MODIFY COLUMN `name` REMOVE TTL;"}},
			},
		},
		{
			name: "column default and TTL removed",
			from: func() Schema {
				return baseSchema().
					setColumnDefault("db1", "users", "name", "'x'").
					setColumnTTL("db1", "users", "name", "d + toIntervalDay(1)").
					build()
			},
			to: func() Schema { return baseSchema().build() },
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionAlter, statements: []string{
					"ALTER TABLE `db1`.`users` MODIFY COLUMN `name` REMOVE DEFAULT;",
					"ALTER TABLE `db1`.`users` MODIFY COLUMN `name` REMOVE TTL;",
				}},
			},
		},
		{
			name: "column default kind changed to MATERIALIZED",
			from: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "year", "UInt16").
					setColumnDefault("db1", "users", "year", "toYear(now())").
					build()
			},
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "year", "UInt16").
					setColumnDefaultKind("db1", "users", "year", "MATERIALIZED", "toYear(now())").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionAlter, statements: []string{"ALTER TABLE `db1`.`users` MODIFY COLUMN `year` UInt16 MATERIALIZED toYear(now());"}},
			},
		},
		{
			name: "column MATERIALIZED removed",
			from: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "year", "UInt16").
					setColumnDefaultKind("db1", "users", "year", "MATERIALIZED", "toYear(now())").
					build()
			},
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "year", "UInt16").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionAlter, statements: []string{"ALTER TABLE `db1`.`users` MODIFY COLUMN `year` REMOVE MATERIALIZED;"}},
			},
		},
		{
			name: "column ALIAS unchanged",
			from: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "upper_name", "String").
					setColumnDefaultKind("db1", "users", "upper_name", "ALIAS", "upper(name)").
					build()
			},
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "upper_name", "String").
					setColumnDefaultKind("db1", "users", "upper_name", "ALIAS", "upper(name)").
					build()
			},
			wantOperations: []expectedOperation{},
		},
		{
			// Both old names contain "market". Each new column must be matched only once.
			name: "two column renames in one table",
			from: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "market_dma", "String").
					addColumn("db1", "users", "last_run_date", "String").
					addColumn("db1", "users", "first_run_market_dma", "String").
					addColumn("db1", "users", "first_run_media_outlet", "String").
					build()
			},
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "market", "String").
					addColumn("db1", "users", "last_run_date", "String").
					addColumn("db1", "users", "first_run_market", "String").
					addColumn("db1", "users", "first_run_media_outlet", "String").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionRename, statements: []string{"ALTER TABLE `db1`.`users` RENAME COLUMN `market_dma` TO `market`;"}},
				{level: LevelColumn, action: ActionRename, statements: []string{"ALTER TABLE `db1`.`users` RENAME COLUMN `first_run_market_dma` TO `first_run_market`;"}},
			},
		},
		{
			// Same as above, but the longer name comes first. Position breaks the tie.
			name: "two column renames in one table - reverse order",
			from: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "first_run_market_dma", "String").
					addColumn("db1", "users", "last_run_date", "String").
					addColumn("db1", "users", "market_dma", "String").
					build()
			},
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "first_run_market", "String").
					addColumn("db1", "users", "last_run_date", "String").
					addColumn("db1", "users", "market", "String").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionRename, statements: []string{"ALTER TABLE `db1`.`users` RENAME COLUMN `first_run_market_dma` TO `first_run_market`;"}},
				{level: LevelColumn, action: ActionRename, statements: []string{"ALTER TABLE `db1`.`users` RENAME COLUMN `market_dma` TO `market`;"}},
			},
		},
		{
			name: "column rename - high similarity",
			from: func() Schema {
				return baseSchema().
					removeColumn("db1", "users", "name").
					addColumn("db1", "users", "full_name", "String").
					build()
			},
			to: func() Schema { return baseSchema().build() }, // has "name" column
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionRename, statements: []string{"ALTER TABLE `db1`.`users` RENAME COLUMN `full_name` TO `name`;"}},
			},
		},
		{
			name: "multiple columns added and removed",
			from: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "old_field", "String").
					build()
			},
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "email", "String").
					addColumn("db1", "users", "phone", "String").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionDrop, statements: []string{"ALTER TABLE `db1`.`users` DROP COLUMN IF EXISTS `old_field`;"}},
				{level: LevelColumn, action: ActionCreate, statements: []string{"ALTER TABLE `db1`.`users` ADD COLUMN `email` String AFTER `name`;"}},
				{level: LevelColumn, action: ActionCreate, statements: []string{"ALTER TABLE `db1`.`users` ADD COLUMN `phone` String AFTER `email`;"}},
			},
		},
	}

	runTests(t, tests)
}

func TestSyncPlanGenerator_TableOperations(t *testing.T) {
	boolPtr := func(b bool) *bool { return &b }

	tests := []struct {
		name           string
		from           func() Schema
		to             func() Schema
		wantOperations []expectedOperation
	}{
		{
			name: "table created",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addTable("db1", "products", "MergeTree", []string{"id"}, []Column{
						{Name: "id", Type: "Int32"},
						{Name: "name", Type: "String"},
					}).
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionCreate, canLoseData: boolPtr(false), statements: []string{
					"CREATE TABLE `db1`.`products` (`id` Int32, `name` String) ENGINE = MergeTree ORDER BY id;",
				}},
			},
		},
		{
			name: "table created with TTL",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addTable("db1", "events", "MergeTree", []string{"id"}, []Column{
						{Name: "id", Type: "Int32"},
						{Name: "d", Type: "DateTime"},
					}).
					setTableTTL("db1", "events", "d + toIntervalDay(7)").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionCreate, canLoseData: boolPtr(false), statements: []string{
					"CREATE TABLE `db1`.`events` (`id` Int32, `d` DateTime) ENGINE = MergeTree ORDER BY id TTL d + toIntervalDay(7);",
				}},
			},
		},
		{
			name: "table TTL added",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().setTableTTL("db1", "users", "d + toIntervalDay(7)").build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionAlter, canLoseData: boolPtr(true), statements: []string{
					"ALTER TABLE `db1`.`users` MODIFY TTL d + toIntervalDay(7);",
				}},
			},
		},
		{
			name: "table TTL changed",
			from: func() Schema {
				return baseSchema().setTableTTL("db1", "users", "d + toIntervalDay(7)").build()
			},
			to: func() Schema {
				return baseSchema().setTableTTL("db1", "users", "d + toIntervalDay(30)").build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionAlter, canLoseData: boolPtr(true), statements: []string{
					"ALTER TABLE `db1`.`users` MODIFY TTL d + toIntervalDay(30);",
				}},
			},
		},
		{
			name: "table TTL removed",
			from: func() Schema {
				return baseSchema().setTableTTL("db1", "users", "d + toIntervalDay(7)").build()
			},
			to:   func() Schema { return baseSchema().build() },
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionAlter, canLoseData: boolPtr(false), statements: []string{
					"ALTER TABLE `db1`.`users` REMOVE TTL;",
				}},
			},
		},
		{
			name: "table created with MATERIALIZED, ALIAS and EPHEMERAL columns",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addTable("db1", "events", "MergeTree", []string{"id"}, []Column{
						{Name: "id", Type: "Int32"},
						{Name: "d", Type: "Date", DefaultKind: "DEFAULT", DefaultExpression: "today()"},
						{Name: "y", Type: "UInt16", DefaultKind: "MATERIALIZED", DefaultExpression: "toYear(d)"},
						{Name: "ds", Type: "String", DefaultKind: "ALIAS", DefaultExpression: "toString(d)"},
						{Name: "tmp", Type: "String", DefaultKind: "EPHEMERAL"},
					}).
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionCreate, canLoseData: boolPtr(false), statements: []string{
					"CREATE TABLE `db1`.`events` (`id` Int32, `d` Date DEFAULT today(), `y` UInt16 MATERIALIZED toYear(d), `ds` String ALIAS toString(d), `tmp` String EPHEMERAL) ENGINE = MergeTree ORDER BY id;",
				}},
			},
		},
		{
			name: "table dropped",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					removeTable("db1", "orders").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionDrop, canLoseData: boolPtr(true), statements: []string{"DROP TABLE IF EXISTS `db1`.`orders`;"}},
			},
		},
		{
			name: "table engine changed",
			from: func() Schema {
				return baseSchema().
					setTableEngine("db1", "users", "MergeTree").
					build()
			},
			to: func() Schema {
				return baseSchema().
					setTableEngine("db1", "users", "ReplacingMergeTree").
					build()
			},
			wantOperations: []expectedOperation{
				// Engine change typically requires drop + create
				{level: LevelTable, action: ActionDrop, statements: []string{"DROP TABLE IF EXISTS `db1`.`users`;"}},
				{level: LevelTable, action: ActionCreate, statements: []string{
					"CREATE TABLE `db1`.`users` (`id` Int32, `name` String) ENGINE = ReplacingMergeTree ORDER BY id;",
				}},
			},
		},
		{
			name: "table engine args added (ReplacingMergeTree gains version column)",
			from: func() Schema {
				return baseSchema().
					setTableEngine("db1", "users", "ReplacingMergeTree").
					build()
			},
			to: func() Schema {
				return baseSchema().
					setTableEngine("db1", "users", "ReplacingMergeTree").
					setTableEngineArgs("db1", "users", "xo_received_at").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionDrop, statements: []string{"DROP TABLE IF EXISTS `db1`.`users`;"}},
				{level: LevelTable, action: ActionCreate, statements: []string{
					"CREATE TABLE `db1`.`users` (`id` Int32, `name` String) ENGINE = ReplacingMergeTree(xo_received_at) ORDER BY id;",
				}},
			},
		},
		{
			name: "table order by changed",
			from: func() Schema {
				return baseSchema().
					setTableOrderBy("db1", "users", []string{"id"}).
					build()
			},
			to: func() Schema {
				return baseSchema().
					setTableOrderBy("db1", "users", []string{"id", "name"}).
					build()
			},
			wantOperations: []expectedOperation{
				// ORDER BY change requires table recreation
				{level: LevelTable, action: ActionDrop, statements: []string{"DROP TABLE IF EXISTS `db1`.`users`;"}},
				{level: LevelTable, action: ActionCreate, statements: []string{
					"CREATE TABLE `db1`.`users` (`id` Int32, `name` String) ENGINE = MergeTree ORDER BY (id, name);",
				}},
			},
		},
		{
			name: "table primary key changed",
			from: func() Schema {
				return baseSchema().
					setTablePrimaryKey("db1", "users", []string{"id"}).
					build()
			},
			to: func() Schema { return baseSchema().build() }, // no explicit PrimaryKey
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionDrop, canLoseData: boolPtr(true), statements: []string{"DROP TABLE IF EXISTS `db1`.`users`;"}},
				{level: LevelTable, action: ActionCreate, canLoseData: boolPtr(false), statements: []string{
					"CREATE TABLE `db1`.`users` (`id` Int32, `name` String) ENGINE = MergeTree ORDER BY id;",
				}},
			},
		},
		{
			name: "table primary key differs from order by",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					setTableOrderBy("db1", "users", []string{"id", "name"}).
					setTablePrimaryKey("db1", "users", []string{"id"}).
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionDrop, statements: []string{"DROP TABLE IF EXISTS `db1`.`users`;"}},
				{level: LevelTable, action: ActionCreate, statements: []string{
					"CREATE TABLE `db1`.`users` (`id` Int32, `name` String) ENGINE = MergeTree ORDER BY (id, name) PRIMARY KEY id;",
				}},
			},
		},
		{
			name: "table dropped and different table created",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					removeTable("db1", "orders").
					addTable("db1", "purchases", "MergeTree", []string{"id"}, []Column{
						{Name: "id", Type: "Int32"},
					}).
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionDrop, statements: []string{"DROP TABLE IF EXISTS `db1`.`orders`;"}},
				{level: LevelTable, action: ActionCreate, statements: []string{
					"CREATE TABLE `db1`.`purchases` (`id` Int32) ENGINE = MergeTree ORDER BY id;",
				}},
			},
		},
		{
			name: "table rename - high similarity",
			from: func() Schema {
				return baseSchema().
					removeTable("db1", "users").
					addTable("db1", "user_accounts", "MergeTree", []string{"id"}, []Column{
						{Name: "id", Type: "Int32"},
						{Name: "name", Type: "String"},
					}).
					build()
			},
			to: func() Schema { return baseSchema().build() }, // has "users" table
			wantOperations: []expectedOperation{
				// With high similarity (same columns), should generate RENAME
				{level: LevelTable, action: ActionRename, statements: []string{"RENAME TABLE `db1`.`user_accounts` TO `db1`.`users`;"}},
			},
		},
		{
			name: "table rename with order by change and column removal requires drop and recreate",
			// from has "user_accounts" with 5 columns (ORDER BY id)
			// to   has "users"         with 4 columns (ORDER BY id, name) — status removed
			// column similarity = 4/5 = 80% → rename detection triggers, but ORDER BY changed
			// expected: DROP user_accounts + CREATE users (not just RENAME)
			from: func() Schema {
				return baseSchema().
					removeTable("db1", "users").
					addTable("db1", "user_accounts", "MergeTree", []string{"id"}, []Column{
						{Name: "id", Type: "Int32"},
						{Name: "name", Type: "String"},
						{Name: "email", Type: "String"},
						{Name: "phone", Type: "String"},
						{Name: "status", Type: "String"},
					}).
					build()
			},
			to: func() Schema {
				return baseSchema().
					removeTable("db1", "users").
					addTable("db1", "users", "MergeTree", []string{"id", "name"}, []Column{
						{Name: "id", Type: "Int32"},
						{Name: "name", Type: "String"},
						{Name: "email", Type: "String"},
						{Name: "phone", Type: "String"},
					}).
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionDrop, canLoseData: boolPtr(true), statements: []string{"DROP TABLE IF EXISTS `db1`.`user_accounts`;"}},
				{level: LevelTable, action: ActionCreate, canLoseData: boolPtr(false), statements: []string{
					"CREATE TABLE `db1`.`users` (`id` Int32, `name` String, `email` String, `phone` String) ENGINE = MergeTree ORDER BY (id, name);",
				}},
			},
		},
	}

	runTests(t, tests)
}

func TestSyncPlanGenerator_DatabaseOperations(t *testing.T) {
	boolPtr := func(b bool) *bool { return &b }

	tests := []struct {
		name           string
		from           func() Schema
		to             func() Schema
		wantOperations []expectedOperation
	}{
		{
			name: "database created",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addDatabase("db2").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelDatabase, action: ActionCreate, canLoseData: boolPtr(false), statements: []string{"CREATE DATABASE `db2`;"}},
			},
		},
		{
			name: "database created with a table",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addDatabase("db2").
					addTable("db2", "snacks", "MergeTree", []string{"id"}, []Column{{Name: "id", Type: "UInt64"}}).
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelDatabase, action: ActionCreate, canLoseData: boolPtr(false), statements: []string{"CREATE DATABASE `db2`;"}},
				{level: LevelTable, action: ActionCreate, canLoseData: boolPtr(false)},
			},
		},
		{
			name: "database dropped",
			from: func() Schema {
				return baseSchema().
					addDatabase("db2").
					build()
			},
			to: func() Schema { return baseSchema().build() },
			wantOperations: []expectedOperation{
				{level: LevelDatabase, action: ActionDrop, canLoseData: boolPtr(true), statements: []string{"DROP DATABASE IF EXISTS `db2`;"}},
			},
		},
	}

	runTests(t, tests)
}

func TestSyncPlanGenerator_FunctionOperations(t *testing.T) {
	boolPtr := func(b bool) *bool { return &b }

	tests := []struct {
		name           string
		from           func() Schema
		to             func() Schema
		wantOperations []expectedOperation
	}{
		{
			name: "function added",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addFunction("double", "CREATE FUNCTION double AS (x) -> x * 2").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelFunction, action: ActionCreate, canLoseData: boolPtr(false), statements: []string{"CREATE FUNCTION double AS (x) -> x * 2;"}},
			},
		},
		{
			name: "function removed",
			from: func() Schema {
				return baseSchema().
					addFunction("double", "CREATE FUNCTION double AS (x) -> x * 2").
					build()
			},
			to: func() Schema { return baseSchema().build() },
			wantOperations: []expectedOperation{
				{level: LevelFunction, action: ActionDrop, canLoseData: boolPtr(true), statements: []string{"DROP FUNCTION IF EXISTS double;"}},
			},
		},
		{
			name: "function body changed",
			from: func() Schema {
				return baseSchema().
					addFunction("double", "CREATE FUNCTION double AS (x) -> x * 2").
					build()
			},
			to: func() Schema {
				return baseSchema().
					addFunction("double", "CREATE FUNCTION double AS (x) -> x + x").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelFunction, action: ActionDrop, canLoseData: boolPtr(true), statements: []string{"DROP FUNCTION IF EXISTS double;"}},
				{level: LevelFunction, action: ActionCreate, canLoseData: boolPtr(false), statements: []string{"CREATE FUNCTION double AS (x) -> x + x;"}},
			},
		},
		{
			name: "function unchanged",
			from: func() Schema {
				return baseSchema().
					addFunction("double", "CREATE FUNCTION double AS (x) -> x * 2").
					build()
			},
			to: func() Schema {
				return baseSchema().
					addFunction("double", "CREATE FUNCTION double AS (x) -> x * 2").
					build()
			},
			wantOperations: []expectedOperation{},
		},
	}

	runTests(t, tests)
}

func TestSyncPlanGenerator_DictionaryOperations(t *testing.T) {
	boolPtr := func(b bool) *bool { return &b }

	dictV1 := "CREATE DICTIONARY db1.d (`id` UUID) PRIMARY KEY id SOURCE(CLICKHOUSE(QUERY 'SELECT id FROM db1.users')) LIFETIME(MIN 0 MAX 0) LAYOUT(COMPLEX_KEY_HASHED())"
	dictV2 := "CREATE DICTIONARY db1.d (`id` UUID) PRIMARY KEY id SOURCE(CLICKHOUSE(QUERY 'SELECT id FROM db1.orders')) LIFETIME(MIN 0 MAX 0) LAYOUT(COMPLEX_KEY_HASHED())"

	tests := []struct {
		name           string
		from           func() Schema
		to             func() Schema
		wantOperations []expectedOperation
	}{
		{
			name: "dictionary added",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().addDictionary("db1", "d", dictV1).build()
			},
			wantOperations: []expectedOperation{
				{level: LevelDictionary, action: ActionCreate, canLoseData: boolPtr(false), statements: []string{dictV1 + ";"}},
			},
		},
		{
			name: "dictionary removed",
			from: func() Schema {
				return baseSchema().addDictionary("db1", "d", dictV1).build()
			},
			to: func() Schema { return baseSchema().build() },
			wantOperations: []expectedOperation{
				{level: LevelDictionary, action: ActionDrop, canLoseData: boolPtr(true), statements: []string{"DROP DICTIONARY IF EXISTS `db1`.`d`;"}},
			},
		},
		{
			name: "dictionary body changed",
			from: func() Schema {
				return baseSchema().addDictionary("db1", "d", dictV1).build()
			},
			to: func() Schema {
				return baseSchema().addDictionary("db1", "d", dictV2).build()
			},
			wantOperations: []expectedOperation{
				{level: LevelDictionary, action: ActionDrop, canLoseData: boolPtr(true), statements: []string{"DROP DICTIONARY IF EXISTS `db1`.`d`;"}},
				{level: LevelDictionary, action: ActionCreate, canLoseData: boolPtr(false), statements: []string{dictV2 + ";"}},
			},
		},
		{
			name: "dictionary unchanged",
			from: func() Schema {
				return baseSchema().addDictionary("db1", "d", dictV1).build()
			},
			to: func() Schema {
				return baseSchema().addDictionary("db1", "d", dictV1).build()
			},
			wantOperations: []expectedOperation{},
		},
	}

	runTests(t, tests)
}

func TestSyncPlanGenerator_MaterializedViewOperations(t *testing.T) {
	boolPtr := func(b bool) *bool { return &b }

	mvV1 := "CREATE MATERIALIZED VIEW db1.mv TO db1.users (`id` Int32) AS SELECT id FROM db1.orders"
	mvV2 := "CREATE MATERIALIZED VIEW db1.mv TO db1.users (`id` Int32) AS SELECT id FROM db1.orders WHERE id > 0"

	tests := []struct {
		name           string
		from           func() Schema
		to             func() Schema
		wantOperations []expectedOperation
	}{
		{
			name: "materialized view added",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().addMaterializedView("db1", "mv", mvV1).build()
			},
			wantOperations: []expectedOperation{
				{level: LevelMaterializedView, action: ActionCreate, canLoseData: boolPtr(false), statements: []string{mvV1 + ";"}},
			},
		},
		{
			name: "materialized view removed",
			from: func() Schema {
				return baseSchema().addMaterializedView("db1", "mv", mvV1).build()
			},
			to: func() Schema { return baseSchema().build() },
			wantOperations: []expectedOperation{
				{level: LevelMaterializedView, action: ActionDrop, canLoseData: boolPtr(true), statements: []string{"DROP VIEW IF EXISTS `db1`.`mv`;"}},
			},
		},
		{
			name: "materialized view body changed",
			from: func() Schema {
				return baseSchema().addMaterializedView("db1", "mv", mvV1).build()
			},
			to: func() Schema {
				return baseSchema().addMaterializedView("db1", "mv", mvV2).build()
			},
			wantOperations: []expectedOperation{
				{level: LevelMaterializedView, action: ActionDrop, canLoseData: boolPtr(true), statements: []string{"DROP VIEW IF EXISTS `db1`.`mv`;"}},
				{level: LevelMaterializedView, action: ActionCreate, canLoseData: boolPtr(false), statements: []string{mvV2 + ";"}},
			},
		},
		{
			name: "materialized view unchanged",
			from: func() Schema {
				return baseSchema().addMaterializedView("db1", "mv", mvV1).build()
			},
			to: func() Schema {
				return baseSchema().addMaterializedView("db1", "mv", mvV1).build()
			},
			wantOperations: []expectedOperation{},
		},
	}

	runTests(t, tests)
}

func TestSyncPlanGenerator_ViewOperations(t *testing.T) {
	boolPtr := func(b bool) *bool { return &b }

	viewV1 := "CREATE VIEW db1.v AS SELECT id FROM db1.orders"
	viewV2 := "CREATE VIEW db1.v AS SELECT id FROM db1.orders WHERE id > 0"

	tests := []struct {
		name           string
		from           func() Schema
		to             func() Schema
		wantOperations []expectedOperation
	}{
		{
			name: "view added",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().addView("db1", "v", viewV1).build()
			},
			wantOperations: []expectedOperation{
				{level: LevelView, action: ActionCreate, canLoseData: boolPtr(false), statements: []string{viewV1 + ";"}},
			},
		},
		{
			name: "view removed",
			from: func() Schema {
				return baseSchema().addView("db1", "v", viewV1).build()
			},
			to: func() Schema { return baseSchema().build() },
			wantOperations: []expectedOperation{
				{level: LevelView, action: ActionDrop, canLoseData: boolPtr(false), statements: []string{"DROP VIEW IF EXISTS `db1`.`v`;"}},
			},
		},
		{
			name: "view body changed",
			from: func() Schema {
				return baseSchema().addView("db1", "v", viewV1).build()
			},
			to: func() Schema {
				return baseSchema().addView("db1", "v", viewV2).build()
			},
			wantOperations: []expectedOperation{
				{level: LevelView, action: ActionDrop, canLoseData: boolPtr(false), statements: []string{"DROP VIEW IF EXISTS `db1`.`v`;"}},
				{level: LevelView, action: ActionCreate, canLoseData: boolPtr(false), statements: []string{viewV2 + ";"}},
			},
		},
		{
			name: "view unchanged",
			from: func() Schema {
				return baseSchema().addView("db1", "v", viewV1).build()
			},
			to: func() Schema {
				return baseSchema().addView("db1", "v", viewV1).build()
			},
			wantOperations: []expectedOperation{},
		},
	}

	runTests(t, tests)
}

func TestSyncPlanGenerator_MixedOperations(t *testing.T) {
	tests := []struct {
		name           string
		from           func() Schema
		to             func() Schema
		wantOperations []expectedOperation
	}{
		{
			name: "multiple changes across tables",
			from: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "old_field", "String").
					build()
			},
			to: func() Schema {
				return baseSchema().
					addColumn("db1", "users", "email", "String").
					removeTable("db1", "orders").
					addTable("db1", "products", "MergeTree", []string{"id"}, []Column{
						{Name: "id", Type: "Int32"},
					}).
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionDrop, statements: []string{"ALTER TABLE `db1`.`users` DROP COLUMN IF EXISTS `old_field`;"}},
				{level: LevelColumn, action: ActionCreate, statements: []string{"ALTER TABLE `db1`.`users` ADD COLUMN `email` String AFTER `name`;"}},
				{level: LevelTable, action: ActionDrop, statements: []string{"DROP TABLE IF EXISTS `db1`.`orders`;"}},
				{level: LevelTable, action: ActionCreate, statements: []string{
					"CREATE TABLE `db1`.`products` (`id` Int32) ENGINE = MergeTree ORDER BY id;",
				}},
			},
		},
		{
			name:           "no changes",
			from:           func() Schema { return baseSchema().build() },
			to:             func() Schema { return baseSchema().build() },
			wantOperations: []expectedOperation{},
		},
	}

	runTests(t, tests)
}

func TestSyncPlanGenerator_TableSettings(t *testing.T) {
	tests := []struct {
		name           string
		from           func() Schema
		to             func() Schema
		wantOperations []expectedOperation
	}{
		{
			name: "setting added on target",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					setTableSetting("db1", "users", "index_granularity", "8192").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionAlter, statements: []string{
					"ALTER TABLE `db1`.`users` MODIFY SETTING index_granularity = 8192;",
				}},
			},
		},
		{
			name: "setting removed on target",
			from: func() Schema {
				return baseSchema().
					setTableSetting("db1", "users", "index_granularity", "8192").
					build()
			},
			to: func() Schema { return baseSchema().build() },
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionAlter, statements: []string{
					"ALTER TABLE `db1`.`users` RESET SETTING index_granularity;",
				}},
			},
		},
		{
			name: "setting value changed",
			from: func() Schema {
				return baseSchema().
					setTableSetting("db1", "users", "index_granularity", "8192").
					build()
			},
			to: func() Schema {
				return baseSchema().
					setTableSetting("db1", "users", "index_granularity", "16384").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionAlter, statements: []string{
					"ALTER TABLE `db1`.`users` MODIFY SETTING index_granularity = 16384;",
				}},
			},
		},
		{
			name: "multiple changes: added, removed, and value changed",
			from: func() Schema {
				return baseSchema().
					setTableSetting("db1", "users", "index_granularity", "8192").
					setTableSetting("db1", "users", "ttl_only_drop_parts", "0").
					build()
			},
			to: func() Schema {
				return baseSchema().
					setTableSetting("db1", "users", "index_granularity", "16384").
					setTableSetting("db1", "users", "allow_nullable_key", "1").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionAlter, statements: []string{
					"ALTER TABLE `db1`.`users` MODIFY SETTING allow_nullable_key = 1, index_granularity = 16384;",
				}},
				{level: LevelTable, action: ActionAlter, statements: []string{
					"ALTER TABLE `db1`.`users` RESET SETTING ttl_only_drop_parts;",
				}},
			},
		},
		{
			name: "settings identical on both sides emit no operations",
			from: func() Schema {
				return baseSchema().
					setTableSetting("db1", "users", "index_granularity", "8192").
					build()
			},
			to: func() Schema {
				return baseSchema().
					setTableSetting("db1", "users", "index_granularity", "8192").
					build()
			},
			wantOperations: []expectedOperation{},
		},
		{
			name: "engine change subsumes settings change (drop+recreate, no ALTER SETTING)",
			from: func() Schema {
				return baseSchema().
					setTableSetting("db1", "users", "index_granularity", "8192").
					build()
			},
			to: func() Schema {
				return baseSchema().
					setTableEngine("db1", "users", "ReplacingMergeTree").
					setTableSetting("db1", "users", "index_granularity", "16384").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionDrop, statements: []string{"DROP TABLE IF EXISTS `db1`.`users`;"}},
				{level: LevelTable, action: ActionCreate},
			},
		},
	}

	runTests(t, tests)
}

func TestSyncPlanGenerator_TableProjections(t *testing.T) {
	tests := []struct {
		name           string
		from           func() Schema
		to             func() Schema
		wantOperations []expectedOperation
	}{
		{
			name: "projection added on target",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					setTableProjection("db1", "users", "proj_by_name", "SELECT * ORDER BY name").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionAlter, statements: []string{
					"ALTER TABLE `db1`.`users` ADD PROJECTION proj_by_name (SELECT * ORDER BY name);",
				}},
			},
		},
		{
			name: "projection removed on target",
			from: func() Schema {
				return baseSchema().
					setTableProjection("db1", "users", "proj_by_name", "SELECT * ORDER BY name").
					build()
			},
			to: func() Schema { return baseSchema().build() },
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionAlter, statements: []string{
					"ALTER TABLE `db1`.`users` DROP PROJECTION proj_by_name;",
				}},
			},
		},
		{
			name: "projection body changed: drop + add",
			from: func() Schema {
				return baseSchema().
					setTableProjection("db1", "users", "proj_by_name", "SELECT * ORDER BY name").
					build()
			},
			to: func() Schema {
				return baseSchema().
					setTableProjection("db1", "users", "proj_by_name", "SELECT id, name ORDER BY name").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionAlter, statements: []string{
					"ALTER TABLE `db1`.`users` DROP PROJECTION proj_by_name;",
				}},
				{level: LevelTable, action: ActionAlter, statements: []string{
					"ALTER TABLE `db1`.`users` ADD PROJECTION proj_by_name (SELECT id, name ORDER BY name);",
				}},
			},
		},
		{
			name: "multiple changes: added, removed, body changed (deterministic order)",
			from: func() Schema {
				return baseSchema().
					setTableProjection("db1", "users", "proj_old", "SELECT * ORDER BY id").
					setTableProjection("db1", "users", "proj_keep", "SELECT * ORDER BY name").
					build()
			},
			to: func() Schema {
				return baseSchema().
					setTableProjection("db1", "users", "proj_keep", "SELECT id ORDER BY name").
					setTableProjection("db1", "users", "proj_new", "SELECT * ORDER BY id").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionAlter, statements: []string{
					"ALTER TABLE `db1`.`users` DROP PROJECTION proj_keep;",
				}},
				{level: LevelTable, action: ActionAlter, statements: []string{
					"ALTER TABLE `db1`.`users` DROP PROJECTION proj_old;",
				}},
				{level: LevelTable, action: ActionAlter, statements: []string{
					"ALTER TABLE `db1`.`users` ADD PROJECTION proj_keep (SELECT id ORDER BY name);",
				}},
				{level: LevelTable, action: ActionAlter, statements: []string{
					"ALTER TABLE `db1`.`users` ADD PROJECTION proj_new (SELECT * ORDER BY id);",
				}},
			},
		},
		{
			name: "identical projections emit no operations",
			from: func() Schema {
				return baseSchema().
					setTableProjection("db1", "users", "proj_by_name", "SELECT * ORDER BY name").
					build()
			},
			to: func() Schema {
				return baseSchema().
					setTableProjection("db1", "users", "proj_by_name", "SELECT * ORDER BY name").
					build()
			},
			wantOperations: []expectedOperation{},
		},
		{
			name: "new table with projection emits PROJECTION inline in CREATE TABLE",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addTable("db1", "events", "MergeTree", []string{"id"}, []Column{
						{Name: "id", Type: "Int32"},
						{Name: "user_id", Type: "Int32"},
					}).
					setTableProjection("db1", "events", "proj_by_user", "SELECT * ORDER BY user_id").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionCreate, statements: []string{
					"CREATE TABLE `db1`.`events` (`id` Int32, `user_id` Int32, PROJECTION proj_by_user (SELECT * ORDER BY user_id)) ENGINE = MergeTree ORDER BY id;",
				}},
			},
		},
		{
			name: "engine change subsumes projection change (drop+recreate, no ALTER PROJECTION)",
			from: func() Schema {
				return baseSchema().
					setTableProjection("db1", "users", "proj_by_name", "SELECT * ORDER BY name").
					build()
			},
			to: func() Schema {
				return baseSchema().
					setTableEngine("db1", "users", "ReplacingMergeTree").
					setTableProjection("db1", "users", "proj_by_id", "SELECT * ORDER BY id").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionDrop, statements: []string{"DROP TABLE IF EXISTS `db1`.`users`;"}},
				{level: LevelTable, action: ActionCreate},
			},
		},
	}

	runTests(t, tests)
}

func TestSyncPlanGenerator_TableIndexes(t *testing.T) {
	const bloom = "name TYPE bloom_filter GRANULARITY 1"
	tests := []struct {
		name           string
		from           func() Schema
		to             func() Schema
		wantOperations []expectedOperation
	}{
		{
			name: "new table with indexes emits INDEX inline in CREATE TABLE",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().
					addTable("db1", "idx_case", "MergeTree", []string{"id"}, []Column{
						{Name: "id", Type: "UInt32"},
						{Name: "tags", Type: "Array(UInt32)"},
					}).
					setTableIndex("db1", "idx_case", "idx_tags", "tags TYPE bloom_filter GRANULARITY 1").
					setTableIndex("db1", "idx_case", "idx_id", "id TYPE minmax GRANULARITY 1").
					build()
			},
			wantOperations: []expectedOperation{
				{level: LevelTable, action: ActionCreate, statements: []string{
					"CREATE TABLE `db1`.`idx_case` (`id` UInt32, `tags` Array(UInt32), INDEX idx_tags tags TYPE bloom_filter GRANULARITY 1, INDEX idx_id id TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY id;",
				}},
			},
		},
		{
			name: "index added on target",
			from: func() Schema { return baseSchema().build() },
			to: func() Schema {
				return baseSchema().setTableIndex("db1", "users", "idx_name", bloom).build()
			},
			wantOperations: []expectedOperation{
				{level: LevelIndex, action: ActionCreate, statements: []string{
					"ALTER TABLE `db1`.`users` ADD INDEX idx_name name TYPE bloom_filter GRANULARITY 1;",
				}},
			},
		},
		{
			name: "index removed on target",
			from: func() Schema {
				return baseSchema().setTableIndex("db1", "users", "idx_name", bloom).build()
			},
			to: func() Schema { return baseSchema().build() },
			wantOperations: []expectedOperation{
				{level: LevelIndex, action: ActionDrop, statements: []string{
					"ALTER TABLE `db1`.`users` DROP INDEX idx_name;",
				}},
			},
		},
		{
			name: "index definition changed: drop + add",
			from: func() Schema {
				return baseSchema().setTableIndex("db1", "users", "idx_name", bloom).build()
			},
			to: func() Schema {
				return baseSchema().setTableIndex("db1", "users", "idx_name", "name TYPE bloom_filter GRANULARITY 4").build()
			},
			wantOperations: []expectedOperation{
				{level: LevelIndex, action: ActionDrop, statements: []string{
					"ALTER TABLE `db1`.`users` DROP INDEX idx_name;",
				}},
				{level: LevelIndex, action: ActionCreate, statements: []string{
					"ALTER TABLE `db1`.`users` ADD INDEX idx_name name TYPE bloom_filter GRANULARITY 4;",
				}},
			},
		},
		{
			name: "identical indexes emit no operations",
			from: func() Schema {
				return baseSchema().setTableIndex("db1", "users", "idx_name", bloom).build()
			},
			to: func() Schema {
				return baseSchema().setTableIndex("db1", "users", "idx_name", bloom).build()
			},
			wantOperations: []expectedOperation{},
		},
	}

	runTests(t, tests)
}

// sampleTypeAliases returns a representative subset of the alias map that
// system.data_type_families produces. Used in unit tests instead of a live DB query.
func sampleTypeAliases() map[string]string {
	return map[string]string{
		"BOOL":              "Bool",
		"BOOLEAN":           "Bool",
		"INTEGER":           "Int32",
		"INT":               "Int32",
		"TINYINT":           "Int8",
		"SMALLINT":          "Int16",
		"BIGINT":            "Int64",
		"FLOAT":             "Float32",
		"DOUBLE":            "Float64",
		"DOUBLE PRECISION":  "Float64",
		"REAL":              "Float32",
		"VARCHAR":           "String",
		"TEXT":              "String",
		"CHAR":              "String",
		"TINYINT UNSIGNED":  "UInt8",
		"SMALLINT UNSIGNED": "UInt16",
		"INTEGER UNSIGNED":  "UInt32",
		"INT UNSIGNED":      "UInt32",
		"BIGINT UNSIGNED":   "UInt64",
		"TIMESTAMP":         "DateTime",
	}
}

// runTests is a helper that executes table-driven tests
func runTests(t *testing.T, tests []struct {
	name           string
	from           func() Schema
	to             func() Schema
	wantOperations []expectedOperation
}) {
	runTestsWithConfig(t, tests, GeneratorConfig{
		TableRenameSimilarityThreshold:  0.80,
		ColumnRenameSimilarityThreshold: 0.70,
	})
}

// runTestsWithConfig is like runTests but accepts an explicit GeneratorConfig.
func runTestsWithConfig(t *testing.T, tests []struct {
	name           string
	from           func() Schema
	to             func() Schema
	wantOperations []expectedOperation
}, config GeneratorConfig) {
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			from := tt.from()
			to := tt.to()
			combined := NewCombinedSchema(from, to)

			generator := NewSyncPlanGenerator(config)

			plan := generator.Generate(combined)

			if len(plan.Strategies) == 0 {
				t.Fatal("Expected at least one strategy")
			}

			strategy := plan.Strategies[0]

			// Check that we have the expected number of operations
			if len(strategy.Operations) != len(tt.wantOperations) {
				t.Errorf("Expected %d operations, got %d", len(tt.wantOperations), len(strategy.Operations))
				t.Logf("Got operations:")
				for _, op := range strategy.Operations {
					t.Logf("  - %s %s (canLoseData: %v) statements: %v", op.Level, op.Action, op.CanLoseData, op.Statements)
				}
			}

			// Check that each expected operation exists
			for _, want := range tt.wantOperations {
				if !hasOperationWithDestructive(strategy, want) {
					t.Errorf("Missing expected operation: %s %s", want.level, want.action)
				}
			}
		})
	}
}

func TestSyncPlanGenerator_TypeNormalization(t *testing.T) {
	cfg := GeneratorConfig{
		TableRenameSimilarityThreshold:  0.80,
		ColumnRenameSimilarityThreshold: 0.70,
		TypeAliases:                     sampleTypeAliases(),
	}

	tests := []struct {
		name           string
		from           func() Schema
		to             func() Schema
		wantOperations []expectedOperation
	}{
		{
			// INTEGER is a SQL alias for Int32 — should not generate MODIFY COLUMN
			name: "SQL alias INTEGER equals canonical Int32",
			from: func() Schema {
				return baseSchema().setColumnType("db1", "users", "id", "INTEGER").build()
			},
			to: func() Schema { return baseSchema().build() }, // id is Int32
			wantOperations: []expectedOperation{},
		},
		{
			// Reverse: canonical on left, alias on right
			name: "canonical Int32 equals SQL alias INTEGER",
			from: func() Schema { return baseSchema().build() }, // id is Int32
			to: func() Schema {
				return baseSchema().setColumnType("db1", "users", "id", "INTEGER").build()
			},
			wantOperations: []expectedOperation{},
		},
		{
			// DOUBLE is a SQL alias for Float64
			name: "SQL alias DOUBLE equals canonical Float64",
			from: func() Schema {
				return baseSchema().setColumnType("db1", "users", "id", "DOUBLE").build()
			},
			to: func() Schema {
				return baseSchema().setColumnType("db1", "users", "id", "Float64").build()
			},
			wantOperations: []expectedOperation{},
		},
		{
			// DateTime64 timezone: single quotes stripped in system.columns.type
			name: "DateTime64 with quoted timezone equals unquoted",
			from: func() Schema {
				return baseSchema().setColumnType("db1", "users", "id", "DateTime64(3, UTC)").build()
			},
			to: func() Schema {
				return baseSchema().setColumnType("db1", "users", "id", "DateTime64(3, 'UTC')").build()
			},
			wantOperations: []expectedOperation{},
		},
		{
			// Genuinely different types must still generate MODIFY COLUMN
			name: "genuinely different types generate MODIFY COLUMN",
			from: func() Schema {
				return baseSchema().setColumnType("db1", "users", "id", "Int32").build()
			},
			to: func() Schema {
				return baseSchema().setColumnType("db1", "users", "id", "Int64").build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionAlter},
			},
		},
		{
			// '0' and 0 are the same default — system.columns.default_expression varies by server
			name: "quoted numeric default equals unquoted",
			from: func() Schema {
				return baseSchema().setColumnDefault("db1", "users", "id", "'0'").build()
			},
			to: func() Schema {
				return baseSchema().setColumnDefault("db1", "users", "id", "0").build()
			},
			wantOperations: []expectedOperation{},
		},
		{
			// 'false' and false are the same default for Bool columns
			name: "quoted boolean default equals unquoted",
			from: func() Schema {
				return baseSchema().setColumnDefault("db1", "users", "name", "'false'").build()
			},
			to: func() Schema {
				return baseSchema().setColumnDefault("db1", "users", "name", "false").build()
			},
			wantOperations: []expectedOperation{},
		},
		{
			// String defaults like 'hello' must not be incorrectly collapsed
			name: "string default is not equivalent to bare word",
			from: func() Schema {
				return baseSchema().setColumnDefault("db1", "users", "name", "'hello'").build()
			},
			to: func() Schema {
				return baseSchema().setColumnDefault("db1", "users", "name", "hello").build()
			},
			wantOperations: []expectedOperation{
				{level: LevelColumn, action: ActionAlter},
			},
		},
	}

	runTestsWithConfig(t, tests, cfg)
}

// hasOperationWithDestructive checks if an operation exists, optionally checking destructive flag
func hasOperationWithDestructive(strategy Strategy, want expectedOperation) bool {
	for _, op := range strategy.Operations {
		if op.Level == want.level && op.Action == want.action {
			if want.canLoseData != nil && op.CanLoseData != *want.canLoseData {
				continue // canLoseData flag doesn't match
			}
			if want.statements != nil && !reflect.DeepEqual(op.Statements, want.statements) {
				continue // statements don't match
			}
			return true
		}
	}
	return false
}
