package models

import "fmt"

// schemaBuilder provides a fluent API for building test Schemas.
// Start with baseSchema() and apply mutations for each test case.
type schemaBuilder struct {
	schema Schema
}

// baseSchema returns a baseline Schema with realistic test data.
// Tests can clone and mutate this to create specific scenarios.
func baseSchema() *schemaBuilder {
	return &schemaBuilder{
		schema: Schema{
			Databases: []Database{
				{
					Name: "db1",
					Tables: []Table{
						{
							Name:    "users",
							Engine:  "MergeTree",
							OrderBy: []string{"id"},
							Columns: []Column{
								{Name: "id", Type: "Int32"},
								{Name: "name", Type: "String"},
							},
						},
						{
							Name:    "orders",
							Engine:  "MergeTree",
							OrderBy: []string{"id"},
							Columns: []Column{
								{Name: "id", Type: "Int32"},
								{Name: "user_id", Type: "Int32"},
								{Name: "amount", Type: "Decimal(10,2)"},
							},
						},
					},
				},
			},
		},
	}
}

// build returns the constructed Schema.
func (b *schemaBuilder) build() Schema {
	return b.schema
}

// clone creates a deep copy of the schema for independent mutations.
func (b *schemaBuilder) clone() *schemaBuilder {
	cloned := &schemaBuilder{
		schema: Schema{
			Databases:         make([]Database, len(b.schema.Databases)),
			Functions:         append([]Function{}, b.schema.Functions...),
			Dictionaries:      append([]Dictionary{}, b.schema.Dictionaries...),
			MaterializedViews: append([]MaterializedView{}, b.schema.MaterializedViews...),
			Views:             append([]View{}, b.schema.Views...),
		},
	}
	for i, db := range b.schema.Databases {
		cloned.schema.Databases[i] = Database{
			Name:   db.Name,
			Tables: make([]Table, len(db.Tables)),
		}
		for j, tbl := range db.Tables {
			cloned.schema.Databases[i].Tables[j] = Table{
				Name:        tbl.Name,
				Engine:      tbl.Engine,
				EngineArgs:  tbl.EngineArgs,
				OrderBy:     append([]string{}, tbl.OrderBy...),
				PrimaryKey:  append([]string{}, tbl.PrimaryKey...),
				PartitionBy: tbl.PartitionBy,
				Settings:    make(map[string]string),
				Projections: make(map[string]string),
				Indexes:     append([]Index{}, tbl.Indexes...),
				Columns:     make([]Column, len(tbl.Columns)),
				TTL:         tbl.TTL,
			}
			for k, v := range tbl.Settings {
				cloned.schema.Databases[i].Tables[j].Settings[k] = v
			}
			for k, v := range tbl.Projections {
				cloned.schema.Databases[i].Tables[j].Projections[k] = v
			}
			for k, col := range tbl.Columns {
				cloned.schema.Databases[i].Tables[j].Columns[k] = Column{
					Name:              col.Name,
					Type:              col.Type,
					DefaultKind:       col.DefaultKind,
					DefaultExpression: col.DefaultExpression,
					CompressionCodec:  col.CompressionCodec,
					Comment:           col.Comment,
					TTL:               col.TTL,
				}
			}
		}
	}
	return cloned
}

// addColumn adds a new column to an existing table.
// An optional pos argument inserts the column at that index (0-based).
// Omitting pos appends to the end. Panics if pos exceeds the column count.
func (b *schemaBuilder) addColumn(dbName, tableName, colName, colType string, pos ...int) *schemaBuilder {
	for i := range b.schema.Databases {
		if b.schema.Databases[i].Name != dbName {
			continue
		}
		for j := range b.schema.Databases[i].Tables {
			if b.schema.Databases[i].Tables[j].Name != tableName {
				continue
			}
			cols := b.schema.Databases[i].Tables[j].Columns
			col := Column{Name: colName, Type: colType}
			if len(pos) == 0 {
				b.schema.Databases[i].Tables[j].Columns = append(cols, col)
			} else {
				p := pos[0]
				if p < 0 || p > len(cols) {
					panic(fmt.Sprintf("addColumn: position %d out of range [0, %d]", p, len(cols)))
				}
				cols = append(cols, Column{})
				copy(cols[p+1:], cols[p:])
				cols[p] = col
				b.schema.Databases[i].Tables[j].Columns = cols
			}
			return b
		}
	}
	return b
}

// removeColumn removes a column from a table.
func (b *schemaBuilder) removeColumn(dbName, tableName, colName string) *schemaBuilder {
	for i := range b.schema.Databases {
		if b.schema.Databases[i].Name != dbName {
			continue
		}
		for j := range b.schema.Databases[i].Tables {
			if b.schema.Databases[i].Tables[j].Name != tableName {
				continue
			}
			columns := b.schema.Databases[i].Tables[j].Columns
			for k, col := range columns {
				if col.Name == colName {
					b.schema.Databases[i].Tables[j].Columns = append(columns[:k], columns[k+1:]...)
					return b
				}
			}
		}
	}
	return b
}

// setColumnType changes the type of a column.
func (b *schemaBuilder) setColumnType(dbName, tableName, colName, newType string) *schemaBuilder {
	for i := range b.schema.Databases {
		if b.schema.Databases[i].Name != dbName {
			continue
		}
		for j := range b.schema.Databases[i].Tables {
			if b.schema.Databases[i].Tables[j].Name != tableName {
				continue
			}
			for k := range b.schema.Databases[i].Tables[j].Columns {
				if b.schema.Databases[i].Tables[j].Columns[k].Name == colName {
					b.schema.Databases[i].Tables[j].Columns[k].Type = newType
					return b
				}
			}
		}
	}
	return b
}

// setColumnDefault sets a plain DEFAULT expression on a column. Empty removes it.
func (b *schemaBuilder) setColumnDefault(dbName, tableName, colName, defaultExpr string) *schemaBuilder {
	kind := "DEFAULT"
	if defaultExpr == "" {
		kind = ""
	}
	return b.setColumnDefaultKind(dbName, tableName, colName, kind, defaultExpr)
}

// setColumnDefaultKind sets the default kind (DEFAULT, MATERIALIZED, ALIAS, EPHEMERAL)
// and expression of a column. Empty kind removes the default.
func (b *schemaBuilder) setColumnDefaultKind(dbName, tableName, colName, kind, defaultExpr string) *schemaBuilder {
	for i := range b.schema.Databases {
		if b.schema.Databases[i].Name != dbName {
			continue
		}
		for j := range b.schema.Databases[i].Tables {
			if b.schema.Databases[i].Tables[j].Name != tableName {
				continue
			}
			for k := range b.schema.Databases[i].Tables[j].Columns {
				if b.schema.Databases[i].Tables[j].Columns[k].Name == colName {
					b.schema.Databases[i].Tables[j].Columns[k].DefaultKind = kind
					b.schema.Databases[i].Tables[j].Columns[k].DefaultExpression = defaultExpr
					return b
				}
			}
		}
	}
	return b
}

// setColumnCodec sets the compression codec of a column, e.g. "CODEC(ZSTD(3))".
func (b *schemaBuilder) setColumnCodec(dbName, tableName, colName, codec string) *schemaBuilder {
	return b.updateColumn(dbName, tableName, colName, func(c *Column) { c.CompressionCodec = codec })
}

// setColumnComment sets the comment of a column.
func (b *schemaBuilder) setColumnComment(dbName, tableName, colName, comment string) *schemaBuilder {
	return b.updateColumn(dbName, tableName, colName, func(c *Column) { c.Comment = comment })
}

// setColumnTTL sets the TTL expression of a column. Empty removes it.
func (b *schemaBuilder) setColumnTTL(dbName, tableName, colName, ttl string) *schemaBuilder {
	return b.updateColumn(dbName, tableName, colName, func(c *Column) { c.TTL = ttl })
}

// setTableTTL sets the TTL expression of a table. Empty removes it.
func (b *schemaBuilder) setTableTTL(dbName, tableName, ttl string) *schemaBuilder {
	for i := range b.schema.Databases {
		if b.schema.Databases[i].Name != dbName {
			continue
		}
		for j := range b.schema.Databases[i].Tables {
			if b.schema.Databases[i].Tables[j].Name == tableName {
				b.schema.Databases[i].Tables[j].TTL = ttl
				return b
			}
		}
	}
	return b
}

// updateColumn applies fn to the named column. Does nothing if the column is not found.
func (b *schemaBuilder) updateColumn(dbName, tableName, colName string, fn func(*Column)) *schemaBuilder {
	for i := range b.schema.Databases {
		if b.schema.Databases[i].Name != dbName {
			continue
		}
		for j := range b.schema.Databases[i].Tables {
			if b.schema.Databases[i].Tables[j].Name != tableName {
				continue
			}
			for k := range b.schema.Databases[i].Tables[j].Columns {
				if b.schema.Databases[i].Tables[j].Columns[k].Name == colName {
					fn(&b.schema.Databases[i].Tables[j].Columns[k])
					return b
				}
			}
		}
	}
	return b
}

// addTable adds a new table to a database.
func (b *schemaBuilder) addTable(dbName, tableName, engine string, orderBy []string, columns []Column) *schemaBuilder {
	for i := range b.schema.Databases {
		if b.schema.Databases[i].Name == dbName {
			b.schema.Databases[i].Tables = append(
				b.schema.Databases[i].Tables,
				Table{
					Name:        tableName,
					Engine:      engine,
					OrderBy:     orderBy,
					Columns:     columns,
					Settings:    make(map[string]string),
					Projections: make(map[string]string),
				},
			)
			return b
		}
	}
	return b
}

// removeTable removes a table from a database.
func (b *schemaBuilder) removeTable(dbName, tableName string) *schemaBuilder {
	for i := range b.schema.Databases {
		if b.schema.Databases[i].Name != dbName {
			continue
		}
		tables := b.schema.Databases[i].Tables
		for j, table := range tables {
			if table.Name == tableName {
				b.schema.Databases[i].Tables = append(tables[:j], tables[j+1:]...)
				return b
			}
		}
	}
	return b
}

// setTableEngine changes a table's engine.
func (b *schemaBuilder) setTableEngine(dbName, tableName, newEngine string) *schemaBuilder {
	for i := range b.schema.Databases {
		if b.schema.Databases[i].Name != dbName {
			continue
		}
		for j := range b.schema.Databases[i].Tables {
			if b.schema.Databases[i].Tables[j].Name == tableName {
				b.schema.Databases[i].Tables[j].Engine = newEngine
				return b
			}
		}
	}
	return b
}

// setTableEngineArgs sets a table's EngineArgs (the parenthesized engine
// argument list, e.g. "xo_received_at" for ReplacingMergeTree(xo_received_at)).
func (b *schemaBuilder) setTableEngineArgs(dbName, tableName, args string) *schemaBuilder {
	for i := range b.schema.Databases {
		if b.schema.Databases[i].Name != dbName {
			continue
		}
		for j := range b.schema.Databases[i].Tables {
			if b.schema.Databases[i].Tables[j].Name == tableName {
				b.schema.Databases[i].Tables[j].EngineArgs = args
				return b
			}
		}
	}
	return b
}

// setTablePrimaryKey changes a table's PRIMARY KEY clause.
func (b *schemaBuilder) setTablePrimaryKey(dbName, tableName string, primaryKey []string) *schemaBuilder {
	for i := range b.schema.Databases {
		if b.schema.Databases[i].Name != dbName {
			continue
		}
		for j := range b.schema.Databases[i].Tables {
			if b.schema.Databases[i].Tables[j].Name == tableName {
				b.schema.Databases[i].Tables[j].PrimaryKey = primaryKey
				return b
			}
		}
	}
	return b
}

// setTableSetting sets a single SETTINGS key on a table. Passing an empty
// value deletes the key (so tests can model "setting removed on target").
func (b *schemaBuilder) setTableSetting(dbName, tableName, key, value string) *schemaBuilder {
	for i := range b.schema.Databases {
		if b.schema.Databases[i].Name != dbName {
			continue
		}
		for j := range b.schema.Databases[i].Tables {
			if b.schema.Databases[i].Tables[j].Name != tableName {
				continue
			}
			if b.schema.Databases[i].Tables[j].Settings == nil {
				b.schema.Databases[i].Tables[j].Settings = make(map[string]string)
			}
			if value == "" {
				delete(b.schema.Databases[i].Tables[j].Settings, key)
			} else {
				b.schema.Databases[i].Tables[j].Settings[key] = value
			}
			return b
		}
	}
	return b
}

// setTableProjection sets (or replaces) a projection by name on a table.
// Passing an empty body deletes the projection (so tests can model "projection
// removed on target"). The body is the SELECT clause that goes inside the
// projection parens, e.g. "SELECT * ORDER BY x".
func (b *schemaBuilder) setTableProjection(dbName, tableName, name, body string) *schemaBuilder {
	for i := range b.schema.Databases {
		if b.schema.Databases[i].Name != dbName {
			continue
		}
		for j := range b.schema.Databases[i].Tables {
			if b.schema.Databases[i].Tables[j].Name != tableName {
				continue
			}
			if b.schema.Databases[i].Tables[j].Projections == nil {
				b.schema.Databases[i].Tables[j].Projections = make(map[string]string)
			}
			if body == "" {
				delete(b.schema.Databases[i].Tables[j].Projections, name)
			} else {
				b.schema.Databases[i].Tables[j].Projections[name] = body
			}
			return b
		}
	}
	return b
}

// setTableIndex sets (or replaces) a data skipping index by name on a table.
// A new index goes to the end of the list. Passing an empty definition deletes the index. The definition is the text
// after the index name, e.g. "name TYPE bloom_filter GRANULARITY 1".
func (b *schemaBuilder) setTableIndex(dbName, tableName, name, definition string) *schemaBuilder {
	for i := range b.schema.Databases {
		if b.schema.Databases[i].Name != dbName {
			continue
		}
		for j := range b.schema.Databases[i].Tables {
			t := &b.schema.Databases[i].Tables[j]
			if t.Name != tableName {
				continue
			}
			kept := t.Indexes[:0:0]
			replaced := false
			for _, idx := range t.Indexes {
				if idx.Name != name {
					kept = append(kept, idx)
				} else if definition != "" {
					kept = append(kept, Index{Name: name, Definition: definition})
					replaced = true
				}
			}
			if definition != "" && !replaced {
				kept = append(kept, Index{Name: name, Definition: definition})
			}
			t.Indexes = kept
			return b
		}
	}
	return b
}

// setTableOrderBy changes a table's ORDER BY clause.
func (b *schemaBuilder) setTableOrderBy(dbName, tableName string, orderBy []string) *schemaBuilder {
	for i := range b.schema.Databases {
		if b.schema.Databases[i].Name != dbName {
			continue
		}
		for j := range b.schema.Databases[i].Tables {
			if b.schema.Databases[i].Tables[j].Name == tableName {
				b.schema.Databases[i].Tables[j].OrderBy = orderBy
				return b
			}
		}
	}
	return b
}

// addDatabase adds a new database.
func (b *schemaBuilder) addDatabase(dbName string) *schemaBuilder {
	b.schema.Databases = append(b.schema.Databases, Database{
		Name:   dbName,
		Tables: []Table{},
	})
	return b
}

// addFunction adds a SQL user-defined function.
func (b *schemaBuilder) addFunction(name, createQuery string) *schemaBuilder {
	b.schema.Functions = append(b.schema.Functions, Function{Name: name, CreateQuery: createQuery})
	return b
}

// removeFunction removes a SQL user-defined function by name.
func (b *schemaBuilder) removeFunction(name string) *schemaBuilder {
	for i, fn := range b.schema.Functions {
		if fn.Name == name {
			b.schema.Functions = append(b.schema.Functions[:i], b.schema.Functions[i+1:]...)
			return b
		}
	}
	return b
}

// addDictionary adds a dictionary with a verbatim CREATE DICTIONARY query.
func (b *schemaBuilder) addDictionary(dbName, name, createQuery string) *schemaBuilder {
	b.schema.Dictionaries = append(b.schema.Dictionaries, Dictionary{
		Database:    dbName,
		Name:        name,
		CreateQuery: createQuery,
	})
	return b
}

// removeDictionary removes a dictionary by database + name.
func (b *schemaBuilder) removeDictionary(dbName, name string) *schemaBuilder {
	for i, d := range b.schema.Dictionaries {
		if d.Database == dbName && d.Name == name {
			b.schema.Dictionaries = append(b.schema.Dictionaries[:i], b.schema.Dictionaries[i+1:]...)
			return b
		}
	}
	return b
}

// addMaterializedView adds a materialized view with a verbatim CREATE MATERIALIZED VIEW query.
func (b *schemaBuilder) addMaterializedView(dbName, name, createQuery string) *schemaBuilder {
	b.schema.MaterializedViews = append(b.schema.MaterializedViews, MaterializedView{
		Database:    dbName,
		Name:        name,
		CreateQuery: createQuery,
	})
	return b
}

// removeMaterializedView removes a materialized view by database + name.
func (b *schemaBuilder) removeMaterializedView(dbName, name string) *schemaBuilder {
	for i, m := range b.schema.MaterializedViews {
		if m.Database == dbName && m.Name == name {
			b.schema.MaterializedViews = append(b.schema.MaterializedViews[:i], b.schema.MaterializedViews[i+1:]...)
			return b
		}
	}
	return b
}

// addView adds a (non-materialized) view with a verbatim CREATE VIEW query.
func (b *schemaBuilder) addView(dbName, name, createQuery string) *schemaBuilder {
	b.schema.Views = append(b.schema.Views, View{
		Database:    dbName,
		Name:        name,
		CreateQuery: createQuery,
	})
	return b
}

// removeView removes a view by database + name.
func (b *schemaBuilder) removeView(dbName, name string) *schemaBuilder {
	for i, v := range b.schema.Views {
		if v.Database == dbName && v.Name == name {
			b.schema.Views = append(b.schema.Views[:i], b.schema.Views[i+1:]...)
			return b
		}
	}
	return b
}

// removeDatabase removes a database.
func (b *schemaBuilder) removeDatabase(dbName string) *schemaBuilder {
	for i, db := range b.schema.Databases {
		if db.Name == dbName {
			b.schema.Databases = append(b.schema.Databases[:i], b.schema.Databases[i+1:]...)
			return b
		}
	}
	return b
}

// Helper functions for finding elements in schemas

func findColumnInSchema(schema Schema, dbName, tableName, colName string) *Column {
	for _, db := range schema.Databases {
		if db.Name != dbName {
			continue
		}
		for _, table := range db.Tables {
			if table.Name != tableName {
				continue
			}
			for i := range table.Columns {
				if table.Columns[i].Name == colName {
					return &table.Columns[i]
				}
			}
		}
	}
	return nil
}

func findTableInSchema(schema Schema, dbName, tableName string) *Table {
	for _, db := range schema.Databases {
		if db.Name != dbName {
			continue
		}
		for i := range db.Tables {
			if db.Tables[i].Name == tableName {
				return &db.Tables[i]
			}
		}
	}
	return nil
}

func findDatabaseInSchema(schema Schema, dbName string) *Database {
	for i := range schema.Databases {
		if schema.Databases[i].Name == dbName {
			return &schema.Databases[i]
		}
	}
	return nil
}
