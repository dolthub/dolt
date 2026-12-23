// Copyright 2022 Dolthub, Inc.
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

package dsess

import (
	"strings"
	"sync"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/index"
)

// CacheableDoltTable is implemented by tables in SessionCache.tables.
// The cache is keyed only by root hash + table name + schema, but
// each table implementation carries more state, and in particular a
// sqle.Database that's captured at construction time.  RebindDatabase
// returns an instance whose db references match the caller's
// view. getTable calls this to rebind the cached instance to the
// correct Database instance.
type CacheableDoltTable interface {
	sql.Table
	RebindDatabase(ctx *sql.Context, newDb SqlDatabase) (CacheableDoltTable, error)
}

// SessionCache caches various pieces of expensive to compute information to speed up future lookups in the session.
type SessionCache struct {
	// indexes maps a schema hash and exact [doltdb.TableName] to cached
	// [sql.Index] slices so entries stay distinct by case and schema.
	indexes map[doltdb.DataCacheKey]map[doltdb.TableName][]sql.Index
	// tables is keyed by table root value
	tables map[doltdb.DataCacheKey]map[TableCacheKey]CacheableDoltTable
	// tableMaps is keyed by a digest of the table list of table names
	tableMaps map[uint64]map[string]string

	// views is keyed by dolt_schemas table hash and schema, then by lower-case view name
	views map[TableSchemaKey]map[string]sql.ViewDefinition
	// TODO: cache triggers by schema fragment hash
	triggers map[TableSchemaKey][]sql.TriggerDefinition

	// writers are keyed by table schema hash
	writers map[doltdb.DataCacheKey]*WriterState
	// strictLookups are keyed by table schema hash
	strictLookups map[doltdb.DataCacheKey][]index.LookupMeta
	// checks is keyed by table schema hash
	checks map[doltdb.DataCacheKey][]sql.CheckDefinition

	mu sync.RWMutex
}

// DatabaseCache stores databases and their initial states, offloading the compute / IO involved in resolving a
// database name to a particular database. This is safe only because the database objects themselves don't have any
// handles to data or state, but always defer to the session. Keys in the secondary map are revision specifier strings
type DatabaseCache struct {
	// revisionDbs caches revision databases by name and requested name
	revisionDbs map[revisionDbCacheKey]SqlDatabase
	// initialDbStates caches the initial state of databases by name for a given noms root, which is the primary key.
	initialDbStates map[doltdb.DataCacheKey]map[doltdb.QualifiedDbKey]InitialDbState
	// sessionVars records a key for the most recently used session vars for each database in the session
	sessionVars map[doltdb.DbKey]sessionVarCacheKey

	mu sync.RWMutex
}

type revisionDbCacheKey struct {
	name          doltdb.QualifiedDbKey
	requestedName string
}

type sessionVarCacheKey struct {
	head doltdb.RevisionKey
	root doltdb.DataCacheKey
}

const maxCachedKeys = 64

func newSessionCache() *SessionCache {
	return &SessionCache{}
}

func newDatabaseCache() *DatabaseCache {
	return &DatabaseCache{
		sessionVars: make(map[doltdb.DbKey]sessionVarCacheKey),
	}
}

// CacheTableIndexes stores |indexes| under schema hash |key| and exact
// |table| so entries do not alias across case-changing renames or schemas.
func (c *SessionCache) CacheTableIndexes(key doltdb.DataCacheKey, table doltdb.TableName, indexes []sql.Index) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.indexes == nil {
		c.indexes = make(map[doltdb.DataCacheKey]map[doltdb.TableName][]sql.Index)
	}
	if len(c.indexes) > maxCachedKeys {
		for k := range c.indexes {
			delete(c.indexes, k)
		}
	}

	tableIndexes, ok := c.indexes[key]
	if !ok {
		tableIndexes = make(map[doltdb.TableName][]sql.Index)
		c.indexes[key] = tableIndexes
	}

	tableIndexes[table] = indexes
}

// GetTableIndexesCache returns the indexes stored by CacheTableIndexes for
// |key| and |table|, reporting whether an entry was present.
func (c *SessionCache) GetTableIndexesCache(key doltdb.DataCacheKey, table doltdb.TableName) ([]sql.Index, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.indexes == nil {
		return nil, false
	}

	tableIndexes, ok := c.indexes[key]
	if !ok {
		return nil, false
	}

	indexes, ok := tableIndexes[table]
	return indexes, ok
}

// CacheTable caches a CacheableDoltTable implementation for the table named
func (c *SessionCache) CacheTable(key doltdb.DataCacheKey, tableName TableCacheKey, table CacheableDoltTable) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.tables == nil {
		c.tables = make(map[doltdb.DataCacheKey]map[TableCacheKey]CacheableDoltTable)
	}
	if len(c.tables) > maxCachedKeys {
		for k := range c.tables {
			delete(c.tables, k)
		}
	}

	tablesForKey, ok := c.tables[key]
	if !ok {
		tablesForKey = make(map[TableCacheKey]CacheableDoltTable)
		c.tables[key] = tablesForKey
	}

	tablesForKey[tableName.ToLower()] = table
}

// ClearTableCache removes all cache info for all tables at all cache keys
func (c *SessionCache) ClearTableCache() {
	c.mu.Lock()
	defer c.mu.Unlock()

	clear(c.tables)
}

type TableCacheKey struct {
	Name   string
	Schema string
}

func (k TableCacheKey) ToLower() TableCacheKey {
	return TableCacheKey{
		Name:   strings.ToLower(k.Name),
		Schema: strings.ToLower(k.Schema),
	}
}

// GetCachedTable returns the cached CacheableDoltTable for the table named, and whether the cache was present
func (c *SessionCache) GetCachedTable(key doltdb.DataCacheKey, tableName TableCacheKey) (CacheableDoltTable, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.tables == nil {
		return nil, false
	}

	tablesForKey, ok := c.tables[key]
	if !ok {
		return nil, false
	}

	table, ok := tablesForKey[tableName.ToLower()]
	return table, ok
}

// GetCachedStrictLookup returns a cached set of |sql.IndexLookup|s for the table named, and whether the cache was present
func (c *SessionCache) GetCachedStrictLookup(key doltdb.DataCacheKey) ([]index.LookupMeta, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	schemaState, ok := c.strictLookups[key]
	return schemaState, ok
}

// CacheStrictLookup caches a set of |sql.IndexLookup|s for the table named
func (c *SessionCache) CacheStrictLookup(key doltdb.DataCacheKey, state []index.LookupMeta) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.strictLookups == nil {
		c.strictLookups = make(map[doltdb.DataCacheKey][]index.LookupMeta)
	}
	if len(c.strictLookups) > maxCachedKeys {
		for k := range c.strictLookups {
			delete(c.strictLookups, k)
		}
	}

	c.strictLookups[key] = state
}

// GetCachedWriterState returns the cached WriterState for the table named, and whether the cache was present
func (c *SessionCache) GetCachedWriterState(key doltdb.DataCacheKey) (*WriterState, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	schemaState, ok := c.writers[key]
	return schemaState, ok
}

// CacheWriterState caches a WriterState implementation for the table named
func (c *SessionCache) CacheWriterState(key doltdb.DataCacheKey, state *WriterState) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.writers == nil {
		c.writers = make(map[doltdb.DataCacheKey]*WriterState)
	}
	if len(c.writers) > maxCachedKeys {
		for k := range c.writers {
			delete(c.writers, k)
		}
	}

	c.writers[key] = state
}

func (c *SessionCache) GetCachedTableChecks(key doltdb.DataCacheKey) ([]sql.CheckDefinition, bool) {
	checks, ok := c.checks[key]
	return checks, ok
}

// CacheTableChecks caches sql.CheckConstraints for the table named
func (c *SessionCache) CacheTableChecks(key doltdb.DataCacheKey, checks []sql.CheckDefinition) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.checks == nil {
		c.checks = make(map[doltdb.DataCacheKey][]sql.CheckDefinition)
	}
	if len(c.checks) > maxCachedKeys {
		for k := range c.checks {
			delete(c.checks, k)
		}
	}

	c.checks[key] = checks
}

// GetTableNameMap returns the cached names of tables in a given root, keyed by their lower-case name, to their
// case-sensitive name
func (c *SessionCache) GetTableNameMap(key uint64) (map[string]string, bool) {
	tables, ok := c.tableMaps[key]
	return tables, ok
}

// CacheTableNameMap caches the names of tables in a given root, keyed by their lower-case name, to their
// case-sensitive name
func (c *SessionCache) CacheTableNameMap(key uint64, tables map[string]string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.tableMaps == nil {
		c.tableMaps = make(map[uint64]map[string]string)
	}
	if len(c.tableMaps) > maxCachedKeys {
		for k := range c.tableMaps {
			delete(c.tableMaps, k)
		}
	}

	c.tableMaps[key] = tables
}

// CacheViews caches all views in |schema| of a database for the cache key given
func (c *SessionCache) CacheViews(key doltdb.DataCacheKey, views []sql.ViewDefinition, schema string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.views == nil {
		c.views = make(map[TableSchemaKey]map[string]sql.ViewDefinition)
	}
	if len(c.views) > maxCachedKeys {
		for k := range c.views {
			delete(c.views, k)
		}
	}

	viewsForKey := make(map[string]sql.ViewDefinition, len(views))
	for i := range views {
		viewsForKey[strings.ToLower(views[i].Name)] = views[i]
	}
	c.views[TableSchemaKey{key: key, schema: strings.ToLower(schema)}] = viewsForKey
}

// GetCachedViewDefinition returns the cached view named in |schema|, whether it was found, and whether the views of
// |schema| are cached for |key|. When they are cached, a view that isn't found doesn't exist.
func (c *SessionCache) GetCachedViewDefinition(key doltdb.DataCacheKey, schema, viewName string) (view sql.ViewDefinition, found, cached bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	viewsForKey, cached := c.views[TableSchemaKey{key: key, schema: strings.ToLower(schema)}]
	if !cached {
		return sql.ViewDefinition{}, false, false
	}
	view, found = viewsForKey[strings.ToLower(viewName)]
	return view, found, true
}

type TableSchemaKey struct {
	schema string
	key    doltdb.DataCacheKey
}

// CacheTriggers caches all views in a database for the cache key given
func (c *SessionCache) CacheTriggers(key doltdb.DataCacheKey, triggers []sql.TriggerDefinition, schema string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.triggers == nil {
		c.triggers = make(map[TableSchemaKey][]sql.TriggerDefinition)
	}
	if len(c.triggers) > maxCachedKeys {
		for k := range c.triggers {
			delete(c.triggers, k)
		}
	}

	schKey := TableSchemaKey{key: key, schema: schema}
	_, ok := c.triggers[schKey]
	if !ok {
		// create backing array to differentiate no triggers/no cache
		c.triggers[schKey] = make([]sql.TriggerDefinition, 0)
	}

	c.triggers[schKey] = append(c.triggers[schKey], triggers...)
}

// GetCachedTriggers returns the cached view named, and whether the cache was present
func (c *SessionCache) GetCachedTriggers(key doltdb.DataCacheKey, schema string) ([]sql.TriggerDefinition, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	schKey := TableSchemaKey{key: key, schema: schema}

	triggers, ok := c.triggers[schKey]
	return triggers, ok
}

// GetCachedRevisionDb returns the cached revision database named, and whether the cache was present
func (c *DatabaseCache) GetCachedRevisionDb(name doltdb.QualifiedDbName, requestedName string) (SqlDatabase, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.revisionDbs == nil {
		return nil, false
	}

	db, ok := c.revisionDbs[revisionDbCacheKey{
		name:          name.Key(),
		requestedName: requestedName,
	}]
	return db, ok
}

// CacheRevisionDb caches the revision database named
func (c *DatabaseCache) CacheRevisionDb(database SqlDatabase) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.revisionDbs == nil {
		c.revisionDbs = make(map[revisionDbCacheKey]SqlDatabase)
	}

	if len(c.revisionDbs) > maxCachedKeys {
		for k := range c.revisionDbs {
			delete(c.revisionDbs, k)
		}
	}

	c.revisionDbs[revisionDbCacheKey{
		name:          doltdb.NewQualifiedDbName(database.AliasedName(), database.Revision()).Key(),
		requestedName: database.RequestedName(),
	}] = database
}

// GetCachedInitialDbState returns the cached initial state for the revision database named, and whether the cache
// was present
func (c *DatabaseCache) GetCachedInitialDbState(key doltdb.DataCacheKey, name doltdb.QualifiedDbName) (InitialDbState, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.initialDbStates == nil {
		return InitialDbState{}, false
	}

	dbsForKey, ok := c.initialDbStates[key]
	if !ok {
		return InitialDbState{}, false
	}

	db, ok := dbsForKey[name.Key()]
	return db, ok
}

// CacheInitialDbState caches the initials state for the revision database named
func (c *DatabaseCache) CacheInitialDbState(key doltdb.DataCacheKey, name doltdb.QualifiedDbName, state InitialDbState) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.initialDbStates == nil {
		c.initialDbStates = make(map[doltdb.DataCacheKey]map[doltdb.QualifiedDbKey]InitialDbState)
	}

	if len(c.initialDbStates) > maxCachedKeys {
		for k := range c.initialDbStates {
			delete(c.initialDbStates, k)
		}
	}

	dbsForKey, ok := c.initialDbStates[key]
	if !ok {
		dbsForKey = make(map[doltdb.QualifiedDbKey]InitialDbState)
		c.initialDbStates[key] = dbsForKey
	}

	dbsForKey[name.Key()] = state
}

// CacheSessionVars updates the session var cache for the given branch state and transaction and returns whether it
// was updated. If it was updated, session vars need to be set for the state and transaction given. Otherwise they
// haven't changed and can be reused.
func (c *DatabaseCache) CacheSessionVars(branchState *branchState, transaction *DoltTransaction) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	dbName := branchState.dbState.dbName
	dbKey := doltdb.NewDbKey(dbName)

	existingKey, found := c.sessionVars[dbKey]
	root, hasRoot := transaction.GetInitialRoot(dbName)
	if !hasRoot {
		return true
	}

	newKey := sessionVarCacheKey{
		root: doltdb.DataCacheKey{Hash: root},
		head: doltdb.NewRevisionKey(branchState.head),
	}

	c.sessionVars[dbKey] = newKey
	return !found || existingKey != newKey
}

func (c *DatabaseCache) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sessionVars = make(map[doltdb.DbKey]sessionVarCacheKey)
	c.revisionDbs = make(map[revisionDbCacheKey]SqlDatabase)
	c.initialDbStates = make(map[doltdb.DataCacheKey]map[doltdb.QualifiedDbKey]InitialDbState)
}
