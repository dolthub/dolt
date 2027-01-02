// Copyright 2025 Dolthub, Inc.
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

package statspro

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/stats"
	"github.com/sirupsen/logrus"

	"github.com/dolthub/dolt/go/cmd/dolt/doltversion"
	"github.com/dolthub/dolt/go/libraries/doltcore/dbfactory"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dprocedures"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
	"github.com/dolthub/dolt/go/libraries/utils/earl"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

var _ sql.StatsProvider = (*StatsController)(nil)

type ctxFactory func(ctx context.Context) (*sql.Context, error)

type tableIndexesKey struct {
	db     string
	branch string
	table  string
	schema string
}

func (k tableIndexesKey) String() string {
	if k.table != "" {
		return k.schema + "/" + k.db + "/" + k.branch + "/" + k.table
	}
	return k.db + "/" + k.branch + "/" + k.table
}

type StatsController struct {
	logger         *logrus.Logger
	pro            dsess.DoltDatabaseProvider
	bgThreads      *sql.BackgroundThreads
	statsBackingDb filesys.Filesys

	// getUserHomeDir and dbLoadParams are captured from the DoltEnv at
	// construction or InitDatabaseHook time. Once getUserHomeDir is set,
	// neither field is overwritten.
	getUserHomeDir env.HomeDirProvider
	dbLoadParams   map[string]interface{}

	dbFs map[string]filesys.Filesys

	// ctxGen lets us fetch the most recent working root
	ctxGen ctxFactory

	rateLimiter *simpleRateLimiter

	activeCtxCancel context.CancelFunc
	workerDoneCh    chan struct{}
	listeners       []listener

	gcInterval time.Duration
	memOnly    bool
	enableGc   bool
	doGc       bool
	Debug      bool
	closed     chan struct{}

	// kv is a content-addressed cache of histogram objects:
	// buckets, first bounds, and schema-specific statistic
	// templates.
	kv StatsKv
	// Stats tracks table statistics accessible to sessions.
	Stats *rootStats
	// mu protects all shared object access
	mu sync.Mutex
	// genCnt is used to atomically swap Stats, same behavior
	// as last-writer wins
	genCnt atomic.Uint64
	gcCnt  int

	// If non-nil, this will be closed when a new write comes in
	// and it will be nil'd out. It will also be closed when
	// addListener adds a new listener.
	//
	// In turn, when the worker thread reaches the end of its run
	// and it sees that the stats it just computed are the same
	// as the stats it started with, it can quiesce by selecting
	// against the quiescedAwake channel which it installed at
	// the beginning of that run.
	quiescedAwake chan struct{}
}

type rootStats struct {
	hash            uint64
	hashes          map[tableIndexesKey]hash.Hash
	stats           map[tableIndexesKey][]*stats.Statistic
	DbCnt           int       `json:"dbCnt"`
	BucketWrites    int       `json:"bucketWrites"`
	TablesProcessed int       `json:"tablesProcessed"`
	TablesSkipped   int       `json:"tablesSkipped"`
	LastUpdate      time.Time `json:"lastUpdate"`
}

func newRootStats() *rootStats {
	return &rootStats{
		hashes: make(map[tableIndexesKey]hash.Hash),
		stats:  make(map[tableIndexesKey][]*stats.Statistic),
	}
}

func (rs *rootStats) String() string {
	str, _ := json.Marshal(rs)
	return string(str)
}

const defaultJobInterval = 500 * time.Millisecond
const defaultGcInterval = 24 * time.Hour

func NewStatsController(logger *logrus.Logger, bgThreads *sql.BackgroundThreads, dEnv *env.DoltEnv) *StatsController {
	return &StatsController{
		mu:             sync.Mutex{},
		logger:         logger,
		gcInterval:     defaultGcInterval,
		rateLimiter:    newSimpleRateLimiter(defaultJobInterval),
		Stats:          newRootStats(),
		dbFs:           make(map[string]filesys.Filesys),
		closed:         make(chan struct{}),
		kv:             NewMemStats(),
		getUserHomeDir: dEnvHomeDir(dEnv),
		dbLoadParams:   dEnvLoadParams(dEnv),
		bgThreads:      bgThreads,
		genCnt:         atomic.Uint64{},
	}
}

func dEnvHomeDir(dEnv *env.DoltEnv) env.HomeDirProvider {
	if dEnv == nil {
		return nil
	}
	return dEnv.GetUserHomeDir
}

func dEnvLoadParams(dEnv *env.DoltEnv) map[string]interface{} {
	if dEnv == nil || len(dEnv.DBLoadParams) == 0 {
		return nil
	}
	return maps.Clone(dEnv.DBLoadParams)
}

func (sc *StatsController) SetBackgroundThreads(bgThreads *sql.BackgroundThreads) {
	sc.bgThreads = bgThreads
}

func (sc *StatsController) SetMemOnly(v bool) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.memOnly = v
}

func (sc *StatsController) SetEnableGc(v bool) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.enableGc = v
}

func (sc *StatsController) setDoGc(force bool) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.enableGc || force {
		sc.doGc = true
	}
}

func (sc *StatsController) gcIsSet() bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.doGc
}

// SetTimers can only be called after Init. A non-positive |gc|, which the system variable allows, falls back to
// the default, since time.NewTicker panics on it.
func (sc *StatsController) SetTimers(job, gc int64) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if gc <= 0 {
		sc.logger.Warnf("invalid stats gc interval %d, using default %s", gc, defaultGcInterval)
		gc = int64(defaultGcInterval)
	}
	sc.rateLimiter.setInterval(time.Duration(max(1, job)))
	sc.gcInterval = time.Duration(gc)
}

func (sc *StatsController) newGcTicker() *time.Ticker {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return time.NewTicker(sc.gcInterval)
}

func (sc *StatsController) AddFs(ctx *sql.Context, db dsess.SqlDatabase, fs filesys.Filesys, rotateOk bool) error {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	// Registering the new database wakes stats, just like an incoming write
	// on an existing registered database.
	sc.wakeStatsOnNewWriteLocked()

	firstDb := len(sc.dbFs) == 0
	sc.dbFs[db.AliasedName()] = fs
	if rotateOk && firstDb {
		return sc.lockedRotateStorage(ctx)
	}
	return nil
}

func (sc *StatsController) Info(ctx context.Context) (dprocedures.StatsInfo, error) {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	// don't use protected access / deadlock
	cachedBucketCnt := sc.kv.Len()
	storageCnt, err := sc.kv.Flush(ctx)
	if err != nil {
		return dprocedures.StatsInfo{}, err
	}

	var cachedBoundCnt int
	var cachedTemplateCnt int
	var backing string
	switch kv := sc.kv.(type) {
	case *memStats:
		cachedBoundCnt = len(kv.bounds)
		cachedTemplateCnt = len(kv.templates)
		backing = "memory"
	case *prollyStats:
		cachedBoundCnt = len(kv.mem.bounds)
		cachedTemplateCnt = len(kv.mem.templates)
		backing, _ = sc.statsBackingDb.Abs("")
	}
	return dprocedures.StatsInfo{
		DbCnt:             sc.Stats.DbCnt,
		Active:            sc.activeCtxCancel != nil,
		CachedBucketCnt:   cachedBucketCnt,
		StorageBucketCnt:  storageCnt,
		CachedBoundCnt:    cachedBoundCnt,
		CachedTemplateCnt: cachedTemplateCnt,
		StatCnt:           len(sc.Stats.stats),
		GenCnt:            int(sc.genCnt.Load()),
		GcCnt:             sc.gcCnt,
		Backing:           filepath.Base(backing),
		LastUpdate:        sc.Stats.LastUpdate,
	}, nil
}

func (sc *StatsController) descError(d string, err error) {
	if errors.Is(err, context.Canceled) {
		return
	}
	if sc.Debug {
		log.Println("stats error: ", err.Error())
	}
	b := strings.Builder{}
	b.WriteString("stats error;")
	if d != "" {
		b.WriteString("; " + d)
	}
	if err != nil {
		b.WriteString("; " + err.Error())
	}
	sc.logger.Debug(b.String())
}

func (sc *StatsController) GetTableStats(ctx *sql.Context, sch, db string, table sql.Table) ([]sql.Statistic, error) {
	st, err := sc.tableStats(ctx, sch, db, table.Name())
	if err != nil || len(st) == 0 {
		return nil, err
	}
	var indexes map[string]sql.Index
	if t, ok := table.(sql.IndexAddressableTable); ok {
		idxs, err := t.GetIndexes(ctx)
		if err != nil {
			return nil, err
		}
		indexes = make(map[string]sql.Index, len(idxs))
		for _, idx := range idxs {
			indexes[strings.ToLower(idx.ID())] = idx
		}
	}
	tableSch := table.Schema(ctx)
	ret := make([]sql.Statistic, 0, len(st))
	for _, s := range st {
		name := s.Qualifier().Index()
		if indexes != nil && name != "" {
			idx, ok := indexes[strings.ToLower(name)]
			if !ok || !isCurrent(ctx, s, table.Name(), tableSch, idx) {
				continue
			}
		}
		ret = append(ret, s)
	}
	return ret, nil
}

// isCurrent returns whether |s| still matches |idx|'s columns, types, and strict-key nullability.
// An ALTER TABLE can change any of these before statistics are refreshed.
func isCurrent(ctx *sql.Context, s *stats.Statistic, tableName string, sch sql.Schema, idx sql.Index) bool {
	cets := idx.ColumnExpressionTypes(ctx)
	if !slices.EqualFunc(cets, s.Cols, func(e sql.ColumnExpressionType, col string) bool {
		return strings.EqualFold(e.Expression, tableName+"."+col)
	}) {
		return false
	}
	if len(s.Typs) > 0 && !slices.EqualFunc(cets, s.Typs, func(e sql.ColumnExpressionType, typ sql.Type) bool {
		return e.Type != nil && typ != nil && e.Type.Equals(typ)
	}) {
		return false
	}
	if s.Fds != nil {
		if _, strict := s.Fds.StrictKey(); strict {
			if !idx.IsUnique() {
				return false
			}
			for _, col := range s.Cols {
				if i := sch.IndexOfColName(col); i < 0 || sch[i].Nullable {
					return false
				}
			}
		}
	}
	return true
}

// AnalyzeTable implements sql.StatsProvider. |dbName| is the session's current database, not necessarily the database
// of |table|, so the database and revision are taken from |table| itself.
func (sc *StatsController) AnalyzeTable(ctx *sql.Context, table sql.Table, dbName string) (err error) {
	dsTable, ok := table.(sql.DatabaseSchemaTable)
	if !ok {
		return fmt.Errorf("cannot analyze table %s: not a Dolt table", table.Name())
	}
	sqlDb, ok := dsTable.DatabaseSchema().(dsess.SqlDatabase)
	if !ok {
		return fmt.Errorf("cannot analyze table %s: not a Dolt table", table.Name())
	}

	newStats := newRootStats()

	err = sc.updateTable(ctx, newStats, table.Name(), sqlDb, nil, true, false)
	if err != nil {
		return err
	}

	sc.mu.Lock()
	for k, v := range newStats.stats {
		sc.Stats.stats[k] = v
		sc.Stats.hashes[k] = newStats.hashes[k]
	}
	// Ensure the background worker does not overwrite these results if it
	// started computing before this ANALYZE TABLE ran.
	sc.genCnt.Add(1)
	sc.mu.Unlock()

	return err
}

func (sc *StatsController) SetStats(ctx *sql.Context, s sql.Statistic) error {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	ss, ok := s.(*stats.Statistic)
	if !ok {
		return fmt.Errorf("expected *stats.Statistics, found %T", s)
	}
	qual := ss.Qualifier()
	key, err := sc.statsKey(ctx, qual.Schema(), qual.Db(), qual.Table())
	if err != nil {
		return err
	}

	// not efficient, but this is only used for testing
	var newStats []*stats.Statistic
	for _, ss := range sc.Stats.stats[key] {
		if !strings.EqualFold(ss.Qualifier().Index(), s.Qualifier().Index()) {
			newStats = append(newStats, ss)
		}
	}
	newStats = append(newStats, ss)
	sc.Stats.stats[key] = newStats
	return nil
}

func (sc *StatsController) GetStats(ctx *sql.Context, qual sql.StatQualifier, cols []string) (sql.Statistic, bool) {
	st, err := sc.tableStats(ctx, qual.Schema(), qual.Db(), qual.Table())
	if err != nil {
		return nil, false
	}
	for _, s := range st {
		if strings.EqualFold(s.Qualifier().Index(), qual.Index()) && (len(cols) == 0 || slices.EqualFunc(s.Cols, cols, strings.EqualFold)) {
			return s, true
		}
	}
	return nil, false
}

func (sc *StatsController) GetTableDoltStats(ctx *sql.Context, branch, db, schema, table string) ([]*stats.Statistic, error) {
	key := tableIndexesKey{
		db:     strings.ToLower(db),
		branch: strings.ToLower(branch),
		table:  strings.ToLower(table),
		schema: strings.ToLower(schema),
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()
	if sc.Stats == nil {
		return nil, nil
	}
	return sc.Stats.stats[key], nil
}

func (sc *StatsController) DropStats(ctx *sql.Context, qual sql.StatQualifier, cols []string) error {
	key, err := sc.statsKey(ctx, qual.Schema(), qual.Db(), qual.Table())
	if err != nil {
		return err
	}
	sc.mu.Lock()
	defer sc.mu.Unlock()
	delete(sc.Stats.stats, key)
	return nil
}

func (sc *StatsController) DropDbStats(ctx *sql.Context, sch, dbName string, flush bool) error {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	dbFs := sc.dbFs[dbName]
	delete(sc.dbFs, dbName)
	if sc.statsBackingDb == dbFs {
		// don't wait to see if the thread context is invalidated
		func() {
			sc.mu.Unlock()
			defer sc.mu.Lock()
			sc.Restart(ctx)
		}()
		if err := sc.lockedRotateStorage(ctx); err != nil {
			return err
		}
	}

	var deleteKeys []tableIndexesKey
	for k := range sc.Stats.stats {
		if strings.EqualFold(dbName, k.db) {
			deleteKeys = append(deleteKeys, k)
		}
	}
	for _, k := range deleteKeys {
		delete(sc.Stats.stats, k)
	}
	return nil
}

func (sc *StatsController) statsKey(ctx *sql.Context, schema, dbName, table string) (tableIndexesKey, error) {
	// Collection keys statistics by base database name and branch separately.
	// An explicit revision takes precedence over the session's current branch.
	dbName, branch := doltdb.SplitRevisionDbName(dbName)
	if branch == "" {
		dSess := dsess.DSessFromSess(ctx.Session)
		var err error
		branch, err = dSess.GetBranch(ctx)
		if err != nil {
			return tableIndexesKey{}, err
		}
	}

	key := tableIndexesKey{
		db:     strings.ToLower(dbName),
		branch: strings.ToLower(branch),
		table:  strings.ToLower(table),
		schema: strings.ToLower(schema),
	}
	return key, nil
}

// tableStats returns the statistics of |tableName| in |dbName|. Statistics are only collected for branches, so a
// revision without its own, such as a commit hash, uses those of the default branch.
func (sc *StatsController) tableStats(ctx *sql.Context, schema, dbName, tableName string) ([]*stats.Statistic, error) {
	key, err := sc.statsKey(ctx, schema, dbName, tableName)
	if err != nil {
		return nil, err
	}
	sc.mu.Lock()
	if sc.Stats == nil {
		sc.mu.Unlock()
		return nil, nil
	}
	st, ok := sc.Stats.stats[key]
	sc.mu.Unlock()
	if ok {
		return st, nil
	}

	baseName, _ := doltdb.SplitRevisionDbName(dbName)
	defaultBranch, err := defaultBranchOf(ctx, baseName)
	if err != nil {
		sc.descError("resolving default branch of "+baseName, err)
		return nil, nil
	}
	key.branch = strings.ToLower(defaultBranch)

	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.Stats.stats[key], nil
}

// defaultBranchOf returns the branch a new connection to |baseName| starts on.
func defaultBranchOf(ctx *sql.Context, baseName string) (string, error) {
	db, err := dsess.DSessFromSess(ctx.Session).Provider().Database(ctx, baseName)
	if err != nil {
		return "", err
	}
	sqlDb, ok := db.(dsess.SqlDatabase)
	if !ok {
		return "", nil
	}
	return dsess.DefaultHead(ctx, baseName, sqlDb)
}

func (sc *StatsController) RowCount(ctx *sql.Context, schema, dbName string, table sql.Table) (uint64, error) {
	st, err := sc.tableStats(ctx, schema, dbName, table.Name())
	if err != nil {
		return 0, err
	}
	for _, s := range st {
		if strings.EqualFold(s.Qualifier().Index(), "PRIMARY") {
			return s.RowCnt, nil
		}
	}
	return 0, nil
}

func (sc *StatsController) DataLength(ctx *sql.Context, schema, dbName string, table sql.Table) (uint64, error) {
	st, err := sc.tableStats(ctx, schema, dbName, table.Name())
	if err != nil {
		return 0, err
	}
	for _, s := range st {
		if strings.EqualFold(s.Qualifier().Index(), "PRIMARY") {
			return s.RowCnt, nil
		}
	}
	return 0, nil
}

func (sc *StatsController) Purge(ctx *sql.Context) error {
	genStart := sc.genCnt.Load()
	newKv := NewMemStats()
	newKv.gcGen = genStart
	newStats := newRootStats()
	if ok, err := sc.trySwapStats(ctx, genStart, newStats, newKv); !ok {
		return fmt.Errorf("failed to purge stats")
	} else if err != nil {
		return err
	}
	return nil
}

func (sc *StatsController) rotateStorage(ctx context.Context) error {
	sqlCtx, err := sc.ctxGen(ctx)
	if err != nil {
		return err
	}
	defer sql.SessionEnd(sqlCtx.Session)
	sql.SessionCommandBegin(sqlCtx.Session)
	defer sql.SessionCommandEnd(sqlCtx.Session)
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.lockedRotateStorage(sqlCtx)
}

// lockedRotateStorage closes the current prolly stats DoltDB, removes its on-disk
// stats directory, and picks a new database from dbFs to host the stats backing
// store. The stats controller owns the lifecycle of these DoltDB instances (they
// always bypass the singleton cache), so it is safe to close and rm unconditionally.
func (sc *StatsController) lockedRotateStorage(ctx context.Context) error {
	if sc.memOnly {
		return nil
	}

	sc.kv.Close()
	var mem *memStats
	switch kv := sc.kv.(type) {
	case *prollyStats:
		mem = kv.mem
	case *memStats:
		mem = kv
	default:
		mem = NewMemStats()
	}
	// Serve stats from memory until the new store opens, so a failed rotation doesn't leave the closed store in use.
	sc.kv = mem

	if sc.statsBackingDb != nil {
		if err := sc.rm(sc.statsBackingDb); err != nil {
			return err
		}
	}

	if len(sc.dbFs) == 0 {
		sc.statsBackingDb = nil
		return nil
	}

	var newStorageTarget filesys.Filesys
	for _, dbFs := range sc.dbFs {
		newStorageTarget = dbFs
		if newStorageTarget == sc.statsBackingDb {
			// prefer continuity when possible
			break
		}
	}

	if err := sc.rm(newStorageTarget); err != nil {
		return err
	}

	newKv, err := sc.initStorage(ctx, newStorageTarget)
	if err != nil {
		return err
	}

	newKv.mem = mem
	sc.kv = newKv
	sc.statsBackingDb = newStorageTarget
	return nil
}

func (sc *StatsController) rm(fs filesys.Filesys) error {
	statsFs, err := fs.WithWorkingDir(dbfactory.DoltStatsDir)
	if err != nil {
		return err
	}

	if ok, _ := statsFs.Exists(""); ok {
		if err := statsFs.Delete("", true); err != nil {
			return err
		}
	}

	return nil
}

func (sc *StatsController) initStorage(ctx context.Context, fs filesys.Filesys) (*prollyStats, error) {
	if sc.getUserHomeDir == nil {
		return nil, fmt.Errorf("cannot initialize *prollKv, missing homeDirProvider")
	}

	var urlPath string
	u, err := earl.Parse(sc.pro.DbFactoryUrl())
	if u.Scheme == dbfactory.MemScheme {
		urlPath = path.Join(sc.pro.DbFactoryUrl(), dbfactory.DoltDataDir)
	} else if u.Scheme == dbfactory.FileScheme {
		urlPath = doltdb.LocalDirDoltDB
	}

	statsFs, err := fs.WithWorkingDir(dbfactory.DoltStatsDir)
	if err != nil {
		return nil, err
	}

	// Build DB load params for the stats DoltDB. Always bypass the singleton cache:
	// the stats controller owns the lifecycle of its DoltDB instances directly.
	var dbLoadParams map[string]interface{}
	if len(sc.dbLoadParams) > 0 {
		dbLoadParams = maps.Clone(sc.dbLoadParams)
	} else {
		dbLoadParams = make(map[string]interface{})
	}
	dbLoadParams[dbfactory.DisableSingletonCacheParam] = struct{}{}

	var dEnv *env.DoltEnv
	exists, isDir := statsFs.Exists("")
	if !exists {
		err := statsFs.MkDirs("")
		if err != nil {
			return nil, fmt.Errorf("unable to make directory '%s', cause: %s", dbfactory.DoltStatsDir, err.Error())
		}

		// Use LoadWithoutDB so DB load params can be applied before any DB is opened.
		dEnv = env.LoadWithoutDB(ctx, sc.getUserHomeDir, statsFs, urlPath, doltversion.Version)
		dEnv.DBLoadParams = dbLoadParams
		err = dEnv.InitRepo(ctx, types.Format_DOLT, "stats", "stats@stats.com", env.DefaultInitBranch)
		if err != nil {
			return nil, err
		}
	} else if !isDir {
		return nil, fmt.Errorf("file exists where the dolt stats directory should be")
	} else {
		dEnv = env.LoadWithoutDB(ctx, sc.getUserHomeDir, statsFs, urlPath, doltversion.Version)
		dEnv.DBLoadParams = dbLoadParams
		env.LoadDoltDB(ctx, dEnv)
		if dEnv.DBLoadError != nil {
			return nil, dEnv.DBLoadError
		}
	}

	statsDdb := dEnv.DbData(ctx).Ddb
	m, err := statsDdb.GetStatistics(ctx)
	if err == nil {
		// use preexisting map
		kd, vd := m.Descriptors()
		return &prollyStats{
			mu:  sync.Mutex{},
			ddb: statsDdb,
			kb:  val.NewTupleBuilder(kd, m.NodeStore()),
			vb:  val.NewTupleBuilder(vd, m.NodeStore()),
			m:   m.Mutate(),
			mem: NewMemStats(),
		}, nil
	}
	return NewProllyStats(ctx, statsDdb)
}

// A hook to go on all DoltDBs stats watches. It just triggers
// StatsController.quiescedAwake on any incoming write to the database
// to ensure that the worker thread wakes up and processes stats after
// that write.
func (sc *StatsController) commithook() commithook {
	return commithook{sc}
}

type commithook struct {
	sc *StatsController
}

func (h commithook) Execute(ctx context.Context, ds datas.Dataset, db *doltdb.DoltDB) (func(context.Context) error, error) {
	h.sc.wakeStatsOnNewWrite()
	return nil, nil
}

func (h commithook) ExecuteForWorkingSets() bool {
	return true
}

func (h commithook) ExecuteForReplicaWrite() bool {
	return true
}

func (sc *StatsController) wakeStatsOnNewWrite() {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.wakeStatsOnNewWriteLocked()
}

func (sc *StatsController) wakeStatsOnNewWriteLocked() {
	if sc.quiescedAwake != nil {
		close(sc.quiescedAwake)
		sc.quiescedAwake = nil
	}
}
