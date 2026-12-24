// Copyright 2019 Dolthub, Inc.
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

package actions

import (
	"fmt"
	"io"
	"strings"

	gms "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
	goerrors "gopkg.in/src-d/go-errors.v1"

	"github.com/dolthub/dolt/go/libraries/doltcore/diff"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
)

const CommitVerificationFailedPrefix = "commit verification failed:"

var ErrCommitVerificationFailed = goerrors.NewKind(CommitVerificationFailedPrefix + " %s")

var ErrCommitVerificationUnstagedChanges = goerrors.NewKind("cannot run commit verification with unstaged changes; commit or stash them first, or use --skip-verification")

// CommitStagedProps contains the parameters for a staged commit operation.
type CommitStagedProps struct {
	Message          string
	AllowEmpty       bool
	SkipEmpty        bool
	Amend            bool
	Force            bool
	SkipVerification bool
	// Author is the identity of the person who wrote the change.
	Author datas.CommitIdent
	// Committer is the identity of the person who applied the change.
	Committer datas.CommitIdent
}

const (
	// System variable name, defined here to avoid circular imports
	DoltCommitVerificationGroups = "dolt_commit_verification_groups"
)

// getCommitRunTestGroups returns the test groups to run for commit operations
// Returns empty slice if no tests should be run, ["*"] if all tests should be run,
// or specific group names if only those groups should be run
func getCommitRunTestGroups(ctx *sql.Context) []string {
	_, val, ok := ctx.SystemVariables().GetGlobal(DoltCommitVerificationGroups)
	if !ok {
		return nil
	}
	if stringVal, ok := val.(string); ok && stringVal != "" {
		if stringVal == "*" {
			return []string{"*"}
		}
		// Split by comma and trim whitespace
		groups := strings.Split(stringVal, ",")
		for i, group := range groups {
			groups[i] = strings.TrimSpace(group)
		}
		return groups
	}
	return nil
}

// GetCommitStaged returns a new pending commit with the roots and commit properties given. When props.Amend is
// set, |amendedCommit| must be the address of the commit being amended.
func GetCommitStaged(
	ctx *sql.Context,
	tableResolver doltdb.TableResolver,
	roots doltdb.Roots,
	ws *doltdb.WorkingSet,
	mergeParents []*doltdb.Commit,
	amendedCommit hash.Hash,
	db *doltdb.DoltDB,
	props CommitStagedProps,
) (*doltdb.PendingCommit, error) {
	if props.Message == "" {
		return nil, datas.ErrEmptyCommitMessage
	}

	allowEmpty := ws.MergeActive() || props.AllowEmpty || props.Amend

	// HashOf returns a cached value, so comparing the staged root against HEAD
	// here avoids the full table delta walk for callers with nothing staged.
	if !allowEmpty {
		stagedHash, err := roots.Staged.HashOf()
		if err != nil {
			return nil, err
		}
		headHash, err := roots.Head.HashOf()
		if err != nil {
			return nil, err
		}
		if stagedHash == headHash {
			if props.SkipEmpty {
				return nil, nil
			}
			return nil, NothingStaged{}
		}
	}

	var stagedTables []diff.TableDelta
	var haveStagedTables bool
	if !allowEmpty || props.SkipEmpty {
		var err error
		stagedTables, err = diff.GetTableDeltas(ctx, roots.Head, roots.Staged)
		if err != nil {
			return nil, err
		}

		haveStagedTables = true

		isEmpty := len(stagedTables) == 0
		if isEmpty {
			stagedSchemas, err := diff.GetDatabaseSchemaDeltas(ctx, roots.Head, roots.Staged)
			if err != nil {
				return nil, err
			}

			isEmpty = len(stagedSchemas) == 0
		}

		if isEmpty && props.SkipEmpty {
			return nil, nil
		}

		if isEmpty && !allowEmpty {
			notStaged, err := diff.GetTableDeltas(ctx, roots.Staged, roots.Working)
			if err != nil {
				return nil, err
			}

			return nil, NothingStaged{notStaged}
		}
	}

	if !props.Force {
		inConflict, violatesConstraints, err := diff.TablesWithIntroducedConflictsAndViolations(ctx, roots.Head, roots.Working)
		if err != nil {
			return nil, err
		}

		if len(inConflict) > 0 {
			return nil, NewTblInConflictError(inConflict)
		}

		if len(violatesConstraints) > 0 {
			return nil, NewTblHasConstraintViolations(violatesConstraints)
		}

		if ws.MergeActive() {
			schConflicts := ws.MergeState().TablesWithSchemaConflicts()
			if len(schConflicts) > 0 {
				return nil, NewTblSchemaConflictError(schConflicts)
			}
		}
	}

	testGroups := getCommitRunTestGroups(ctx)
	runVerification := !props.SkipVerification && len(testGroups) > 0
	if runVerification {
		if err := checkNoUnstagedChanges(ctx, roots); err != nil {
			return nil, err
		}
	}

	if !props.Force {
		fkChecks, err := ctx.GetSessionVariable(ctx, "foreign_key_checks")
		if err != nil {
			return nil, err
		}

		if intValue, ok := fkChecks.(int8); ok && intValue == 1 {
			roots.Staged, err = validateStagedForeignKeys(
				ctx,
				tableResolver,
				roots.Head,
				roots.Staged,
				ws,
				props,
				stagedTables,
				haveStagedTables,
			)
			if err != nil {
				return nil, err
			}
		}
	}

	if runVerification {
		if err := runCommitVerification(ctx, testGroups); err != nil {
			return nil, err
		}
	}

	commitMeta, err := datas.NewCommitMetaWithAuthorCommitter(props.Author, props.Committer, props.Message)
	if err != nil {
		return nil, err
	}

	pending, err := db.NewPendingCommit(ctx, roots, mergeParents, amendedCommit, commitMeta)
	if err != nil {
		return nil, err
	}

	pending.Force = props.Force
	return pending, nil
}

// checkNoUnstagedChanges returns ErrCommitVerificationUnstagedChanges if |roots| has unstaged changes other than new
// ignored tables. Verification tests read the working root, so it must hold what is being committed.
func checkNoUnstagedChanges(ctx *sql.Context, roots doltdb.Roots) error {
	stagedHash, err := roots.Staged.HashOf()
	if err != nil {
		return err
	}
	workingHash, err := roots.Working.HashOf()
	if err != nil {
		return err
	}
	if stagedHash == workingHash {
		return nil
	}

	unstagedOnly := doltdb.Roots{Head: roots.Staged, Staged: roots.Staged, Working: roots.Working}
	clean, err := diff.WorkingSetContainsOnlyIgnoredTables(ctx, unstagedOnly)
	if err != nil {
		return err
	}
	if !clean {
		return ErrCommitVerificationUnstagedChanges.New()
	}
	return nil
}

func validateStagedForeignKeys(
	ctx *sql.Context,
	tableResolver doltdb.TableResolver,
	head, staged doltdb.RootValue,
	ws *doltdb.WorkingSet,
	props CommitStagedProps,
	stagedTables []diff.TableDelta,
	haveStagedTables bool,
) (doltdb.RootValue, error) {
	stagedFkcHash, err := staged.GetForeignKeyCollectionHash(ctx)
	if err != nil {
		return nil, err
	}

	if stagedFkcHash.IsEmpty() {
		return staged, nil
	}

	if ws.MergeActive() || props.Amend {
		return doltdb.ValidateForeignKeysOnSchemas(ctx, tableResolver, staged)
	}

	hasNonlocal, err := staged.HasTable(ctx, doltdb.TableName{Name: doltdb.GetNonlocalTablesTableName()})
	if err != nil {
		return nil, err
	}

	if !hasNonlocal {
		hasNonlocal, err = staged.HasTable(ctx, doltdb.TableName{
			Schema: doltdb.DoltNamespace,
			Name:   doltdb.GetNonlocalTablesTableName(),
		})
		if err != nil {
			return nil, err
		}
	}

	if hasNonlocal {
		return doltdb.ValidateForeignKeysOnSchemas(ctx, tableResolver, staged)
	}

	headFkcHash, err := head.GetForeignKeyCollectionHash(ctx)
	if err != nil {
		return nil, err
	}

	if headFkcHash != stagedFkcHash {
		return doltdb.ValidateForeignKeysOnSchemas(ctx, tableResolver, staged)
	}

	if !haveStagedTables {
		stagedHash, err := staged.HashOf()
		if err != nil {
			return nil, err
		}

		headHash, err := head.HashOf()
		if err != nil {
			return nil, err
		}

		if stagedHash != headHash {
			stagedTables, err = diff.GetTableDeltas(ctx, head, staged)
			if err != nil {
				return nil, err
			}
		}
	}

	var changedTables []doltdb.TableName
	for _, td := range stagedTables {
		if td.FromRootObject != nil || td.ToRootObject != nil {
			continue
		}

		if td.FromTable == nil && td.ToTable == nil {
			return doltdb.ValidateForeignKeysOnSchemas(ctx, tableResolver, staged)
		}

		if td.IsDrop() {
			changedTables = append(changedTables, td.FromName)
			continue
		}

		if td.IsAdd() {
			changedTables = append(changedTables, td.ToName)
			continue
		}

		if td.IsRename() {
			changedTables = append(changedTables, td.FromName, td.ToName)
			continue
		}

		sameSchema, err := doltdb.SchemaHashesEqual(ctx, td.FromTable, td.ToTable)
		if err != nil {
			return nil, err
		}

		if !sameSchema {
			changedTables = append(changedTables, td.ToName)
		}
	}

	return doltdb.ValidateForeignKeysOnSchemasForTables(ctx, tableResolver, staged, changedTables)
}

// runCommitVerification runs the commit verification tests for the given test groups.
// If any tests fail, it returns ErrCommitVerificationFailed wrapping the failure details.
// Callers can use errors.Is(err, ErrCommitVerificationFailed) to detect this case.
func runCommitVerification(ctx *sql.Context, testGroups []string) error {
	type sessionInterface interface {
		sql.Session
		GenericProvider() sql.MutableDatabaseProvider
	}

	session, ok := ctx.Session.(sessionInterface)
	if !ok {
		return fmt.Errorf("session does not provide database provider interface")
	}

	provider := session.GenericProvider()
	vars := ctx.EngineVariables()
	if vars == nil {
		return fmt.Errorf("commit verification requires an engine variable owner")
	}
	engine := gms.New(analyzer.NewDefault(provider), &gms.Config{EngineVariables: vars})
	defer engine.Close()

	return runTestsUsingDtablefunctions(ctx, engine, testGroups)
}

// runTestsUsingDtablefunctions runs tests using the dtablefunctions package against the staged root
func runTestsUsingDtablefunctions(ctx *sql.Context, engine *gms.Engine, testGroups []string) error {
	if len(testGroups) == 0 {
		return nil
	}

	var allFailures []string

	for _, group := range testGroups {
		query := fmt.Sprintf("SELECT * FROM dolt_test_run('%s')", group)
		_, iter, _, err := engine.Query(ctx, query)
		if err != nil {
			return fmt.Errorf("failed to run dolt_test_run for group %s: %w", group, err)
		}

		for {
			row, rErr := iter.Next(ctx)
			if rErr == io.EOF {
				break
			}
			if rErr != nil {
				return fmt.Errorf("error reading test results: %w", rErr)
			}

			// Extract status (column 3)
			status := fmt.Sprintf("%v", row[3])
			if status != "PASS" {
				testName := fmt.Sprintf("%v", row[0])
				message := fmt.Sprintf("%v", row[4])
				allFailures = append(allFailures, fmt.Sprintf("%s (%s)", testName, message))
			}
		}
	}

	if len(allFailures) > 0 {
		return ErrCommitVerificationFailed.New(strings.Join(allFailures, ", "))
	}

	return nil
}
