// Copyright 2024 Dolthub, Inc.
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

package commands

import (
	"bytes"
	"container/list"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/fatih/color"

	"github.com/dolthub/dolt/go/cmd/dolt/cli"
	"github.com/dolthub/dolt/go/gen/fb/serial"
	"github.com/dolthub/dolt/go/libraries/doltcore/dbfactory"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/utils/argparser"
	"github.com/dolthub/dolt/go/libraries/utils/earl"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/nbs"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
)

type FsckCmd struct{}

var _ cli.Command = FsckCmd{}

func (cmd FsckCmd) Description() string {
	return "Verifies the contents of the database are not corrupted. Provides repair when possible."
}

var fsckDocs = cli.CommandDocumentationContent{
	ShortDesc: "Verifies the contents of the database are not corrupted.",
	LongDesc:  "Verifies the contents of the database are not corrupted.",
	Synopsis: []string{
		"[--quiet]",
		"--revive-journal-with-data-loss",
	},
}

const (
	journalReviveFlag = "revive-journal-with-data-loss"
)

func (cmd FsckCmd) Docs() *cli.CommandDocumentation {
	return cli.NewCommandDocumentation(fsckDocs, cmd.ArgParser())
}

func (cmd FsckCmd) ArgParser() *argparser.ArgParser {
	ap := argparser.NewArgParserWithMaxArgs(cmd.Name(), 0)
	ap.SupportsFlag(cli.QuietFlag, "", "Don't show progress. Just print final report.")
	ap.SupportsFlag(journalReviveFlag, "", `Revives a corrupted chunk journal by discarding unparsable data.
WARNING: This may result in data loss. Your original data will be preserved in a backup file. Use this option to restore
the ability to use your Dolt database. Please contact Dolt (https://github.com/dolthub/dolt/issues) for assistance.
`)

	return ap
}

func (cmd FsckCmd) Name() string {
	return "fsck"
}

// Exec re-loads the database, and verifies the integrity of all chunks (referenced or not), walks the commit DAG, then
// validates all trees and referenced objects reachable from refs and working sets.
//
// We go to extra effort to load a new database because the default behavior of dolt is to self-heal for some types
// of corruption. For this reason we bypass any cached database and load a fresh one from disk.
func (cmd FsckCmd) Exec(ctx context.Context, commandStr string, args []string, dEnv *env.DoltEnv, _ cli.CliContext) int {
	ap := cmd.ArgParser()
	apr, _, terminate, status := ParseArgsOrPrintHelp(ap, commandStr, args, fsckDocs)
	if terminate {
		return status
	}

	if apr.Contains(journalReviveFlag) {
		return reviveJournalWithDataLoss(dEnv)
	}

	quiet := apr.Contains(cli.QuietFlag)

	// We expect these to work because the database has already been initialized in higher layers. We'll check anyway
	// since it's possible something went sideways or this isn't a local database.
	exists, isDir := dEnv.FS.Exists(dbfactory.DoltDataDir)
	if !exists || !isDir {
		cli.PrintErrln(fmt.Sprintf("Dolt data directory not found at %s", dbfactory.DoltDataDir))
		return 1
	}

	absPath, err := dEnv.FS.Abs(dbfactory.DoltDataDir)
	if err != nil {
		// This should never happen
		cli.PrintErrln("Could not get absolute path for dolt data directory:", err.Error())
		return 1
	}

	urlStr := earl.FileUrlFromPath(filepath.ToSlash(absPath), os.PathSeparator)
	u, err := earl.Parse(urlStr)
	if err != nil {
		panic(err)
	}
	// Information is presented to users in two forms: progress messages, and an error report. The progress messages are sent
	// over a channel to a separate goroutine that handles printing them (so that progress can be reported while fsck is running).
	// The error report is built up in a slice of errors that is passed around and appended to as issues are found.
	progress := make(chan FsckProgressMessage, 32)
	var report FsckReport

	params := make(map[string]interface{})
	params[dbfactory.ChunkJournalParam] = struct{}{}
	dbFact := dbfactory.FileFactory{}
	ddb, _, _, err := dbFact.CreateDbNoCache(ctx, types.Format_DOLT, u, params, func(vErr error) {
		report.ScanErrs.AppendE(vErr)
	})
	if err == nil {
		defer ddb.Close()
		// Creating NomsBlockStore can lazily load the actual database resources. We force them here by performing
		// an actual read against the database.
		_, err = datas.ChunkStoreFromDatabase(ddb).Root(ctx)
	}
	if err != nil {
		if errors.Is(err, nbs.ErrJournalDataLoss) {
			cli.PrintErrln("WARNING: Chunk journal is corrupted and some data may be lost.")
			cli.PrintErrln("Run `dolt fsck --revive-journal-with-data-loss` to attempt to recover the journal by")
			cli.PrintErrln("discarding invalid data blocks. Your original data will be preserved in a backup file.")
		} else {
			cli.PrintErrln(fmt.Sprintf("Could not open dolt database: %s", err.Error()))
		}
		return 1
	}
	gs, ok := datas.ChunkStoreFromDatabase(ddb).(*nbs.GenerationalNBS)
	if !ok {
		// This should never happen. Mainly protection against future changes.
		cli.PrintErrln(fmt.Sprintf("runtime error: FSCK requires *nbs.GenerationalNBS chunk store. Got: %T", datas.ChunkStoreFromDatabase(ddb)))
		return 1
	}

	done := make(chan struct{})

	go func() {
		fsckHandleProgress(ctx, progress, quiet)
		close(done)
	}()

	terminate = func() bool {
		defer close(progress)
		err := fsckOnChunkStore(ctx, gs, &report, progress)
		if err != nil {
			// When FSCK errors, it's unexpected. As in corruption can be found and we shouldn't get an error here.
			// So we print the error and not the report.
			cli.PrintErrln(err.Error())
			return true
		}
		// skip printing the report if we were cancelled.
		select {
		case <-ctx.Done():
			cli.PrintErrln(ctx.Err().Error())
			return true
		default:
			return false
		}
	}()
	// Wait for fsckHandleProgress to finish processing all messages
	<-done

	if terminate {
		return 1
	}

	return report.Print()
}

func reviveJournalWithDataLoss(dEnv *env.DoltEnv) int {
	root, err := dEnv.FS.Abs("")
	if err != nil {
		cli.PrintErrln("Could not get absolute path for dolt data directory:", err.Error())
		return 1
	}
	noms := filepath.Join(root, ".dolt", "noms")

	path, err := nbs.ReviveJournalWithDataLoss(noms)
	if err != nil {
		cli.PrintErrln("Could not revive chunk journal:", err.Error())
		return 1
	}

	cli.Printf("Revived chunk journal at:\n%s\n", path)
	cli.Printf("For assistance recovering data, please file a ticket: https://github.com/dolthub/dolt/issues\n")
	return 0
}

// Errs is a slice of errors encountered during fsck processing. It has helper for adding to it and printing it.
type Errs []error

func (e *Errs) AppendF(msg string, args ...any) {
	*e = append(*e, fmt.Errorf(msg, args...))
}

// refAppendF appends an error message prefixed with an owner kind and hash (e.g. "::commit:<hash>: ...").
// The error returned is the error created and appended. Not an indication of success or failure, so can be ignored.
func (e *Errs) refAppendF(kind string, ownerHash hash.Hash, msg string, args ...any) error {
	// |kind| can contain a ref name, so it must not become part of the format string.
	newErr := fmt.Errorf("::%s:%s: %w", kind, ownerHash.String(), fmt.Errorf(msg, args...))
	*e = append(*e, newErr)
	return newErr
}

// CmtAppendF appends an error message prefixed with a specific commit hash. The error returned is the error created
// and appended. Not an indication of success or failure, so can be ignored.
func (e *Errs) CmtAppendF(commitHash hash.Hash, msg string, args ...any) error {
	return e.refAppendF("commit", commitHash, msg, args...)
}
func (e *Errs) AppendE(err error) {
	*e = append(*e, err)
}

// FsckReport collects errors from each phase of the fsck scan and prints them in a structured order:
// first individual chunk errors, then a per-file summary, then commit-level errors, then the scan summary.
type FsckReport struct {
	ScanErrs      Errs
	FileErrCounts map[string]int // physical file name -> number of corrupt chunks
	CommitErrs    Errs
	Summary       []string // informational summary lines printed last
}

func (r *FsckReport) AppendSummary(format string, args ...any) {
	r.Summary = append(r.Summary, fmt.Sprintf(format, args...))
}

func (r *FsckReport) Print() int {
	hasErrors := len(r.ScanErrs) > 0 || len(r.CommitErrs) > 0

	if len(r.ScanErrs) > 0 {
		cli.Println(color.RedString("============ Corrupt Chunks ============"))
		for _, err := range r.ScanErrs {
			cli.Println(err.Error())
		}
	}

	if len(r.CommitErrs) > 0 {
		cli.Println(color.RedString("============ Commit Errors ============"))
		for _, err := range r.CommitErrs {
			cli.Println(err.Error())
		}
	}

	if len(r.Summary) > 0 {
		cli.Println("============ Summary ============")
		for _, line := range r.Summary {
			cli.Println(line)
		}
	}

	if !hasErrors {
		cli.Println("No problems found.")
	}

	if hasErrors {
		return 1
	}
	return 0
}

// ProgressReporter is a channel for reporting progress messages during fsck. There is a dedicated goroutine that
// pulls off messages and displays them to the user. FSCK can be a long process, so progress reporting is important.
type ProgressReporter chan FsckProgressMessage

func (pr ProgressReporter) Milestonef(ctx context.Context, msg string, args ...any) {
	pr.Insert(ctx, FsckProgressMessage{Type: FsckProgressMilestone, Message: fmt.Sprintf(msg, args...)})
}

func (pr ProgressReporter) Milestone(ctx context.Context, msg string) {
	pr.Insert(ctx, FsckProgressMessage{Type: FsckProgressMilestone, Message: msg})
}

func (pr ProgressReporter) Insert(ctx context.Context, msg FsckProgressMessage) {
	select {
	case <-ctx.Done():
		return
	case pr <- msg:
	}
}

// FsckProgressMessageType indicates the type of progress message
type FsckProgressMessageType int

const (
	// Milestone messages that should always be displayed
	FsckProgressMilestone FsckProgressMessageType = iota
	// Ephemeral chunk scanning progress with percentage
	FsckProgressChunkScan
	// Ephemeral tree validation progress
	FsckProgressTreeValidation
)

// FsckProgressMessage represents a structured progress update during fsck
type FsckProgressMessage struct {
	Type       FsckProgressMessageType
	Message    string
	Percentage float64 // Optional percentage for progress tracking
	Current    int     // Optional current item count
	Total      int     // Optional total item count
}

// fsckHandleProgress processes progress messages from the fsck operation and displays them to the user.
func fsckHandleProgress(ctx context.Context, progress ProgressReporter, quiet bool) {
	if quiet {
		// Just drain the progress channel without displaying anything
		for range progress {
			if ctx.Err() != nil {
				return
			}
		}
		return
	}

	var spinney Spinner
	p := cli.NewEphemeralPrinter()
	lastUpdateTime := time.Now()
	var currentEphemeralMsg *FsckProgressMessage

	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-progress:
			if !ok {
				return
			}

			switch msg.Type {
			case FsckProgressMilestone:
				// Clear any existing ephemeral message and print the persistent message
				if currentEphemeralMsg != nil {
					p.Printf("\n")
					p.Display()
					currentEphemeralMsg = nil
				}
				cli.Println(msg.Message)

			case FsckProgressChunkScan, FsckProgressTreeValidation:
				// Store ephemeral message for in-line updates
				currentEphemeralMsg = &msg
			}

		// Update ephemeral display every second
		case <-time.After(1 * time.Second):
		}

		// Update spinner and ephemeral message
		if currentEphemeralMsg != nil && time.Since(lastUpdateTime) > 1*time.Second {
			spinney.Tick()
			spinChr := spinney.Text()

			// Display with percentage and/or count information if available
			var operation string
			switch currentEphemeralMsg.Type {
			case FsckProgressChunkScan:
				operation = "Scanning chunks"
			case FsckProgressTreeValidation:
				operation = "Validating trees"
			default:
				operation = ""
			}

			if operation != "" && currentEphemeralMsg.Percentage > 0.0 && currentEphemeralMsg.Total > 0 {
				p.Printf("%s %s: %d/%d (%.1f%% complete)", spinChr, operation, currentEphemeralMsg.Current, currentEphemeralMsg.Total, currentEphemeralMsg.Percentage)
			} else if operation != "" && currentEphemeralMsg.Percentage > 0.0 {
				p.Printf("%s %s: %.1f%% complete", spinChr, operation, currentEphemeralMsg.Percentage)
			} else {
				p.Printf("%s %s", spinChr, currentEphemeralMsg.Message)
			}
			p.Display()
			lastUpdateTime = time.Now()
		}
	}
}

// FSCK performs a full file system check on the database. This is currently exposed with the CLI as `dolt fsck`
// The success or failure of the scan are returned in the report as a list of errors. The error returned by this function
// indicates a deeper issue such as an inability to read from the underlying storage at all.
//
// The FSCK process runs in multiple phases:
//  1. Full chunk scan: Every chunk in the store is read, its hash is verified, and a round-trip load is performed.
//     During this phase, we also build a set of all chunks found, and categorize them by their message type. In particular,
//     we identify commit objects for later processing.
//  2. Commit DAG walking: Starting from all refs and the commits referenced by working sets, we walk the commit DAG to
//     identify reachable commits. This phase is lightweight and only validates commit objects and their parent
//     relationships. Ghost commits, which a shallow clone deliberately does not have, end the walk.
//  3. Commit tree validation: For each commit found in phase 2, and for each stash and working set root, we validate its
//     tree structure and all referenced objects.
//
// As with the other code in this file, we try and continue processing as much as possible even in the presence of corruption,
// so that a full report can be generated. Errors encountered during processing are appended to the |errs| object. Only
// when there is an unexpected failure (such as inability to open a storage file) is an error returned. In that situation,
// we halt processing.
func fsckOnChunkStore(ctx context.Context, gs *nbs.GenerationalNBS, report *FsckReport, progress ProgressReporter) error {
	report.FileErrCounts = make(map[string]int)
	rt, err := newRoundTripper(ctx, gs, progress, &report.ScanErrs, report.FileErrCounts)
	if err != nil {
		return fmt.Errorf("failed to initialize FSCK round tripper: %w", err)
	}
	err = rt.scanAll(ctx)
	if err != nil {
		return fmt.Errorf("failed during full chunk scan: %w", err)
	}

	chunkCount := rt.chunkCount
	chunksByType := rt.chunksByType

	// Find all commit objects from our scanned chunks
	allCommitsSet := make(hash.HashSet)
	if commitChunks, hasCommits := chunksByType[serial.CommitFileID]; hasCommits {
		for _, commitHash := range commitChunks {
			allCommitsSet.Insert(commitHash)
		}
	}

	reachableCommits, stashRoots, workingSetRoots, err := walkCommitDAGFromRefs(ctx, gs, &allCommitsSet, progress, &report.CommitErrs, report)
	if err != nil {
		return fmt.Errorf("commit DAG walking failed: %w", err)
	}

	// Phase 3: Tree validation for commits, stash working roots and working set roots (performance heavy)
	if len(reachableCommits) > 0 || len(stashRoots) > 0 || len(workingSetRoots) > 0 {
		progress.Milestonef(ctx, "Starting tree validation for %d commit objects...", len(reachableCommits))

		vs := types.NewValueStore(gs)

		commitReachableChunks, err := validateCommitTrees(ctx, vs, &reachableCommits, stashRoots, workingSetRoots, progress, &report.CommitErrs)
		if err != nil {
			return fmt.Errorf("commit tree validation failed: %w", err)
		}

		// Collect summary stats.
		unreachableCommits := 0
		for commitHash := range allCommitsSet {
			if !reachableCommits.Has(commitHash) {
				unreachableCommits++
			}
		}
		unreachableChunks := chunkCount - uint32(commitReachableChunks.Size())

		report.AppendSummary("Commit objects found: %d (%d reachable from refs and working sets, %d unreachable)", len(allCommitsSet), len(reachableCommits), unreachableCommits)
		report.AppendSummary("Chunks reachable from refs and working sets: %d (unreachable: %d)", commitReachableChunks.Size(), unreachableChunks)
		if len(report.FileErrCounts) > 0 {
			report.AppendSummary("Files with corruption:")
			for fileName, count := range report.FileErrCounts {
				report.AppendSummary("  %s: %d chunk(s) with checksum errors", fileName, count)
			}
		}
		report.AppendSummary("Chunk type breakdown:")
		for chunkType, hashes := range chunksByType {
			report.AppendSummary("  %s: %d", chunkType, len(hashes))
		}
	} else {
		report.AppendSummary("No branches or tags found.")
		if len(report.FileErrCounts) > 0 {
			report.AppendSummary("Files with corruption:")
			for fileName, count := range report.FileErrCounts {
				report.AppendSummary("  %s: %d chunk(s) with checksum errors", fileName, count)
			}
		}
		for chunkType, hashes := range chunksByType {
			report.AppendSummary("  %s: %d", chunkType, len(hashes))
		}
	}

	return nil
}

// roundTripper performs a full scan of all chunks, verifying that their hashes match their content.
type roundTripper struct {
	ctx           context.Context
	vs            *types.ValueStore
	gs            *nbs.GenerationalNBS
	chunkCount    uint32
	progress      ProgressReporter
	errs          *Errs
	fileErrCounts map[string]int
	allChunks     hash.HashSet
	chunksByType  map[string][]hash.Hash
	proccessedCnt uint32
}

func newRoundTripper(ctx context.Context, gs *nbs.GenerationalNBS, progress chan FsckProgressMessage, errs *Errs, fileErrCounts map[string]int) (*roundTripper, error) {
	chunkCount, err := gs.OldGen().Count(ctx)
	if err != nil {
		return nil, err
	}
	chunkCount2, err := gs.NewGen().Count(ctx)
	if err != nil {
		return nil, err
	}
	chunkCount += chunkCount2

	vs := types.NewValueStore(gs)

	return &roundTripper{
		ctx:           ctx,
		vs:            vs,
		gs:            gs,
		chunkCount:    chunkCount,
		progress:      progress,
		errs:          errs,
		fileErrCounts: fileErrCounts,
		allChunks:     make(hash.HashSet),
		chunksByType:  make(map[string][]hash.Hash),
	}, nil
}

func (rt *roundTripper) scanAll(ctx context.Context) error {
	err := rt.gs.TolerantIterateAllChunks(ctx, rt.roundTripAndCategorizeChunk, func(sourceFile string, err error) {
		rt.errs.AppendE(err)
		rt.fileErrCounts[sourceFile]++
	})
	return errors.Join(err, ctx.Err())
}

// roundTripAndCategorizeChunk verifies the chunk's hash matches its content, categorizes it by type. This method is
// passed as an argument to the chunk store's IterateAllChunks method, so interface mustn't change.
func (rt *roundTripper) roundTripAndCategorizeChunk(chunk chunks.Chunk) {
	chunkOk := true
	rt.proccessedCnt++
	h := chunk.Hash()
	raw := chunk.Data()
	calcChkSum := hash.Of(raw)

	if h != calcChkSum {
		fuzzyMatch := false
		// Special case for the journal chunk source. We may have an address which has 4 null bytes at the end.
		if h[hash.ByteLen-1] == 0 && h[hash.ByteLen-2] == 0 && h[hash.ByteLen-3] == 0 && h[hash.ByteLen-4] == 0 {
			// Now we'll just verify that the first 16 bytes match.
			ln := hash.ByteLen - 4
			fuzzyMatch = bytes.Compare(h[:ln], calcChkSum[:ln]) == 0
		}
		if !fuzzyMatch {
			hrs := rt.decodeMsg(chunk)
			rt.errs.AppendF("Chunk: %s content hash mismatch: %s\n%s", h.String(), calcChkSum.String(), hrs)
			chunkOk = false
		}

		// Use the calculated checksum going forward. This ensures that the categorizations and round trip loads use the correct hash.
		h = calcChkSum
	}

	var chunkType string
	if len(raw) >= serial.MessagePrefixSz+4 { // Check if we have enough bytes for a serial message
		fileID := serial.GetFileID(raw)
		if fileID != "" {
			chunkType = fileID
		} else {
			chunkType = "UNKNOWN"
		}
	} else {
		chunkType = "TOO_SHORT"
	}

	rt.chunksByType[chunkType] = append(rt.chunksByType[chunkType], h)

	// Add chunk to our set of all found chunks
	rt.allChunks.Insert(h)

	if chunkOk {
		// Round trip validation. Ensure that the top level store returns the same data.
		c, err := rt.gs.Get(rt.ctx, h)
		if err != nil {
			rt.errs.AppendF("Chunk: %s load failed with error: %w", h.String(), err)
			chunkOk = false
		} else if bytes.Compare(raw, c.Data()) != 0 {
			hrs := rt.decodeMsg(chunk)
			rt.errs.AppendF("Chunk: %s read with incorrect ID: %s\n%s", h.String(), c.Hash().String(), hrs)
			chunkOk = false
		}
	}

	percentage := (float64(rt.proccessedCnt) * 100) / float64(rt.chunkCount)

	status := "OK"
	if !chunkOk {
		status = "FAIL"
	}

	rt.progress.Insert(rt.ctx, FsckProgressMessage{
		Type:       FsckProgressChunkScan,
		Message:    fmt.Sprintf("%s: %s", status, h.String()),
		Percentage: percentage,
		Current:    int(rt.proccessedCnt),
		Total:      int(rt.chunkCount),
	})
}

// decodeMsg attempts to decode the chunk into a human-readable string for error reporting.
func (rt *roundTripper) decodeMsg(chk chunks.Chunk) string {
	hrs := ""
	val, err := types.DecodeValue(chk, rt.vs)
	if err == nil {
		hrs = val.HumanReadableString()
	} else {
		hrs = fmt.Sprintf("Unable to decode value: %s", err.Error())
	}
	return hrs
}

// validateCommitTrees validates each commit's content and structure (trees, referenced objects)
// but does not follow parent hashes (no DAG traversal). Parent hashes are validated but not followed.
// Stash working roots and working set roots are validated as tree roots after the commits; they are not commits and
// are only reachable through stash refs and working sets, so they would otherwise go unwalked. |workingSetRoots| maps
// each root to the working set fields that reference it.
func validateCommitTrees(
	ctx context.Context,
	vs *types.ValueStore,
	reachableCommits *hash.HashSet,
	stashRoots hash.HashSet,
	workingSetRoots map[hash.Hash][]string,
	progress ProgressReporter,
	errs *Errs,
) (*hash.HashSet, error) {

	reachableChunks := &hash.HashSet{}
	treeScnr := newTreeScanner(vs, reachableChunks, errs, progress)

	totalCommits := len(*reachableCommits)
	processedCommits := 0

	for commitHash := range *reachableCommits {
		processedCommits++
		percentage := (float64(processedCommits) * 100) / float64(totalCommits)

		// Send progress update for tree validation
		progress.Insert(ctx, FsckProgressMessage{
			Type:       FsckProgressTreeValidation,
			Message:    fmt.Sprintf("Validating commit %s", commitHash.String()),
			Percentage: percentage,
			Current:    processedCommits,
			Total:      totalCommits,
		})
		// Load and validate the commit
		commitValue, err := vs.MustReadValue(ctx, commitHash)
		if err != nil {
			_ = errs.CmtAppendF(commitHash, "read failure: %w", err)
			continue
		}

		if serialMsg, ok := commitValue.(types.SerialMessage); ok {
			err = treeScnr.processCommitContent(ctx, commitHash, serialMsg, reachableCommits)
			if err != nil {
				// Any Errors here are unexpected. appendErr should be used for things we expect to possibly fail.
				return nil, err
			}
		} else {
			// Spit on the old format.
			panic(fmt.Sprintf("Commit %s is not a SerialMessage commit, got type %T", commitHash.String(), commitValue))
		}
	}

	for closureCommit := range treeScnr.unreachableClosureCommits {
		if ghost, err := isGhostCommit(ctx, vs, closureCommit); err == nil && ghost {
			continue
		}
		errs.AppendF("commit %s: unreachable but referenced in parent closure of reachable commits", closureCommit.String())
	}

	for stashRoot := range stashRoots {
		err := treeScnr.validateTreeRoot(ctx, "stash", stashRoot, stashRoot)
		if err != nil {
			// Any Errors here are unexpected. appendErr should be used for things we expect to possibly fail.
			return nil, err
		}
	}

	for workingSetRoot, fields := range workingSetRoots {
		err := treeScnr.validateTreeRoot(ctx, "workingset "+strings.Join(fields, ", "), workingSetRoot, workingSetRoot)
		if err != nil {
			// Any Errors here are unexpected. appendErr should be used for things we expect to possibly fail.
			return nil, err
		}
	}

	return reachableChunks, nil
}

// isGhostCommit returns whether |commitHash| is recorded as a ghost: a commit that a shallow clone knows about but
// deliberately does not have.
func isGhostCommit(ctx context.Context, vs *types.ValueStore, commitHash hash.Hash) (bool, error) {
	value, err := vs.ReadValue(ctx, commitHash)
	if err != nil {
		return false, err
	}
	_, ghost := value.(types.GhostValue)
	return ghost, nil
}

// treeScanner walks and validates prolly tree structures.
type treeScanner struct {
	vs *types.ValueStore
	// visited tracks every chunk hash that has been enqueued for processing (or already processed).
	// A hash present here means we've already visited it; skip it to avoid redundant validation and duplicate error messages.
	visited         hash.HashSet
	errs            *Errs
	reachableChunks *hash.HashSet
	progress        chan FsckProgressMessage
	// unreachableClosureCommits collects commits that appear in a reachable commit's parent closure but are not
	// themselves reachable. Each such commit is gathered here rather than reported once per referencing ancestor,
	// to avoid a flood of duplicate messages.
	unreachableClosureCommits hash.HashSet
	visitedClosureNodes       hash.HashSet
}

func newTreeScanner(vs *types.ValueStore, reachableChunks *hash.HashSet, errs *Errs, progress chan FsckProgressMessage) *treeScanner {
	return &treeScanner{
		vs:                        vs,
		visited:                   make(hash.HashSet),
		errs:                      errs,
		reachableChunks:           reachableChunks,
		progress:                  progress,
		unreachableClosureCommits: make(hash.HashSet),
		visitedClosureNodes:       make(hash.HashSet),
	}
}

// processCommitContent validates a commit's structure and referenced objects
// but does NOT follow parent hashes (no DAG traversal)
func (ts *treeScanner) processCommitContent(
	ctx context.Context,
	commitHash hash.Hash, // Use just for error messages.
	serialMsg types.SerialMessage,
	reachableCommits *hash.HashSet, // Set of all commits found in the second phase. Used to validate parent hashes exist.
) error {
	// Validate the file ID is correct for a commit
	fileID := serial.GetFileID(serialMsg)
	if fileID != serial.CommitFileID {
		// This shouldn't happen since we got all commits from the chunk type categorization phase.
		return fmt.Errorf("runtime error: commit %s has incorrect file ID: expected %s, got %s", commitHash.String(), serial.CommitFileID, fileID)
	}

	// Parse the SerialMessage as a commit
	var commit serial.Commit
	err := serial.InitCommitRoot(&commit, serialMsg, serial.MessagePrefixSz)
	if err != nil {
		_ = ts.errs.CmtAppendF(commitHash, "failed to deserialize commit: %w", err)
		return nil // Continue processing other commits
	}

	// Get the root tree hash and validate the tree structure
	rootBytes := commit.RootBytes()
	if len(rootBytes) == hash.ByteLen {
		rootHash := hash.New(rootBytes)
		err = ts.validateTreeRoot(ctx, "commit", commitHash, rootHash)
		if err != nil {
			// Any Errors here are unexpected. appendErr should be used for things we expect to possibly fail.
			return fmt.Errorf("error validating commit %s: root tree %s: %w", commitHash.String(), rootHash.String(), err)
		}
	} else {
		_ = ts.errs.CmtAppendF(commitHash, "invalid root tree length: %d", len(rootBytes))
		return nil
	}

	// Validate parent hashes exist in our commit set
	parentAddrs, err := types.SerialCommitParentAddrs(ts.vs.Format(), serialMsg)
	if err != nil {
		_ = ts.errs.CmtAppendF(commitHash, "failed to get parent addresses: %w", err)
		return nil
	}
	for _, parentHash := range parentAddrs {
		if !reachableCommits.Has(parentHash) {
			if ghost, err := isGhostCommit(ctx, ts.vs, parentHash); err == nil && ghost {
				continue
			}
			_ = ts.errs.CmtAppendF(commitHash, "references missing parent %s", parentHash.String())
		}
	}

	// Get and validate the parent closure (commit closure) reference
	parentClosureBytes := commit.ParentClosureBytes()
	if len(parentClosureBytes) == hash.ByteLen {
		parentClosureHash := hash.New(parentClosureBytes)
		if !parentClosureHash.IsEmpty() {
			ts.reachableChunks.Insert(parentClosureHash) // Mark parent closure as reachable

			// Closures of neighboring commits share most of their nodes, so each node is checked only once.
			ts.validateClosureNodes(ctx, commitHash, parentClosureHash, reachableCommits)
		} else if len(parentAddrs) != 0 {
			// Empty closure should happen only for root commits. Make sure there are no parents.
			_ = ts.errs.CmtAppendF(commitHash, "has empty parent closure but has %d parents", len(parentAddrs))
		}

	} else {
		panic(fmt.Sprintf("invalid parent closure length: %d", len(parentClosureBytes)))
	}

	// TODO: Validate commit signatures.
	// commit.Signature()

	return nil
}

// validateClosureNodes records every commit in the parent closure at |root| that is not in |reachableCommits|,
// appending any corrupt or missing closure node errors for |commitHash| and continuing so sibling subtrees are
// still checked. Nodes already checked for another commit's closure are skipped, which keeps the total work linear
// in the number of closure nodes rather than quadratic in the number of commits.
func (ts *treeScanner) validateClosureNodes(ctx context.Context, commitHash, root hash.Hash, reachableCommits *hash.HashSet) {
	stack := []hash.Hash{root}
	for len(stack) > 0 {
		nodeHash := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if ts.visitedClosureNodes.Has(nodeHash) {
			continue
		}
		ts.visitedClosureNodes.Insert(nodeHash)

		value, err := ts.vs.ReadValue(ctx, nodeHash)
		if err != nil {
			if nodeHash == root {
				_ = ts.errs.CmtAppendF(commitHash, "missing data. failed to read commit closure %s: %w", root.String(), err)
			} else {
				_ = ts.errs.CmtAppendF(commitHash, "failure iterating parent closure %s: %w", root.String(), err)
			}
			continue
		}
		if value == nil {
			if nodeHash == root {
				_ = ts.errs.CmtAppendF(commitHash, "missing data. failed to read commit closure %s", root.String())
			} else {
				_ = ts.errs.CmtAppendF(commitHash, "failure iterating parent closure %s: %w", root.String(), chunks.NewMissingChunkError(nodeHash))
			}
			continue
		}
		msg, ok := value.(types.SerialMessage)
		if !ok {
			_ = ts.errs.CmtAppendF(commitHash, "failure iterating parent closure %s: closure node %s has type %T", root.String(), nodeHash.String(), value)
			continue
		}
		if fileID := serial.GetFileID(msg); fileID != serial.CommitClosureFileID {
			_ = ts.errs.CmtAppendF(commitHash, "failure iterating parent closure %s: unexpected file ID for commit closure node %s, expected %s, found %s", root.String(), nodeHash.String(), serial.CommitClosureFileID, fileID)
			continue
		}
		closureNode, err := serial.TryGetRootAsCommitClosure([]byte(msg), serial.MessagePrefixSz)
		if err != nil {
			_ = ts.errs.CmtAppendF(commitHash, "failure iterating parent closure %s: %w", root.String(), err)
			continue
		}

		// The node is parsed here rather than with WalkAddrs, which trusts the array lengths in the message and so
		// can panic on a partial key or silently skip children when the address array is short.
		keyBytes := closureNode.KeyItemsBytes()
		if len(keyBytes)%commitClosureKeySize != 0 {
			_ = ts.errs.CmtAppendF(commitHash, "failure iterating parent closure %s: closure node %s has %d bytes of keys, not a multiple of the %d byte key size", root.String(), nodeHash.String(), len(keyBytes), commitClosureKeySize)
			continue
		}
		keyCount := len(keyBytes) / commitClosureKeySize
		addrBytes := closureNode.AddressArrayBytes()

		if closureNode.TreeLevel() == 0 {
			if len(addrBytes) != 0 {
				_ = ts.errs.CmtAppendF(commitHash, "failure iterating parent closure %s: leaf closure node %s has %d bytes of child addresses", root.String(), nodeHash.String(), len(addrBytes))
				continue
			}
			for i := 0; i < keyCount; i++ {
				addrStart := i*commitClosureKeySize + commitClosureKeyHeightSize
				closureCommitAddr := hash.New(keyBytes[addrStart : addrStart+hash.ByteLen])
				if !reachableCommits.Has(closureCommitAddr) {
					ts.unreachableClosureCommits.Insert(closureCommitAddr)
				}
			}
			continue
		}

		if len(addrBytes) != keyCount*hash.ByteLen {
			_ = ts.errs.CmtAppendF(commitHash, "failure iterating parent closure %s: closure node %s has %d keys but %d bytes of child addresses, expected %d", root.String(), nodeHash.String(), keyCount, len(addrBytes), keyCount*hash.ByteLen)
			continue
		}
		for i := 0; i < keyCount; i++ {
			stack = append(stack, hash.New(addrBytes[i*hash.ByteLen:(i+1)*hash.ByteLen]))
		}
	}
}

// A commit closure key is a commit's height followed by its address.
const (
	commitClosureKeyHeightSize = 8
	commitClosureKeySize       = commitClosureKeyHeightSize + hash.ByteLen
)

// validateTreeRoot performs breadth-first validation of a tree structure and tracks all reachable chunks in |ts.reachableChunks|.
// |ownerKind| and |ownerHash| identify the object (e.g. a commit or stash) that the tree hangs off of, and are used only
// for error messages.
func (ts *treeScanner) validateTreeRoot(
	ctx context.Context,
	ownerKind string,
	ownerHash hash.Hash,
	treeHash hash.Hash,
) error {
	// Skip if already processed. Root hashes rarely repeat, but possible if you revert to a previous state.
	if ts.visited.Has(treeHash) {
		return nil
	}

	treeValue, err := ts.vs.ReadValue(ctx, treeHash)
	if err == nil && treeValue == nil {
		err = errors.New("chunk not found")
	}
	if err != nil {
		// Mark visited on error so a second commit sharing this root doesn't re-report the same error.
		ts.visited.Insert(treeHash)
		_ = ts.errs.refAppendF(ownerKind, ownerHash, "failed to read tree %s: %w", treeHash.String(), err)
		return nil
	}

	if _, ok := treeValue.(types.SerialMessage); ok {
		err = ts.validateTree(ctx, ownerKind, ownerHash, treeHash)
		if err != nil {
			return fmt.Errorf("failed to validate tree object %s: %w", treeHash.String(), err)
		}
	} else {
		// Spit on the old format.
		panic(fmt.Sprintf("hash %s is not a SerialMessage tree, got type %T", treeHash.String(), treeValue))
	}

	return nil
}

// validateTree validates SerialMessages which are trees of objects. We track all reachable chunks, and any
// errors encountered during traversal are appended via appendErr. If this function returns an error, it indicates
// an unexpected failure, and further processing should halt. |ownerKind| and |ownerHash| identify the owning object
// (e.g. a commit or stash) for error messages only.
func (ts *treeScanner) validateTree(
	ctx context.Context,
	ownerKind string,
	ownerHash hash.Hash,
	treeHash hash.Hash,
) error {
	workQueue := list.New()
	workQueue.PushBack(treeHash)

	for workQueue.Len() > 0 {
		elem := workQueue.Front()
		currentChunkHash := elem.Value.(hash.Hash)
		workQueue.Remove(elem)

		// Mark visited immediately so re-queued references from sibling nodes are skipped.
		if ts.visited.Has(currentChunkHash) {
			continue
		}
		ts.visited.Insert(currentChunkHash)

		ts.reachableChunks.Insert(currentChunkHash)

		value, err := ts.vs.MustReadValue(ctx, currentChunkHash)
		if err != nil {
			_ = ts.errs.refAppendF(ownerKind, ownerHash, "read failure of %s: %w", currentChunkHash.String(), err)
			continue
		}

		if _, ok := value.(types.GhostValue); ok {
			// A tree can reference commits, e.g. the rebase plan's commit_hash column, and walking a commit's parent
			// closure can end at a commit a shallow clone deliberately does not have.
			continue
		} else if serialMsg, ok := value.(types.SerialMessage); ok {
			err := serialMsg.WalkAddrs(ts.vs.Format(), func(addr hash.Hash) error {
				if ts.visited.Has(addr) {
					// Already visited; skip.
					return nil
				}
				workQueue.PushBack(addr)
				return nil
			})
			if err != nil {
				// We intentionally never return errors from WalkAddrs, so any error here is unexpected. Halt.
				return fmt.Errorf("failed to walk references in tree %s: %w", treeHash.String(), err)
			}
		} else {
			panic(fmt.Sprintf("::%s:%s: referenced chunk %s from tree %s is not a SerialMessage, got type %T", ownerKind, ownerHash.String(), currentChunkHash.String(), treeHash.String(), value))
		}
	}

	return nil
}

// walkCommitDAGFromRefs loads all refs and working sets and walks the commit DAG to find reachable commits.
// This is lightweight - only validates commit objects, parent closures, and parent hashes (no trees). Ghost commits are
// not in the returned set, since there is nothing to validate.
// It also returns the stash working roots referenced by stash refs and the roots referenced by working sets, which are
// validated separately as tree roots.
func walkCommitDAGFromRefs(ctx context.Context, gs *nbs.GenerationalNBS, allCommits *hash.HashSet, progress ProgressReporter, errs *Errs, report *FsckReport) (reachableCommits hash.HashSet, stashRoots hash.HashSet, workingSetRoots map[hash.Hash][]string, err error) {
	var startingCommits map[hash.Hash][]string
	startingCommits, stashRoots, workingSetRoots, err = getRawReferencesFromStoreRoot(ctx, gs, errs)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to get references from store root: %w", err)
	}

	refCount := 0
	for _, refs := range startingCommits {
		refCount += len(refs)
	}
	report.AppendSummary("Refs and working set commits found: %d pointing to %d unique starting commits", refCount, len(startingCommits))

	if len(startingCommits) == 0 {
		return hash.HashSet{}, stashRoots, workingSetRoots, nil
	}

	// commitQueue is used as the work queue, and reachableCommits tracks all commits we've put in the queue (to avoid double enqueueing)
	commitQueue := list.New()
	reachableCommits = hash.HashSet{}
	for commitHash := range startingCommits {
		commitQueue.PushBack(commitHash)
		reachableCommits.Insert(commitHash)
	}

	vs := types.NewValueStore(gs)

	for commitQueue.Len() > 0 {
		elem := commitQueue.Front()
		commitHash := elem.Value.(hash.Hash)
		commitQueue.Remove(elem)

		// Skip if this commit doesn't exist in our found commits
		if !allCommits.Has(commitHash) {
			ghost, err := isGhostCommit(ctx, vs, commitHash)
			if err != nil {
				_ = errs.CmtAppendF(commitHash, "read error: %w", err)
			} else if ghost {
				reachableCommits.Remove(commitHash)
			} else if owners := startingCommits[commitHash]; len(owners) > 0 {
				_ = errs.CmtAppendF(commitHash, "missing commit object, referenced by %s", strings.Join(owners, ", "))
			} else {
				_ = errs.CmtAppendF(commitHash, "missing commit object")
			}
			continue
		}

		commitValue, err := vs.ReadValue(ctx, commitHash)
		if err != nil {
			_ = errs.CmtAppendF(commitHash, "read error: %w", err)
			continue
		}

		if serialMsg, ok := commitValue.(types.SerialMessage); ok {
			parentAddrs, err := types.SerialCommitParentAddrs(vs.Format(), serialMsg)
			if err != nil {
				_ = errs.CmtAppendF(commitHash, "corrupted parent data: %w", err)
				continue
			}

			for _, parentHash := range parentAddrs {
				if !reachableCommits.Has(parentHash) {
					commitQueue.PushBack(parentHash)
					reachableCommits.Insert(parentHash)
				}
			}
		} else {
			panic(fmt.Sprintf("::commit:%s: is not a SerialMessage, got type %T", commitHash.String(), commitValue))
		}
	}
	return reachableCommits, stashRoots, workingSetRoots, nil
}

// getRawReferencesFromStoreRoot accesses raw references from the chunk store root.
// Returns a map from commit hash to list of reference names that point to it, along with the stash working roots
// referenced by any stash refs and a map from each root referenced by a working set to the fields that reference it.
// Stash working roots and working set roots are not commits, so they are validated as tree roots rather than walked as
// part of the commit DAG.
func getRawReferencesFromStoreRoot(ctx context.Context, cs chunks.ChunkStore, errs *Errs) (map[hash.Hash][]string, hash.HashSet, map[hash.Hash][]string, error) {
	// Get the root hash from the chunk store
	rootHash, err := cs.Root(ctx)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to get store root hash: %w", err)
	}
	if rootHash.IsEmpty() {
		// Empty root? There should always be something.
		return nil, nil, nil, fmt.Errorf("store root hash is empty")
	}

	// Get the store root chunk
	rootChunk, err := cs.Get(ctx, rootHash)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to get store root chunk: %w", err)
	}
	if rootChunk.IsEmpty() {
		return nil, nil, nil, fmt.Errorf("store root chunk is empty")
	}

	rootData := rootChunk.Data()
	if serial.GetFileID(rootData) != serial.StoreRootFileID {
		return nil, nil, nil, fmt.Errorf("invalid root chunk: %s. expected store root file id, got: %s", rootHash.String(), serial.GetFileID(rootData))
	}

	sr, err := serial.TryGetRootAsStoreRoot(rootData, serial.MessagePrefixSz)
	if err != nil {
		return nil, nil, nil, err
	}
	ns := tree.NewNodeStore(cs)
	addressMap, err := addressMapFromBytes(sr.AddressMapBytes(), ns)
	if err != nil {
		return nil, nil, nil, err
	}

	// Extract references into a map[hash.Hash][]string, filtering for commit-pointing refs only
	refs := make(map[hash.Hash][]string)
	stashRoots := make(hash.HashSet)
	workingSetRoots := make(map[hash.Hash][]string)
	err = addressMap.IterAll(ctx, func(name string, addr hash.Hash) error {
		// Parse the reference using the ref package to determine its type
		if ref.IsRef(name) {
			doltRef, err := ref.Parse(name)
			if err != nil {
				return fmt.Errorf("failed to parse ref name %s: %w", name, err)
			}

			refType := doltRef.GetType()
			switch refType {
			case ref.BranchRefType, ref.RemoteRefType, ref.InternalRefType, ref.WorkspaceRefType:
				// Address is the commit id.
				refs[addr] = append(refs[addr], name)
			case ref.StashRefType:
				headCommits, roots := resolveStashRefs(ctx, cs, ns, addr, name, errs)
				for _, headCommit := range headCommits {
					refs[headCommit] = append(refs[headCommit], name)
				}
				for _, root := range roots {
					stashRoots.Insert(root)
				}
			case ref.TagRefType:
				if commitHash, ok := resolveTagToCommit(ctx, cs, name, addr, errs); ok {
					refs[commitHash] = append(refs[commitHash], name)
				}
			default:
				return fmt.Errorf("unexpected ref type (%s) from ref: %s", refType, name)
			}
		} else if ref.IsWorkingSet(name) {
			roots, commits := resolveWorkingSet(ctx, cs, name, addr, errs)
			for _, root := range roots {
				workingSetRoots[root.addr] = append(workingSetRoots[root.addr], root.owner)
			}
			for _, commit := range commits {
				refs[commit.addr] = append(refs[commit.addr], commit.owner)
			}
		} else {
			return fmt.Errorf("invalid ref name (%s)", name)
		}
		return nil
	})

	if err != nil {
		// Failure to iterate address map is unexpected, but possibly recoverable. We'll return the error and give up now,
		// but there may be a future need to continue processing other refs.
		return nil, nil, nil, fmt.Errorf("failed to iterate root address map %s: %w", rootHash.String(), err)
	}

	return refs, stashRoots, workingSetRoots, nil
}

// addressMapFromBytes parses an embedded serialized AddressMap (such as the one carried by a StoreRoot or a StashList)
// and verifies that the node is actually an address map.
func addressMapFromBytes(mapBytes []byte, ns tree.NodeStore) (prolly.AddressMap, error) {
	node, fileID, err := tree.NodeFromBytes(mapBytes)
	if err != nil {
		return prolly.AddressMap{}, err
	}
	if fileID != serial.AddressMapFileID {
		return prolly.AddressMap{}, fmt.Errorf("unexpected file ID for address map, expected %s, found %s", serial.AddressMapFileID, fileID)
	}
	return prolly.NewAddressMap(node, ns)
}

// resolveStashRefs reads the stash list (SLST) that a stash ref points to and resolves it into the objects fsck must
// validate. A stash ref does not point to a commit: it points to a StashList whose entries are individual stashes.
// Each stash records the commit it was created from (a commit, validated via the commit DAG walk) and the stashed
// working root (a root value, validated as a tree root). Returns the head commit hashes and stash working root hashes.
//
// Because fsck must tolerate corrupt repositories, the stash list address map is walked directly rather than via the
// datas stash helpers, which assume well-formed entries and can panic on damaged data. Any problem reading the list or
// its entries is appended to errs and skipped rather than aborting the scan.
func resolveStashRefs(ctx context.Context, cs chunks.ChunkStore, ns tree.NodeStore, stashListAddr hash.Hash, refName string, errs *Errs) (headCommits []hash.Hash, stashRoots []hash.Hash) {
	listChunk, err := cs.Get(ctx, stashListAddr)
	if err != nil {
		errs.AppendF("failed to read stash list %s for ref %s: %w", stashListAddr.String(), refName, err)
		return nil, nil
	}
	if listChunk.IsEmpty() {
		errs.AppendF("stash list %s for ref %s is empty", stashListAddr.String(), refName)
		return nil, nil
	}

	listData := listChunk.Data()
	if serial.GetFileID(listData) != serial.StashListFileID {
		errs.AppendF("stash list %s has incorrect file ID: expected %s, got %s", stashListAddr.String(), serial.StashListFileID, serial.GetFileID(listData))
		return nil, nil
	}

	sl, err := serial.TryGetRootAsStashList(listData, serial.MessagePrefixSz)
	if err != nil {
		errs.AppendF("failed to parse stash list %s: %w", stashListAddr.String(), err)
		return nil, nil
	}
	addressMap, err := addressMapFromBytes(sl.AddressMapBytes(), ns)
	if err != nil {
		errs.AppendF("failed to read stash list %s address map: %w", stashListAddr.String(), err)
		return nil, nil
	}

	err = addressMap.IterAll(ctx, func(name string, stashAddr hash.Hash) error {
		headCommit, hasHead, stashRoot, hasRoot := resolveStash(ctx, cs, stashAddr, errs)
		if hasHead {
			headCommits = append(headCommits, headCommit)
		}
		if hasRoot {
			stashRoots = append(stashRoots, stashRoot)
		}
		return nil
	})
	if err != nil {
		errs.AppendF("failed to iterate stash list %s: %w", stashListAddr.String(), err)
	}

	return headCommits, stashRoots
}

// resolveStash reads a single stash (STSH) object and extracts the commit it was based on and the stashed working root.
// The booleans report whether each address was present and well-formed; problems are appended to errs.
func resolveStash(ctx context.Context, cs chunks.ChunkStore, stashAddr hash.Hash, errs *Errs) (headCommit hash.Hash, hasHead bool, stashRoot hash.Hash, hasRoot bool) {
	stashChunk, err := cs.Get(ctx, stashAddr)
	if err != nil {
		errs.AppendF("failed to read stash %s: %w", stashAddr.String(), err)
		return
	}
	if stashChunk.IsEmpty() {
		errs.AppendF("stash %s is empty", stashAddr.String())
		return
	}

	stashData := stashChunk.Data()
	if serial.GetFileID(stashData) != serial.StashFileID {
		errs.AppendF("stash %s has incorrect file ID: expected %s, got %s", stashAddr.String(), serial.StashFileID, serial.GetFileID(stashData))
		return
	}

	var stash serial.Stash
	if err = serial.InitStashRoot(&stash, stashData, serial.MessagePrefixSz); err != nil {
		errs.AppendF("failed to parse stash %s: %w", stashAddr.String(), err)
		return
	}

	headBytes := stash.HeadCommitAddrBytes()
	if len(headBytes) == hash.ByteLen {
		headCommit, hasHead = hash.New(headBytes), true
	} else {
		errs.AppendF("stash %s has invalid head commit address length: %d", stashAddr.String(), len(headBytes))
	}

	rootBytes := stash.StashRootAddrBytes()
	if len(rootBytes) == hash.ByteLen {
		stashRoot, hasRoot = hash.New(rootBytes), true
	} else {
		errs.AppendF("stash %s has invalid stash root address length: %d", stashAddr.String(), len(rootBytes))
	}

	return
}

// workingSetAddr is an address held by a working set. |owner| names the working set and field, for error messages.
type workingSetAddr struct {
	addr  hash.Hash
	owner string
}

// resolveWorkingSet reads a working set (WRST) object and returns the root values and commits it references, which are
// its working and staged roots, plus the roots and commits recorded by any in-progress merge or rebase.
//
// As with stashes, the object is read directly rather than via the datas helpers, which assume well-formed data. Any
// problem reading the working set is appended to errs and skipped rather than aborting the scan.
func resolveWorkingSet(ctx context.Context, cs chunks.ChunkStore, name string, wsAddr hash.Hash, errs *Errs) (roots []workingSetAddr, commits []workingSetAddr) {
	wsChunk, err := cs.Get(ctx, wsAddr)
	if err != nil {
		errs.AppendF("failed to read working set %s for %s: %w", wsAddr.String(), name, err)
		return nil, nil
	}
	if wsChunk.IsEmpty() {
		errs.AppendF("working set %s for %s is missing", wsAddr.String(), name)
		return nil, nil
	}

	wsData := wsChunk.Data()
	if serial.GetFileID(wsData) != serial.WorkingSetFileID {
		errs.AppendF("working set %s for %s has incorrect file ID: expected %s, got %s", wsAddr.String(), name, serial.WorkingSetFileID, serial.GetFileID(wsData))
		return nil, nil
	}

	var ws serial.WorkingSet
	if err = serial.InitWorkingSetRoot(&ws, wsData, serial.MessagePrefixSz); err != nil {
		errs.AppendF("failed to parse working set %s for %s: %w", wsAddr.String(), name, err)
		return nil, nil
	}

	collect := func(addrs *[]workingSetAddr, field string, addrBytes []byte) {
		if len(addrBytes) != hash.ByteLen {
			errs.AppendF("working set %s for %s has invalid %s address length: %d", wsAddr.String(), name, field, len(addrBytes))
			return
		}
		*addrs = append(*addrs, workingSetAddr{addr: hash.New(addrBytes), owner: fmt.Sprintf("%s (%s)", name, field)})
	}

	collect(&roots, "working root", ws.WorkingRootAddrBytes())
	if ws.StagedRootAddrLength() != 0 {
		collect(&roots, "staged root", ws.StagedRootAddrBytes())
	}

	mergeState, err := ws.TryMergeState(nil)
	if err != nil {
		errs.AppendF("failed to parse merge state of working set %s for %s: %w", wsAddr.String(), name, err)
	} else if mergeState != nil {
		collect(&roots, "pre-merge working root", mergeState.PreWorkingRootAddrBytes())
		collect(&commits, "merge from commit", mergeState.FromCommitAddrBytes())
		if preMergeHead := mergeState.PreMergeHeadCommitAddrBytes(); len(preMergeHead) != 0 {
			collect(&commits, "pre-merge head commit", preMergeHead)
		}
	}

	rebaseState, err := ws.TryRebaseState(nil)
	if err != nil {
		errs.AppendF("failed to parse rebase state of working set %s for %s: %w", wsAddr.String(), name, err)
	} else if rebaseState != nil {
		collect(&roots, "pre-rebase working root", rebaseState.PreWorkingRootAddrBytes())
		collect(&commits, "rebase onto commit", rebaseState.OntoCommitAddrBytes())
	}

	return roots, commits
}

// resolveTagToCommit reads a tag object and extracts the commit hash it points to
// Returns the commit hash and true if successful, or zero hash and false if there was an error
func resolveTagToCommit(ctx context.Context, cs chunks.ChunkStore, tagName string, tagAddr hash.Hash, errs *Errs) (hash.Hash, bool) {
	// Get the tag object from the chunk store
	tagChunk, err := cs.Get(ctx, tagAddr)
	if err != nil {
		errs.AppendF("failed to read tag object %s: %w", tagAddr.String(), err)
		return hash.Hash{}, false
	}
	if tagChunk.IsEmpty() {
		errs.AppendF("tag object %s is empty", tagAddr.String())
		return hash.Hash{}, false
	}

	// Parse the tag object to get the commit hash it points to
	tagData := tagChunk.Data()
	if serial.GetFileID(tagData) != serial.TagFileID {
		errs.AppendF("tag object %s has incorrect file ID: expected %s, got %s", tagAddr.String(), serial.TagFileID, serial.GetFileID(tagData))
		return hash.Hash{}, false
	}

	var tag serial.Tag
	err = serial.InitTagRoot(&tag, tagData, serial.MessagePrefixSz)
	if err != nil {
		errs.AppendF("failed to parse tag object %s: %w", tagAddr.String(), err)
		return hash.Hash{}, false
	}

	// Extract the commit hash from the tag
	commitBytes := tag.CommitAddrBytes()
	if len(commitBytes) != hash.ByteLen {
		errs.AppendF("tag %s has invalid commit address length: %d", tagName, len(commitBytes))
		return hash.Hash{}, false
	}

	commitHash := hash.New(commitBytes)
	return commitHash, true
}
