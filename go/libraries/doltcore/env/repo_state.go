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

package env

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/utils/concurrentmap"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/types"
)

var ErrRepoStateClosed = errors.New("repo state is closed")

// TODO: change name to ClientStateReader, move out of env package
type RepoStateReader[C doltdb.Context] interface {
	CWBHeadRef(C) (ref.DoltRef, error)
	CWBHeadSpec(C) (*doltdb.CommitSpec, error)
	GetRemotes() (*concurrentmap.Map[string, Remote], error)
	GetBackups() (*concurrentmap.Map[string, Remote], error)
	GetBranches() (*concurrentmap.Map[string, BranchConfig], error)
}

type RepoStateWriter interface {
	// TODO: kill this
	SetCWBHeadRef(context.Context, ref.MarshalableRef) error
	AddRemote(r Remote) error
	AddBackup(r Remote) error
	RemoveRemote(ctx context.Context, name string) error
	RemoveBackup(ctx context.Context, name string) error
	TempTableFilesDir() (string, error)
	UpdateBranch(name string, new BranchConfig) error
	RenameBranch(ctx context.Context, oldName, newName string, force bool) error
	DeleteBranch(ctx context.Context, branchName string) error
}

type RepoStateReadWriter[C doltdb.Context] interface {
	RepoStateReader[C]
	RepoStateWriter
}

// RemoteDbProvider is an interface for getting a database from a remote
type RemoteDbProvider interface {
	GetRemoteDB(ctx context.Context, format *types.NomsBinFormat, r Remote) (*doltdb.DoltDB, error)
}
type DbData[C doltdb.Context] struct {
	Ddb *doltdb.DoltDB
	Rsw RepoStateWriter
	Rsr RepoStateReader[C]
}

type BranchConfig struct {
	Merge  ref.MarshalableRef `json:"head"`
	Remote string             `json:"remote"`
}

type RepoState struct {
	mu       sync.RWMutex
	closed   bool
	Head     ref.MarshalableRef                       `json:"head"`
	Remotes  *concurrentmap.Map[string, Remote]       `json:"remotes"`
	Backups  *concurrentmap.Map[string, Remote]       `json:"backups"`
	Branches *concurrentmap.Map[string, BranchConfig] `json:"branches"`
	// |staged|, |working|, and |merge| are legacy fields left over from when Dolt repos stored this info in the repo
	// state file, not in the DB directly. They're still here so that we can migrate existing repositories forward to the
	// new storage format, but they should be used only for this purpose and are no longer written.
	staged  string
	working string
	merge   *mergeState
}

type repoStateDisk struct {
	Head     ref.MarshalableRef      `json:"head"`
	Remotes  map[string]Remote       `json:"remotes"`
	Backups  map[string]Remote       `json:"backups"`
	Branches map[string]BranchConfig `json:"branches"`
}

// repoStateLegacy only exists to unmarshall legacy repo state files, since the JSON marshaller can't work with
// unexported fields
type repoStateLegacy struct {
	Head     ref.MarshalableRef                       `json:"head"`
	Remotes  *concurrentmap.Map[string, Remote]       `json:"remotes"`
	Backups  *concurrentmap.Map[string, Remote]       `json:"backups"`
	Branches *concurrentmap.Map[string, BranchConfig] `json:"branches"`
	Staged   string                                   `json:"staged,omitempty"`
	Working  string                                   `json:"working,omitempty"`
	Merge    *mergeState                              `json:"merge,omitempty"`
}

// repoStateLegacyFromRepoState creates a new repoStateLegacy from a RepoState file. Only for testing.
func repoStateLegacyFromRepoState(rs *RepoState) *repoStateLegacy {
	return &repoStateLegacy{
		Head:     rs.Head,
		Remotes:  rs.Remotes,
		Backups:  rs.Backups,
		Branches: rs.Branches,
		Staged:   rs.staged,
		Working:  rs.working,
		Merge:    rs.merge,
	}
}

type mergeState struct {
	Commit          string `json:"commit"`
	PreMergeWorking string `json:"working_pre_merge"`
}

func (rs *repoStateLegacy) toRepoState() *RepoState {
	newRS := &RepoState{
		Head:     rs.Head,
		Remotes:  rs.Remotes,
		Backups:  rs.Backups,
		Branches: rs.Branches,
		staged:   rs.Staged,
		working:  rs.Working,
		merge:    rs.Merge,
	}

	if newRS.Remotes == nil {
		newRS.Remotes = concurrentmap.New[string, Remote]()
	}
	if newRS.Backups == nil {
		newRS.Backups = concurrentmap.New[string, Remote]()
	}
	if newRS.Branches == nil {
		newRS.Branches = concurrentmap.New[string, BranchConfig]()
	}

	return newRS
}

func (rs *repoStateLegacy) save(fs filesys.ReadWriteFS) error {
	data, err := json.MarshalIndent(rs, "", "  ")
	if err != nil {
		return err
	}

	return fs.WriteFile(getRepoStateFile(), data, os.ModePerm)
}

// LoadRepoState parses the repo state file from the file system given
func LoadRepoState(fs filesys.ReadWriteFS) (*RepoState, error) {
	path := getRepoStateFile()
	data, err := fs.ReadFile(path)

	if err != nil {
		return nil, err
	}

	var repoState repoStateLegacy
	err = json.Unmarshal(data, &repoState)

	if err != nil {
		return nil, err
	}

	return repoState.toRepoState(), nil
}

func CloneRepoState(fs filesys.ReadWriteFS, r Remote) (*RepoState, error) {
	init := ref.NewBranchRef(DefaultInitBranch) // best effort
	hashStr := hash.Hash{}.String()
	remotes := concurrentmap.New[string, Remote]()
	remotes.Set(r.Name, r)
	rs := &RepoState{
		Head:     ref.MarshalableRef{Ref: init},
		staged:   hashStr,
		working:  hashStr,
		Remotes:  remotes,
		Branches: concurrentmap.New[string, BranchConfig](),
		Backups:  concurrentmap.New[string, Remote](),
	}

	err := rs.Save(fs)
	if err != nil {
		return nil, err
	}

	return rs, nil
}

func CreateRepoState(fs filesys.ReadWriteFS, br string) (*RepoState, error) {
	headRef, err := ref.Parse(br)

	if err != nil {
		return nil, err
	}

	rs := &RepoState{
		Head:     ref.MarshalableRef{Ref: headRef},
		Remotes:  concurrentmap.New[string, Remote](),
		Branches: concurrentmap.New[string, BranchConfig](),
		Backups:  concurrentmap.New[string, Remote](),
	}

	err = rs.Save(fs)

	if err != nil {
		return nil, err
	}

	return rs, nil
}

func (rs *RepoState) ensureMapsLocked() {
	if rs.Remotes == nil {
		rs.Remotes = concurrentmap.New[string, Remote]()
	}
	if rs.Backups == nil {
		rs.Backups = concurrentmap.New[string, Remote]()
	}
	if rs.Branches == nil {
		rs.Branches = concurrentmap.New[string, BranchConfig]()
	}
}

func (rs *RepoState) snapshotLocked() repoStateDisk {
	remotes := map[string]Remote{}
	if rs.Remotes != nil {
		remotes = rs.Remotes.Snapshot()
	}
	backups := map[string]Remote{}
	if rs.Backups != nil {
		backups = rs.Backups.Snapshot()
	}
	branches := map[string]BranchConfig{}
	if rs.Branches != nil {
		branches = rs.Branches.Snapshot()
	}
	return repoStateDisk{
		Head:     rs.Head,
		Remotes:  remotes,
		Backups:  backups,
		Branches: branches,
	}
}

func writeRepoStateDisk(fs filesys.ReadWriteFS, disk repoStateDisk) error {
	data, err := json.MarshalIndent(disk, "", "  ")
	if err != nil {
		return err
	}
	return fs.WriteFile(getRepoStateFile(), data, os.ModePerm)
}

// Close marks this repo state closed so subsequent mutations fail instead of writing to disk.
func (rs *RepoState) Close() {
	if rs == nil {
		return
	}
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.closed = true
}

// Save writes this repo state file to disk on the filesystem given.
func (rs *RepoState) Save(fs filesys.ReadWriteFS) error {
	rs.mu.RLock()
	defer rs.mu.RUnlock()
	if rs.closed {
		return ErrRepoStateClosed
	}
	return writeRepoStateDisk(fs, rs.snapshotLocked())
}

func (rs *RepoState) CWBHeadRef() ref.DoltRef {
	rs.mu.RLock()
	defer rs.mu.RUnlock()
	return rs.Head.Ref
}

func (rs *RepoState) CWBHeadSpec() *doltdb.CommitSpec {
	spec, _ := doltdb.NewCommitSpec("HEAD")
	return spec
}

func (rs *RepoState) SetHeadAndSave(fs filesys.ReadWriteFS, head ref.MarshalableRef) error {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.closed {
		return ErrRepoStateClosed
	}
	disk := rs.snapshotLocked()
	disk.Head = head
	if err := writeRepoStateDisk(fs, disk); err != nil {
		return err
	}
	rs.Head = head
	return nil
}

func (rs *RepoState) AddRemoteAndSave(fs filesys.ReadWriteFS, r Remote) error {
	if strings.IndexAny(r.Name, InvalidRemoteNameCharacters) != -1 {
		return ErrInvalidRemoteName
	}

	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.closed {
		return ErrRepoStateClosed
	}
	rs.ensureMapsLocked()

	if _, ok := rs.Remotes.Get(r.Name); ok {
		return ErrRemoteAlreadyExists
	}
	// Can have multiple remotes with the same address, but no conflicting backups.
	if rem, found := CheckRemoteAddressConflict(r.Url, nil, rs.Backups); found {
		return ErrRemoteAddressConflict.New(rem.Name, rem.Url)
	}

	disk := rs.snapshotLocked()
	disk.Remotes[r.Name] = r
	if err := writeRepoStateDisk(fs, disk); err != nil {
		return err
	}
	rs.Remotes.Set(r.Name, r)
	return nil
}

func (rs *RepoState) RemoveRemoteAndSave(fs filesys.ReadWriteFS, name string) (Remote, error) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.closed {
		return NoRemote, ErrRepoStateClosed
	}
	rs.ensureMapsLocked()

	remote, ok := rs.Remotes.Get(name)
	if !ok {
		return NoRemote, ErrRemoteNotFound
	}

	disk := rs.snapshotLocked()
	delete(disk.Remotes, name)
	for brName, cfg := range disk.Branches {
		if cfg.Remote == name {
			delete(disk.Branches, brName)
		}
	}
	if err := writeRepoStateDisk(fs, disk); err != nil {
		return NoRemote, err
	}

	rs.Remotes.Delete(name)
	UnsetRemoteUpstream(rs.Branches, name)
	return remote, nil
}

func (rs *RepoState) AddBackupAndSave(fs filesys.ReadWriteFS, b Remote) error {
	if b.Name == "" || strings.IndexAny(b.Name, InvalidRemoteNameCharacters) != -1 {
		return ErrBackupInvalidName.New(b.Name)
	}

	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.closed {
		return ErrRepoStateClosed
	}
	rs.ensureMapsLocked()

	if _, ok := rs.Backups.Get(b.Name); ok {
		return ErrBackupAlreadyExists.New(b.Name)
	}
	if conflict, found := CheckRemoteAddressConflict(b.Url, rs.Remotes, rs.Backups); found {
		return ErrRemoteAddressConflict.New(conflict.Name, conflict.Url)
	}

	disk := rs.snapshotLocked()
	disk.Backups[b.Name] = b
	if err := writeRepoStateDisk(fs, disk); err != nil {
		return err
	}
	rs.Backups.Set(b.Name, b)
	return nil
}

func (rs *RepoState) RemoveBackupAndSave(fs filesys.ReadWriteFS, name string) error {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.closed {
		return ErrRepoStateClosed
	}
	rs.ensureMapsLocked()

	if _, ok := rs.Backups.Get(name); !ok {
		return ErrBackupNotFound.New(name)
	}

	disk := rs.snapshotLocked()
	delete(disk.Backups, name)
	if err := writeRepoStateDisk(fs, disk); err != nil {
		return err
	}
	rs.Backups.Delete(name)
	return nil
}

func (rs *RepoState) UpdateBranchAndSave(fs filesys.ReadWriteFS, name string, cfg BranchConfig) error {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.closed {
		return ErrRepoStateClosed
	}
	rs.ensureMapsLocked()

	disk := rs.snapshotLocked()
	disk.Branches[name] = cfg
	if err := writeRepoStateDisk(fs, disk); err != nil {
		return err
	}
	rs.Branches.Set(name, cfg)
	return nil
}

func findBranchConfigKey(branches map[string]BranchConfig, name string) (string, BranchConfig, bool) {
	if cfg, ok := branches[name]; ok {
		return name, cfg, true
	}
	for k, cfg := range branches {
		if strings.EqualFold(k, name) {
			return k, cfg, true
		}
	}
	return "", BranchConfig{}, false
}

// RenameBranchAndSave updates Head (if it points to |oldName|, case-insensitively) and moves any upstream
// branch config from |oldName| to |newName|. When |force| is true and |oldName| has no upstream, any stale
// upstream config on an overwritten |newName| is cleared.
func (rs *RepoState) RenameBranchAndSave(fs filesys.ReadWriteFS, oldName, newName string, force bool) error {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.closed {
		return ErrRepoStateClosed
	}
	rs.ensureMapsLocked()

	disk := rs.snapshotLocked()
	changed := false

	headUpdated := false
	var newHead ref.MarshalableRef
	if rs.Head.Ref != nil && strings.EqualFold(rs.Head.Ref.GetPath(), oldName) {
		newHead = ref.MarshalableRef{Ref: ref.NewBranchRef(newName)}
		disk.Head = newHead
		headUpdated = true
		changed = true
	}

	oldKey, oldCfg, hasOld := findBranchConfigKey(disk.Branches, oldName)
	var keysToDelete []string
	setNewCfg := false

	if hasOld {
		if oldKey != newName {
			delete(disk.Branches, oldKey)
			keysToDelete = append(keysToDelete, oldKey)
		}
		if existingNewKey, _, hasExistingNew := findBranchConfigKey(disk.Branches, newName); hasExistingNew && existingNewKey != newName {
			delete(disk.Branches, existingNewKey)
			keysToDelete = append(keysToDelete, existingNewKey)
		}
		disk.Branches[newName] = oldCfg
		setNewCfg = true
		changed = true
	} else if force {
		if existingNewKey, _, hasExistingNew := findBranchConfigKey(disk.Branches, newName); hasExistingNew {
			delete(disk.Branches, existingNewKey)
			keysToDelete = append(keysToDelete, existingNewKey)
			changed = true
		}
	}

	if !changed {
		return nil
	}

	if err := writeRepoStateDisk(fs, disk); err != nil {
		return err
	}

	if headUpdated {
		rs.Head = newHead
	}
	for _, k := range keysToDelete {
		rs.Branches.Delete(k)
	}
	if setNewCfg {
		rs.Branches.Set(newName, oldCfg)
	}
	return nil
}

// DeleteBranchAndSave removes any upstream branch config for |branchName| (matched case-insensitively).
func (rs *RepoState) DeleteBranchAndSave(fs filesys.ReadWriteFS, branchName string) error {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.closed {
		return ErrRepoStateClosed
	}
	rs.ensureMapsLocked()

	disk := rs.snapshotLocked()
	matchKey, _, ok := findBranchConfigKey(disk.Branches, branchName)
	if !ok {
		return nil
	}

	delete(disk.Branches, matchKey)
	if err := writeRepoStateDisk(fs, disk); err != nil {
		return err
	}
	rs.Branches.Delete(matchKey)
	return nil
}

func (rs *RepoState) AddRemote(r Remote) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.ensureMapsLocked()
	rs.Remotes.Set(r.Name, r)
}

func (rs *RepoState) RemoveRemote(r Remote) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.ensureMapsLocked()
	rs.Remotes.Delete(r.Name)
	UnsetRemoteUpstream(rs.Branches, r.Name)
}

// UnsetRemoteUpstream removes branch tracking configuration for |remoteName|.
//
// Any branch in |branches| tracking |remoteName| is deleted from the map.
// If |branches| is nil, UnsetRemoteUpstream does nothing.
func UnsetRemoteUpstream(branches *concurrentmap.Map[string, BranchConfig], remoteName string) {
	if branches == nil {
		return
	}
	for name, cfg := range branches.Snapshot() {
		if cfg.Remote == remoteName {
			branches.Delete(name)
		}
	}
}

func (rs *RepoState) AddBackup(r Remote) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.ensureMapsLocked()
	rs.Backups.Set(r.Name, r)
}

func (rs *RepoState) RemoveBackup(r Remote) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.ensureMapsLocked()
	rs.Backups.Delete(r.Name)
}
