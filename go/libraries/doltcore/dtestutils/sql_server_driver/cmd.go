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

package sql_server_driver

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/go-sql-driver/mysql"
	_ "github.com/go-sql-driver/mysql"
)

var DoltPath string
var DelvePath string

const TestUserName = "Bats Tests"
const TestEmailAddress = "bats@email.fake"

// ConnectTimeout is how long OpenDB and ConnectDB wait for a server to accept connections. Slow CI machines can take
// several seconds to start one.
const ConnectTimeout = 30 * time.Second
const RetrySleepDuration = 50 * time.Millisecond

const EnvDoltBinPath = "DOLT_BIN_PATH"

func init() {
	path := os.Getenv(EnvDoltBinPath)
	if path == "" {
		path = "dolt"
	}
	path = filepath.Clean(path)
	var err error

	DoltPath, err = exec.LookPath(path)
	if err != nil {
		log.Printf("did not find dolt binary: %v\n", err.Error())
	}

	DelvePath, _ = exec.LookPath("dlv")
}

// DoltUser is an abstraction for a user account that calls `dolt` CLI
// commands. All of our dolt binary invocations are done through DoltUser.
//
// For our purposes, it does the following:
// * owns a tmpdir, to which it sets DOLT_ROOT_PATH when invoking dolt.
// * some initial dolt global config,
//   - user.name
//   - user.email
//   - metrics.disabled = true
//
// * can create repo stores, which will be a tmpdir to store a repo and/or subrepos.
type DoltUser struct {
	tmpdir string
}

var _ DoltCmdable = DoltUser{}
var _ DoltDebuggable = DoltUser{}

func NewDoltUser() (DoltUser, error) {
	tmpdir, err := os.MkdirTemp("", "go-sql-server-driver-")
	if err != nil {
		return DoltUser{}, err
	}
	res := DoltUser{tmpdir}
	err = res.DoltExec("config", "--global", "--add", "metrics.disabled", "true")
	if err != nil {
		return DoltUser{}, err
	}
	err = res.DoltExec("config", "--global", "--add", "user.name", TestUserName)
	if err != nil {
		return DoltUser{}, err
	}
	err = res.DoltExec("config", "--global", "--add", "user.email", TestEmailAddress)
	if err != nil {
		return DoltUser{}, err
	}
	return res, nil
}

func (u DoltUser) DoltCmd(args ...string) *exec.Cmd {
	cmd := exec.Command(DoltPath, args...)
	cmd.Dir = u.tmpdir
	cmd.Env = append(os.Environ(), "DOLT_ROOT_PATH="+u.tmpdir)
	ApplyCmdAttributes(cmd)
	return cmd
}

func (u DoltUser) DoltDebug(debuggerPort int, args ...string) *exec.Cmd {
	if DelvePath != "" {
		dlvArgs := []string{
			fmt.Sprintf("--listen=:%d", debuggerPort),
			"--headless",
			"--api-version=2",
			"--accept-multiclient",
			"exec",
			DoltPath,
			"--",
		}
		cmd := exec.Command(DelvePath, append(dlvArgs, args...)...)
		cmd.Dir = u.tmpdir
		cmd.Env = append(os.Environ(), "DOLT_ROOT_PATH="+u.tmpdir)
		ApplyCmdAttributes(cmd)
		return cmd
	} else {
		panic("dlv not found")
	}
}

func (u DoltUser) DoltExec(args ...string) error {
	cmd := u.DoltCmd(args...)
	return cmd.Run()
}

func (u DoltUser) MakeRepoStore() (RepoStore, error) {
	tmpdir, err := os.MkdirTemp(u.tmpdir, "repo-store-")
	if err != nil {
		return RepoStore{}, err
	}
	return RepoStore{u, tmpdir}, nil
}

func (u DoltUser) Cleanup() error {
	return os.RemoveAll(u.tmpdir)
}

type RepoStore struct {
	user DoltUser
	Dir  string
}

var _ DoltCmdable = RepoStore{}
var _ DoltDebuggable = RepoStore{}

func (rs RepoStore) MakeRepo(name string) (Repo, error) {
	path := filepath.Join(rs.Dir, name)
	err := os.Mkdir(path, 0750)
	if err != nil {
		return Repo{}, err
	}
	ret := Repo{rs.user, path}
	err = ret.DoltExec("init")
	if err != nil {
		return Repo{}, err
	}
	return ret, nil
}

func (rs RepoStore) DoltCmd(args ...string) *exec.Cmd {
	cmd := rs.user.DoltCmd(args...)
	cmd.Dir = rs.Dir
	return cmd
}

func (rs RepoStore) DoltDebug(debuggerPort int, args ...string) *exec.Cmd {
	cmd := rs.user.DoltDebug(debuggerPort, args...)
	cmd.Dir = rs.Dir
	return cmd
}

type Repo struct {
	user DoltUser
	Dir  string
}

func (r Repo) DoltCmd(args ...string) *exec.Cmd {
	cmd := r.user.DoltCmd(args...)
	cmd.Dir = r.Dir
	return cmd
}

func (r Repo) DoltExec(args ...string) error {
	cmd := r.DoltCmd(args...)
	err := cmd.Start()
	if err != nil {
		return err
	}
	return cmd.Wait()
}

func (r Repo) CreateRemote(name, url string) error {
	cmd := r.DoltCmd("remote", "add", name, url)
	return cmd.Run()
}

type SqlServer struct {
	Name        string
	Done        chan struct{}
	Cmd         *exec.Cmd
	CmdWaitErr  error
	Port        int
	DebugPort   int
	Output      *bytes.Buffer
	DBName      string
	RecreateCmd func(args ...string) *exec.Cmd

	// Where to write server log output for display. If nil,
	// defaults to os.Stdout.
	LogWriter io.Writer

	// If non-nil, called with each complete line of server output.
	OutputVisitor func(string)
}

type SqlServerOpt func(s *SqlServer)

func WithArgs(args ...string) SqlServerOpt {
	return func(s *SqlServer) {
		s.Cmd.Args = append(s.Cmd.Args, args...)
	}
}

func WithName(name string) SqlServerOpt {
	return func(s *SqlServer) {
		s.Name = name
	}
}

func WithEnvs(envs ...string) SqlServerOpt {
	return func(s *SqlServer) {
		s.Cmd.Env = append(s.Cmd.Env, envs...)
	}
}

func WithPort(port int) SqlServerOpt {
	return func(s *SqlServer) {
		s.Port = port
	}
}

func WithOutputVisitor(f func(string)) SqlServerOpt {
	return func(s *SqlServer) {
		s.OutputVisitor = f
	}
}

func WithLogWriter(w io.Writer) SqlServerOpt {
	return func(s *SqlServer) {
		s.LogWriter = w
	}
}

func WithDebugPort(port int) SqlServerOpt {
	return func(s *SqlServer) {
		s.DebugPort = port
	}
}

type DoltCmdable interface {
	DoltCmd(args ...string) *exec.Cmd
}

type DoltDebuggable interface {
	DoltDebug(debuggerPort int, args ...string) *exec.Cmd
}

func StartSqlServer(dc DoltCmdable, opts ...SqlServerOpt) (*SqlServer, error) {
	cmd := dc.DoltCmd("sql-server")
	return runSqlServerCommand(dc, opts, cmd)
}

func DebugSqlServer(dc DoltCmdable, debuggerPort int, opts ...SqlServerOpt) (*SqlServer, error) {
	ddb, ok := dc.(DoltDebuggable)
	if !ok {
		return nil, fmt.Errorf("%T does not implement DoltDebuggable", dc)
	}

	cmd := ddb.DoltDebug(debuggerPort, "sql-server")
	return runSqlServerCommand(dc, append(opts, WithDebugPort(debuggerPort)), cmd)
}

func runSqlServerCommand(dc DoltCmdable, opts []SqlServerOpt, cmd *exec.Cmd) (*SqlServer, error) {
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	cmd.Stderr = cmd.Stdout
	output := new(bytes.Buffer)
	done := make(chan struct{})

	server := &SqlServer{
		Done:   done,
		Cmd:    cmd,
		Port:   3306,
		Output: output,
	}
	for _, o := range opts {
		o(server)
	}

	server.RecreateCmd = func(args ...string) *exec.Cmd {
		if server.DebugPort > 0 {
			ddb, ok := dc.(DoltDebuggable)
			if !ok {
				panic(fmt.Sprintf("%T does not implement DoltDebuggable", dc))
			}
			return ddb.DoltDebug(server.DebugPort, args...)
		} else {
			return dc.DoltCmd(args...)
		}
	}

	// Start before launching the wait goroutine: Cmd.Wait must not run
	// concurrently with Cmd.Start.
	if err = cmd.Start(); err != nil {
		return nil, err
	}

	go func() {
		defer func() {
			server.CmdWaitErr = cmd.Wait()
			close(done)
		}()
		logw := server.LogWriter
		if logw == nil {
			logw = os.Stdout
		}
		multiCopyWithNamePrefix(logw, output, stdout, server.Name, server.OutputVisitor)
	}()

	return server, nil
}

func (s *SqlServer) ErrorStop() error {
	<-s.Done
	return s.CmdWaitErr
}

func multiCopyWithNamePrefix(stdout, captured io.Writer, in io.Reader, name string, visitor func(string)) {
	reader := bufio.NewReader(in)
	multiOut := io.MultiWriter(stdout, captured)
	var lineBuf []byte
	wantsPrefix := true
	for {
		line, isPrefix, err := reader.ReadLine()
		if err != nil {
			return
		}
		if wantsPrefix && name != "" {
			stdout.Write([]byte("["))
			stdout.Write([]byte(name))
			stdout.Write([]byte("] "))
		}
		multiOut.Write(line)
		if isPrefix {
			if visitor != nil {
				lineBuf = append(lineBuf, line...)
			}
			wantsPrefix = false
		} else {
			multiOut.Write([]byte("\n"))
			if visitor != nil {
				if lineBuf != nil {
					lineBuf = append(lineBuf, line...)
					visitor(string(lineBuf))
					lineBuf = nil
				} else {
					visitor(string(line))
				}
			}
			wantsPrefix = true
		}
	}
}

func (s *SqlServer) Restart(newargs *[]string, newenvs *[]string) error {
	err := s.GracefulStop()
	if err != nil {
		return err
	}
	return s.respawn(newargs, newenvs)
}

// KillStop hard-kills the running server process (SIGKILL on unix,
// TerminateProcess on windows) and waits for it to exit. It reports whether the
// process had already exited before we killed it: if exitedEarly is true,
// waitErr is that exit's status (non-nil means the process crashed); otherwise
// waitErr is the expected kill-induced status and should be ignored.
func (s *SqlServer) KillStop() (exitedEarly bool, waitErr error) {
	select {
	case <-s.Done:
		return true, s.CmdWaitErr
	default:
	}
	if err := s.Cmd.Process.Kill(); err != nil {
		// Kill errors only if the process has already finished.
		<-s.Done
		return true, s.CmdWaitErr
	}
	<-s.Done
	return false, s.CmdWaitErr
}

// KillRestart is like Restart but hard-kills the current process (see KillStop)
// instead of stopping it gracefully. It returns an error only if the killed
// process had already crashed on its own, or the replacement failed to start.
func (s *SqlServer) KillRestart(newargs *[]string, newenvs *[]string) error {
	exitedEarly, waitErr := s.KillStop()
	if exitedEarly && waitErr != nil {
		return waitErr
	}
	return s.respawn(newargs, newenvs)
}

// respawn recreates and starts the server command, reusing the previous args
// (or newargs/newenvs when provided).
func (s *SqlServer) respawn(newargs *[]string, newenvs *[]string) error {
	args := s.Cmd.Args[1:]
	if newargs != nil {
		args = append([]string{"sql-server"}, (*newargs)...)
	}
	cmd := s.RecreateCmd(args...)
	if newenvs != nil {
		cmd.Env = append(cmd.Env, (*newenvs)...)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	cmd.Stderr = cmd.Stdout
	// Start before launching the wait goroutine: Cmd.Wait must not run
	// concurrently with Cmd.Start. cmd/done are captured as locals so the
	// goroutine never touches s.Cmd/s.Done, which a later respawn reassigns.
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan struct{})
	s.Cmd = cmd
	s.CmdWaitErr = nil
	s.Done = done
	go func() {
		defer func() {
			s.CmdWaitErr = cmd.Wait()
			close(done)
		}()
		logw := s.LogWriter
		if logw == nil {
			logw = os.Stdout
		}
		multiCopyWithNamePrefix(logw, s.Output, stdout, s.Name, s.OutputVisitor)
	}()
	return nil
}

func (s *SqlServer) DB(c Connection) (*sql.DB, error) {
	connector, err := s.Connector(c)
	if err != nil {
		return nil, err
	}
	return OpenDB(connector)
}

// If a test needs to circumvent the database/sql connection pool
// it can use the raw MySQL connector.
func (s *SqlServer) Connector(c Connection) (driver.Connector, error) {
	pass, err := c.Password()
	if err != nil {
		return nil, err
	}
	dsn := GetDSN(c.User, pass, s.DBName, "127.0.0.1", s.Port, c.DriverParams)
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	// See the comment on WithConnectRetriesDisabled for why we do this.
	cfg.Apply(mysql.BeforeConnect(func(ctx context.Context, cfg *mysql.Config) error {
		// TODO: This could be more robust if we sniffed it on first connect.
		const numAttemptsGoLibraryMakes = 3
		if attempt, ok := incrementConnectRetryAttempts(ctx); ok && attempt < numAttemptsGoLibraryMakes {
			return driver.ErrBadConn
		}
		return nil
	}))
	return mysql.NewConnector(cfg)
}

func GetDSN(user, password, name, host string, port int, driverParams map[string]string) string {
	params := make(url.Values)
	params.Set("allowAllFiles", "true")
	params.Set("tls", "preferred")
	for k, v := range driverParams {
		params.Set(k, v)
	}
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?%s", user, password, host, port, name, params.Encode())
	return dsn
}

func OpenDB(connector driver.Connector) (*sql.DB, error) {
	db := sql.OpenDB(connector)
	if err := pingUntilReady(db); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}

func ConnectDB(user, password, name, host string, port int, params map[string]string) (*sql.DB, error) {
	dsn := GetDSN(user, password, name, host, port, params)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	if err := pingUntilReady(db); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}

// pingUntilReady pings db until it answers or ConnectTimeout passes. The timeout also bounds a ping that hangs in
// the TCP dial or the MySQL handshake.
func pingUntilReady(db *sql.DB) error {
	ctx, cancel := context.WithTimeout(context.Background(), ConnectTimeout)
	defer cancel()
	ticker := time.NewTicker(RetrySleepDuration)
	defer ticker.Stop()
	var lastErr error
	for {
		err := db.PingContext(ctx)
		if err == nil {
			return nil
		}
		// A ping cut off by the timeout only reports the timeout; keep the error from before it.
		if ctx.Err() == nil || lastErr == nil {
			lastErr = err
		}
		select {
		case <-ctx.Done():
			return lastErr
		case <-ticker.C:
		}
	}
}

type connectRetryAttemptKeyType int

var connectRetryAttemptKey connectRetryAttemptKeyType

// The database/sql package in Go takes connections out of a
// connection pool or opens a new connection to the database. It has
// logic in it that looks for driver.ErrBadConn responses when it is
// opening a connection and automatically retries those connections a
// fixed number of times before actually surfacing the error to the
// caller. This behavior interferes with some testing we want to do
// against the behavior of the server.
//
// WithConnectionRetriesDisabled is a hack which circumvents these
// retries. It works by embedding a counter into the returned context,
// which should then be passed to *sql.DB.Conn(). An interceptor has
// been installed on the |mysql.Connector| which looks for this
// counter and fast-fails the first few calls into the driver. That
// way the first call which goes through to the driver is the last and
// final retry from *sql.DB.
func WithConnectRetriesDisabled(ctx context.Context) context.Context {
	return context.WithValue(ctx, connectRetryAttemptKey, &retryAttempt{})
}

type retryAttempt struct {
	attempt int
}

func incrementConnectRetryAttempts(ctx context.Context) (int, bool) {
	v := ctx.Value(connectRetryAttemptKey)
	if v != nil {
		if v, ok := v.(*retryAttempt); ok {
			v.attempt += 1
			return v.attempt, true
		}
	}
	return 0, false
}
