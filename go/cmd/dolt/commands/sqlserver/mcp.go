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

package sqlserver

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"time"

	mcpserver "github.com/mark3labs/mcp-go/server"
	"github.com/sirupsen/logrus"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	pkgmcp "github.com/dolthub/dolt-mcp/mcp/pkg"
	mcpdb "github.com/dolthub/dolt-mcp/mcp/pkg/db"
	"github.com/dolthub/dolt-mcp/mcp/pkg/toolsets"
	"github.com/dolthub/dolt/go/libraries/utils/svcs"
)

// MCPConfig encapsulates MCP-specific configuration for the sql-server
type MCPConfig struct {
	Port     *int
	Host     string
	User     *string
	Password *string
	Database *string
}

// logrusZapCore implements a zapcore.Core that forwards entries to a logrus.Logger
type logrusZapCore struct {
	l      *logrus.Logger
	prefix string
}

func newZapFromLogrusWithPrefix(l *logrus.Logger, prefix string) *zap.Logger {
	core := &logrusZapCore{l: l, prefix: prefix}
	return zap.New(core, zap.AddCallerSkip(1))
}

func (c *logrusZapCore) With(fields []zapcore.Field) zapcore.Core {
	// zap will call Write with fields; we don't need to carry state here
	return c
}

func (c *logrusZapCore) Enabled(lvl zapcore.Level) bool {
	// Respect logrus current level: allow messages at or above the configured level.
	// Note: logrus levels are ordered with lower numeric values being more severe.
	// So we log when entryLevel <= loggerLevel (e.g., Info(4) should pass when logger is Debug(5)).
	return zapToLogrusLevel(lvl) <= c.l.GetLevel()
}

func (c *logrusZapCore) Check(ent zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(ent.Level) {
		return ce.AddCore(ent, c)
	}
	return ce
}

func (c *logrusZapCore) Write(ent zapcore.Entry, fields []zapcore.Field) error {
	enc := zapcore.NewMapObjectEncoder()
	for _, f := range fields {
		f.AddTo(enc)
	}
	// Build fields map
	lf := logrus.Fields(enc.Fields)
	msg := c.prefix + ent.Message
	c.l.WithFields(lf).Log(zapToLogrusLevel(ent.Level), msg)
	return nil
}

func (c *logrusZapCore) Sync() error { return nil }

func zapToLogrusLevel(l zapcore.Level) logrus.Level {
	switch l {
	case zapcore.DebugLevel:
		return logrus.DebugLevel
	case zapcore.InfoLevel:
		return logrus.InfoLevel
	case zapcore.WarnLevel:
		return logrus.WarnLevel
	case zapcore.ErrorLevel:
		return logrus.ErrorLevel
	case zapcore.DPanicLevel, zapcore.PanicLevel, zapcore.FatalLevel:
		return logrus.FatalLevel
	default:
		return logrus.InfoLevel
	}
}

// mcpSQLHost returns the host the MCP server dials to reach the SQL listener: the
// listener's own host, or loopback when the listener binds a wildcard address.
func mcpSQLHost(sqlHost string) string {
	if sqlHost == "" {
		return "127.0.0.1"
	}
	if ip := net.ParseIP(sqlHost); ip != nil && ip.IsUnspecified() {
		return "127.0.0.1"
	}
	return sqlHost
}

// mcpService serves the MCP HTTP server alongside sql-server.
type mcpService struct {
	cfg  *Config
	lgr  *logrus.Logger
	lis  net.Listener
	srv  *http.Server
	done chan struct{}
}

// Init builds the MCP server and binds its listener on the configured host and port.
func (s *mcpService) Init(context.Context) error {
	cfg := s.cfg
	if cfg.MCP.User == nil || *cfg.MCP.User == "" {
		return errors.New("MCP user not defined")
	}

	// Logger for MCP (prefix and level inherited from logrus)
	logger := newZapFromLogrusWithPrefix(s.lgr, "[dolt-mcp] ")

	password := ""
	if cfg.MCP.Password != nil {
		password = *cfg.MCP.Password
	}
	dbName := ""
	if cfg.MCP.Database != nil {
		dbName = *cfg.MCP.Database
	}
	dbConf := mcpdb.Config{
		Host:         mcpSQLHost(cfg.ServerConfig.Host()),
		Port:         cfg.ServerConfig.Port(),
		User:         *cfg.MCP.User,
		Password:     password,
		DatabaseName: dbName,
	}

	// The library's HTTP server only listens on ":<port>", so we use it to build the
	// MCP server and its tools, and serve that from our own listener.
	mcpSrv, err := pkgmcp.NewMCPHTTPServer(
		logger,
		dbConf,
		*cfg.MCP.Port,
		nil, // jwkClaimsMap
		"",  // jwkUrl
		nil, // tlsConfig
		toolsets.WithToolSet(&toolsets.PrimitiveToolSetV1{}),
	)
	if err != nil {
		return fmt.Errorf("failed to create Dolt MCP HTTP server: %w", err)
	}
	s.srv = &http.Server{
		Handler: mcpserver.NewStreamableHTTPServer(mcpSrv.MCP(), mcpserver.WithLogger(pkgmcp.NewZapUtilLogger(logger))),
	}

	addr := net.JoinHostPort(cfg.MCP.Host, strconv.Itoa(*cfg.MCP.Port))
	s.lis, err = net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s.done = make(chan struct{})

	// HP is the MCP HTTP bind host:port; SQL_HP is the SQL server host:port used by MCP.
	s.lgr.Infof("Starting Dolt MCP server with Config HP=\"%s\"|SQL_HP=\"%s\"|U=\"%s\"|DB=\"%s\"",
		s.lis.Addr(), net.JoinHostPort(dbConf.Host, strconv.Itoa(dbConf.Port)), dbConf.User, dbName)
	s.lgr.Warnf("The MCP server's HTTP endpoint on %s is unauthenticated.", s.lis.Addr())
	s.lgr.Warnf("Anyone who can make requests to it can use the MCP tools with the privileges of SQL user '%s'.", dbConf.User)
	s.lgr.Warn("mcp_server is intended for local access to a database on this machine, not for deployments.")
	s.lgr.Warn("For authenticated access, run the standalone dolt-mcp-server instead: https://github.com/dolthub/dolt-mcp")
	return nil
}

func (s *mcpService) Run(context.Context) {
	defer close(s.done)
	s.lgr.Infof("Dolt MCP server ready. Accepting connections.")
	if err := s.srv.Serve(s.lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
		s.lgr.WithField("component", "dolt-mcp").Errorf("error serving Dolt MCP server: %v", err)
	}
}

func (s *mcpService) Stop(rs svcs.RunState) error {
	if rs == svcs.RunNotInvoked {
		return s.lis.Close()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := s.srv.Shutdown(ctx)
	<-s.done
	return err
}

// registerMCPService wires the MCP service into the controller.
func registerMCPService(controller *svcs.Controller, cfg *Config, lgr *logrus.Logger) {
	if cfg.MCP == nil || cfg.MCP.Port == nil || *cfg.MCP.Port <= 0 {
		return
	}
	_ = controller.Register(&mcpService{cfg: cfg, lgr: lgr})
}
