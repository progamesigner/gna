package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/progamesigner/gna/internal/mcpserver"
)

// mcp serves the MCP tools until ctx ends. Tokens come from GNA_MCP_TOKENS_FILE; there
// is no unauthenticated mode.
func (a *app) mcp(ctx context.Context, out io.Writer) error {
	path := os.Getenv("GNA_MCP_TOKENS_FILE")
	if path == "" {
		return errors.New("GNA_MCP_TOKENS_FILE is required: a JSON file of tokens and the identities each may act for")
	}
	grants, err := mcpserver.LoadTokens(path)
	if err != nil {
		return err
	}
	addr := os.Getenv("GNA_MCP_LISTEN")
	if addr == "" {
		addr = ":8080"
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s := &mcpserver.Server{Manage: a.manage(), Grants: grants, Log: a.log}
	srv := &http.Server{Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	a.log.Info("gna mcp listening", "addr", ln.Addr().String(), "tokens", len(grants))
	fmt.Fprintf(out, "Serving MCP at http://%s/mcp\n", ln.Addr())
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
