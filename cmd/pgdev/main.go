package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/jackc/pgx/v5/pgxpool"
)

// pgdev boots a self-contained PostgreSQL 16 instance, applies migrations/001_init.sql,
// and stays running until SIGINT/SIGTERM—enabling full PostgreSQL 16 E2E verification even without Docker.
func main() {
	port := flag.Uint("port", 54340, "PostgreSQL port")
	migrationPath := flag.String("migration", "migrations/001_init.sql", "Path to SQL migration file")
	readyFile := flag.String("ready-file", "/tmp/mobbank-pgdev.ready", "File written once PostgreSQL is ready")
	flag.Parse()

	runtimePath := filepath.Join(os.TempDir(), fmt.Sprintf("mobbank-pgdev-%d", time.Now().UnixNano()))
	pg := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().
		Version(embeddedpostgres.V16).
		Port(uint32(*port)).
		Database("mobbank").
		Username("postgres").
		Password("postgres").
		RuntimePath(runtimePath).
		StartTimeout(45 * time.Second))

	if err := pg.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "failed to start PostgreSQL 16: %v\n", err)
		os.Exit(1)
	}
	defer func() {
		_ = pg.Stop()
		_ = os.RemoveAll(runtimePath)
		_ = os.Remove(*readyFile)
	}()

	dbURL := fmt.Sprintf("postgres://postgres:postgres@127.0.0.1:%d/mobbank?sslmode=disable", *port)
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		fmt.Fprintf(os.Stderr, "pgxpool.New: %v\n", err)
		os.Exit(1)
	}
	sqlBytes, err := os.ReadFile(*migrationPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read migration: %v\n", err)
		os.Exit(1)
	}
	if _, err := pool.Exec(ctx, string(sqlBytes)); err != nil {
		fmt.Fprintf(os.Stderr, "exec migration: %v\n", err)
		os.Exit(1)
	}
	pool.Close()

	_ = os.WriteFile(*readyFile, []byte(dbURL+"\n"), 0o644)
	fmt.Printf("PostgreSQL 16 ready at %s\n", dbURL)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	fmt.Println("Shutting down PostgreSQL 16 cleanly...")
}
