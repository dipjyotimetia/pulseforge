// Command pulseforge-sql is a pulseforge adapter for SQL databases: Cloud
// Spanner (GoogleSQL and PostgreSQL dialects), PostgreSQL and everything that
// speaks its protocol (Cloud SQL, AlloyDB, Aurora, Azure Database,
// CockroachDB, YugabyteDB), and MySQL (Cloud SQL, Aurora, Azure, PlanetScale,
// TiDB). It serves pkg/sqladapter over the adapter.v0 contract.
//
// It is a module of its own so the drivers' dependencies stay out of
// pulseforge. To add a database, import its database/sql driver below and
// list its name in drivers; nothing in pulseforge changes.
//
//	go build -o bin/pulseforge-sql .
//	pulseforge adapters add --lock <plan dir>/adapters.lock orders-db bin/pulseforge-sql
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"

	"cloud.google.com/go/spanner"
	"github.com/dipjyotimetia/pulseforge/pkg/adaptersdk"
	"github.com/dipjyotimetia/pulseforge/pkg/sqladapter"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/googleapis/go-sql-spanner"
	_ "github.com/jackc/pgx/v5/stdlib"
	"google.golang.org/grpc/codes"
)

// drivers are the database/sql driver names this binary registers.
var drivers = []string{"spanner", "pgx", "mysql"}

func main() {
	socket := flag.String("socket", "", "unix socket to serve the adapter on (the engine passes it)")
	flag.Parse()
	if *socket == "" {
		fmt.Fprintln(os.Stderr, "pulseforge-sql: -socket is required")
		os.Exit(2)
	}
	if err := serve(*socket); err != nil {
		fmt.Fprintln(os.Stderr, "pulseforge-sql:", err)
		os.Exit(1)
	}
}

func serve(socket string) error {
	if err := os.RemoveAll(socket); err != nil {
		return err
	}
	lis, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	defer os.Remove(socket)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	a := sqladapter.New(sqladapter.Options{Name: "pulseforge-sql", Drivers: drivers, Classify: classify})
	if err := adaptersdk.Serve(ctx, lis, a); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

// classify gives Spanner's retryable and capacity errors classes of their
// own, so a report separates lock contention (aborted) and overload
// (resource_exhausted, unavailable) from bad queries.
func classify(err error) string {
	switch spanner.ErrCode(err) {
	case codes.Aborted:
		return "aborted"
	case codes.ResourceExhausted:
		return "resource_exhausted"
	case codes.Unavailable:
		return "unavailable"
	case codes.DeadlineExceeded:
		return "deadline_exceeded"
	case codes.FailedPrecondition:
		return "failed_precondition"
	case codes.NotFound:
		return "not_found"
	case codes.AlreadyExists:
		return "already_exists"
	case codes.PermissionDenied, codes.Unauthenticated:
		return "auth"
	}
	return ""
}
