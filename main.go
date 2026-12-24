// Command garden-send sends an e-mail campaign to a local SMTP server, keeping
// the state of each delivery in PostgreSQL.
package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
)

const (
	defaultDatabaseURL = "postgres://garden:garden@127.0.0.1:55432/garden?sslmode=disable"

	usage = `usage: garden-send <command> [flags]

commands:
  import <file.csv>  add the recipients of a CSV file as pending deliveries
  status             show the state of the campaign

The database is read from DATABASE_URL.`
)

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdout); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "garden-send:", err)
		}
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	databaseURL := cmp.Or(os.Getenv("DATABASE_URL"), defaultDatabaseURL)

	switch command, args := args[0], args[1:]; command {
	case "import":
		return runImport(ctx, databaseURL, args, out)
	case "status":
		return runStatus(ctx, databaseURL, out)
	default:
		return fmt.Errorf("unknown command %q\n%s", command, usage)
	}
}

func runImport(ctx context.Context, databaseURL string, args []string, out io.Writer) error {
	if len(args) != 1 {
		return errors.New("usage: garden-send import <file.csv>")
	}
	file, err := os.Open(args[0])
	if err != nil {
		return err
	}
	defer file.Close()

	recipients, err := readRecipients(file)
	if err != nil {
		return err
	}

	pool, err := openStore(ctx, databaseURL, 1)
	if err != nil {
		return err
	}
	defer pool.Close()

	added, err := insertRecipients(ctx, pool, recipients)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "imported %d recipients, %d already there\n", added, int64(len(recipients))-added)
	return nil
}

func runStatus(ctx context.Context, databaseURL string, out io.Writer) error {
	pool, err := openStore(ctx, databaseURL, 1)
	if err != nil {
		return err
	}
	defer pool.Close()

	report, err := loadStatus(ctx, pool)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "pending: %d\nsent:    %d\nfailed:  %d\n", report.Pending, report.Sent, report.Failed)
	for _, f := range report.Failures {
		fmt.Fprintf(out, "  #%d %s (retries: %d): %s\n", f.ID, f.Recipient, f.Retries, f.LastError)
	}
	return nil
}
