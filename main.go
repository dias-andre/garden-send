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
	"net/mail"
	"os"
	"os/signal"
	"syscall"
	"time"
)

const (
	defaultDatabaseURL = "postgres://garden:garden@127.0.0.1:55432/garden?sslmode=disable"

	usage = `usage: garden-send <command> [flags]

commands:
  import <file.csv>  add the recipients of a CSV file as pending deliveries
  send [flags]       send the pending deliveries (see send -h)
  serve [flags]      stay up and send load test campaigns on demand (see serve -h)
  status             show the state of the campaign
  metrics [flags]    export the metrics of the campaign (see metrics -h)

The database is read from DATABASE_URL, and the SMTP server of send from
SMTP_ADDR or -smtp.`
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
	case "send":
		return runSend(ctx, databaseURL, args, out)
	case "serve":
		return runServe(ctx, databaseURL, args)
	case "status":
		return runStatus(ctx, databaseURL, out)
	case "metrics":
		return runMetrics(ctx, databaseURL, args, out)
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

	pool, err := openStore(ctx, databaseURL, 1, 0)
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

// deliveryFlags registers the flags shared by send and serve. The returned
// function validates them and resolves the addresses.
func deliveryFlags(flags *flag.FlagSet, config *sendConfig, workers, rate int) func(context.Context) error {
	smtpAddress := flags.String("smtp", cmp.Or(os.Getenv("SMTP_ADDR"), "127.0.0.1:1025"), "local SMTP server")
	from := flags.String("from", "campaign@garden-send.test", "sender address")
	flags.IntVar(&config.workers, "workers", workers, "concurrent sends")
	flags.IntVar(&config.retries, "retries", 3, "retries of a failed delivery")
	flags.DurationVar(&config.backoff, "backoff", 500*time.Millisecond, "delay before the first retry, doubled on each one")
	flags.IntVar(&config.rate, "rate", rate, "attempts allowed in each -per interval")
	flags.DurationVar(&config.per, "per", time.Second, "rate limit interval")
	flags.DurationVar(&config.timeout, "timeout", 10*time.Second, "limit of each SMTP attempt")

	return func(ctx context.Context) error {
		if flags.NArg() > 0 {
			return fmt.Errorf("unexpected argument %q", flags.Arg(0))
		}
		if err := config.validate(); err != nil {
			return err
		}
		var err error
		if config.message.from, err = mail.ParseAddress(*from); err != nil {
			return fmt.Errorf("-from: %w", err)
		}
		config.smtpAddress, err = localAddress(ctx, *smtpAddress)
		return err
	}
}

// signalContext is cancelled by the first signal, which also restores the
// default behaviour, so a second one kills the process.
func signalContext(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop)
	return ctx, stop
}

func runSend(ctx context.Context, databaseURL string, args []string, out io.Writer) error {
	var config sendConfig
	flags := flag.NewFlagSet("send", flag.ContinueOnError)
	resolve := deliveryFlags(flags, &config, 4, 10)
	flags.StringVar(&config.message.subject, "subject", "Hello from garden-send", "message subject")
	bodyFile := flags.String("body-file", "", "file with the plain text body")
	if err := flags.Parse(args); err != nil {
		return err
	}

	ctx, stop := signalContext(ctx)
	defer stop()
	if err := resolve(ctx); err != nil {
		return err
	}
	config.message.body = "This is a test campaign.\n"
	if *bodyFile != "" {
		body, err := os.ReadFile(*bodyFile)
		if err != nil {
			return err
		}
		config.message.body = string(body)
	}

	// each worker may hold one locked row, plus room for the other queries
	pool, err := openStore(ctx, databaseURL, config.workers+2, config.timeout+2*dbTimeout)
	if err != nil {
		return err
	}
	defer pool.Close()

	c := &campaign{sendConfig: config, pool: pool}
	if err := c.run(ctx); err != nil {
		return err
	}
	fmt.Fprintf(out, "sent: %d, failed: %d, skipped: %d\n", c.sent.Load(), c.failed.Load(), c.skipped.Load())
	if c.skipped.Load() > 0 {
		fmt.Fprintln(out, "skipped deliveries were held or finished by another process: check status")
	}
	if ctx.Err() != nil {
		fmt.Fprintln(out, "interrupted: the remaining deliveries are still pending")
	}
	// garden reports a drain as successful even if the hooks failed
	if n := c.unsaved.Load(); n > 0 {
		return fmt.Errorf("%d results could not be saved: those deliveries are still pending", n)
	}
	return nil
}

func runStatus(ctx context.Context, databaseURL string, out io.Writer) error {
	pool, err := openStore(ctx, databaseURL, 1, 0)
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
