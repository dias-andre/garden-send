package main

// These tests run the real binary against the PostgreSQL of docker-compose.yml
// (or TEST_DATABASE_URL) and an SMTP server inside the test.

import (
	"bytes"
	"cmp"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

var binary string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "garden-send-test")
	if err != nil {
		panic(err)
	}
	binary = filepath.Join(dir, "garden-send")
	// with the race detector, as garden calls the hooks from many goroutines
	build := exec.Command("go", "build", "-race", "-o", binary, ".")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		panic(err)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

type testCampaign struct {
	t          *testing.T
	url        string
	pool       *pgxpool.Pool
	recipients []string
}

// newCampaign imports the recipients into a schema of their own.
func newCampaign(t *testing.T, size int) *testCampaign {
	t.Helper()
	ctx := context.Background()
	base := cmp.Or(os.Getenv("TEST_DATABASE_URL"), defaultDatabaseURL)

	admin, err := pgxpool.New(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	if err := waitForDatabase(ctx, admin); err != nil {
		t.Fatalf("PostgreSQL is required (docker compose up -d): %v", err)
	}
	schema := fmt.Sprintf("test_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("PostgreSQL is required (docker compose up -d): %v", err)
	}
	t.Cleanup(func() { admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE") })

	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	query := u.Query()
	query.Set("search_path", schema)
	u.RawQuery = query.Encode()

	c := &testCampaign{t: t, url: u.String()}
	var content strings.Builder
	content.WriteString("email\n")
	for i := range size {
		recipient := fmt.Sprintf("user%03d@example.com", i)
		c.recipients = append(c.recipients, recipient)
		content.WriteString(recipient + "\n")
	}
	file := filepath.Join(t.TempDir(), "recipients.csv")
	if err := os.WriteFile(file, []byte(content.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	c.run("import", file)

	c.pool, err = pgxpool.New(ctx, c.url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.pool.Close)
	return c
}

type process struct {
	cmd    *exec.Cmd
	output bytes.Buffer
}

func (c *testCampaign) start(args ...string) *process {
	c.t.Helper()
	p := &process{cmd: exec.Command(binary, args...)}
	p.cmd.Env = append(os.Environ(), "DATABASE_URL="+c.url)
	p.cmd.Stdout, p.cmd.Stderr = &p.output, &p.output
	if err := p.cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	// only has an effect if the test failed before waiting for the process
	c.t.Cleanup(func() { p.cmd.Process.Kill() })
	return p
}

func (c *testCampaign) run(args ...string) string {
	c.t.Helper()
	p := c.start(args...)
	if err := p.cmd.Wait(); err != nil {
		c.t.Fatalf("garden-send %v: %v\n%s", args, err, &p.output)
	}
	return p.output.String()
}

func (c *testCampaign) count(status string) int {
	c.t.Helper()
	var n int
	err := c.pool.QueryRow(context.Background(),
		"SELECT count(*) FROM deliveries WHERE status = $1", status).Scan(&n)
	if err != nil {
		c.t.Fatal(err)
	}
	return n
}

func waitAccepted(t *testing.T, s *fakeSMTP, n int) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for s.accepted() < n {
		if time.Now().After(deadline) {
			t.Fatalf("only %d messages arrived", s.accepted())
		}
		time.Sleep(time.Millisecond)
	}
}

// duplicates fails the test if a recipient got nothing, and returns those which
// got more than one message.
func duplicates(t *testing.T, s *fakeSMTP, recipients []string) []string {
	t.Helper()
	var repeated []string
	for _, r := range recipients {
		_, received := s.count(r)
		if received == 0 {
			t.Errorf("%s got no e-mail", r)
		}
		if received > 1 {
			repeated = append(repeated, r)
		}
	}
	return repeated
}

func slowReply(s *fakeSMTP) {
	s.beforeReply = func() { time.Sleep(50 * time.Millisecond) }
}

func sendArgs(s *fakeSMTP, extra ...string) []string {
	return slices.Concat([]string{"send", "-smtp", s.address, "-rate", "200", "-backoff", "10ms"}, extra)
}

func TestKilledCampaignResumes(t *testing.T) {
	const size, workers = 100, 4
	c := newCampaign(t, size)
	server := startFakeSMTP(t, slowReply)

	first := c.start(sendArgs(server)...)
	waitAccepted(t, server, size/3)
	if err := first.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	first.cmd.Wait()
	sentBeforeRestart := c.count("sent")
	if sentBeforeRestart == size {
		t.Fatal("the campaign ended before the kill")
	}

	c.run(sendArgs(server)...)

	repeated := duplicates(t, server, c.recipients)
	t.Logf("killed with %d of %d recorded as sent; %d recipients got a duplicate (%d messages)",
		sentBeforeRestart, size, len(repeated), server.accepted())
	if len(repeated) > workers {
		t.Errorf("%d duplicates, but only %d sends can be in flight", len(repeated), workers)
	}
	if sent := c.count("sent"); sent != size {
		t.Errorf("%d recorded as sent, want %d", sent, size)
	}
}

func TestInterruptedCampaignStopsCleanly(t *testing.T) {
	const size = 100
	c := newCampaign(t, size)
	server := startFakeSMTP(t, slowReply)

	first := c.start(sendArgs(server)...)
	waitAccepted(t, server, size/3)
	if err := first.cmd.Process.Signal(syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	if err := first.cmd.Wait(); err != nil {
		t.Fatalf("interrupted send: %v\n%s", err, &first.output)
	}

	sent, pending := c.count("sent"), c.count("pending")
	if sent+pending != size || pending == 0 {
		t.Errorf("sent %d, pending %d, want them to add up to %d", sent, pending, size)
	}
	if sent != server.accepted() {
		t.Errorf("%d messages accepted but %d recorded", server.accepted(), sent)
	}

	c.run(sendArgs(server)...)
	if repeated := duplicates(t, server, c.recipients); len(repeated) > 0 {
		t.Errorf("duplicates after a clean stop: %v", repeated)
	}
}

func TestConcurrentSendersDoNotRepeat(t *testing.T) {
	const size = 100
	c := newCampaign(t, size)
	server := startFakeSMTP(t, slowReply)

	first := c.start(sendArgs(server)...)
	second := c.start(sendArgs(server)...)
	for _, p := range []*process{first, second} {
		if err := p.cmd.Wait(); err != nil {
			t.Fatalf("send: %v\n%s", err, &p.output)
		}
	}

	if repeated := duplicates(t, server, c.recipients); len(repeated) > 0 {
		t.Errorf("duplicates: %v", repeated)
	}
	if sent := c.count("sent"); sent != size {
		t.Errorf("%d recorded as sent, want %d", sent, size)
	}
}

func TestRetries(t *testing.T) {
	c := newCampaign(t, 3)
	flaky, broken := c.recipients[0], c.recipients[1]
	server := startFakeSMTP(t, func(s *fakeSMTP) {
		s.reject = func(recipient string, attempt int) bool {
			return recipient == broken || recipient == flaky && attempt == 1
		}
	})

	c.run(sendArgs(server, "-retries", "2")...)

	for _, want := range []struct {
		recipient, status string
		retries, attempts int
	}{
		{flaky, "sent", 1, 2},
		{broken, "failed", 2, 3},
		{c.recipients[2], "sent", 0, 1},
	} {
		var status, lastError string
		var retries int
		err := c.pool.QueryRow(context.Background(), `
			SELECT status, retries, coalesce(last_error, '') FROM deliveries
			WHERE recipient = $1`, want.recipient).Scan(&status, &retries, &lastError)
		if err != nil {
			t.Fatal(err)
		}
		attempts, _ := server.count(want.recipient)
		if status != want.status || retries != want.retries || attempts != want.attempts {
			t.Errorf("%s: status %s, retries %d, attempts %d; want %s, %d, %d",
				want.recipient, status, retries, attempts, want.status, want.retries, want.attempts)
		}
		if (want.attempts > 1) != strings.Contains(lastError, "rejected") {
			t.Errorf("%s: last error %q", want.recipient, lastError)
		}
	}
	if out := c.run("status"); !strings.Contains(out, broken) {
		t.Errorf("status does not list the failure:\n%s", out)
	}

	// 2 attempts for the flaky one, 3 for the broken one and 1 for the other
	var got summary
	if err := json.Unmarshal([]byte(c.run("metrics")), &got); err != nil {
		t.Fatal(err)
	}
	d, a := got.Deliveries, got.Attempts
	if d.Total != 3 || d.Sent != 2 || d.Failed != 1 || d.Retries != 3 {
		t.Errorf("deliveries: %+v", d)
	}
	if a.Total != 6 || a.Failed != 4 || a.AverageMS == nil || len(got.Errors) != 1 || got.Errors[0].Count != 4 {
		t.Errorf("attempts: %+v, errors: %+v", a, got.Errors)
	}
	lines, err := csv.NewReader(strings.NewReader(c.run("metrics", "-format", "csv"))).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(lines) != 7 {
		t.Errorf("%d csv lines, want a header and 6 attempts", len(lines))
	}
}

func TestMigratesOlderDatabase(t *testing.T) {
	c := newCampaign(t, 2)
	// back to the schema without metrics
	_, err := c.pool.Exec(context.Background(), `
		DROP TABLE delivery_attempts;
		ALTER TABLE deliveries DROP COLUMN created_at, DROP COLUMN finished_at, DROP COLUMN campaign_id;
		DROP TABLE campaigns;
		CREATE UNIQUE INDEX deliveries_recipient_key ON deliveries (lower(recipient));`)
	if err != nil {
		t.Fatal(err)
	}

	var got summary
	if err := json.Unmarshal([]byte(c.run("metrics")), &got); err != nil {
		t.Fatal(err)
	}
	if got.Deliveries.Pending != 2 || got.Attempts.Total != 0 || got.Attempts.AverageMS != nil {
		t.Errorf("summary after the migration: %+v", got)
	}
}

func TestImportTwice(t *testing.T) {
	c := newCampaign(t, 3)
	file := filepath.Join(t.TempDir(), "again.csv")
	content := "USER000@example.com\nnew@example.com\nnew@example.com\n"
	if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	out := c.run("import", file)

	if !strings.Contains(out, "imported 1 recipients, 2 already there") {
		t.Errorf("output: %s", out)
	}
	if pending := c.count("pending"); pending != 4 {
		t.Errorf("%d pending, want 4", pending)
	}
}
