package main

import (
	"io"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"
)

func freeAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// startServe runs serve and waits until it answers.
func (c *testCampaign) startServe(smtp *fakeSMTP, address string, extra ...string) *process {
	c.t.Helper()
	p := c.start(append([]string{"serve", "-smtp", smtp.address, "-listen", address, "-backoff", "10ms"}, extra...)...)
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		response, err := http.Get("http://" + address + "/metrics")
		if err == nil {
			response.Body.Close()
			return p
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("serve did not start: %v", err)
		}
	}
}

func stopServe(t *testing.T, p *process) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := p.cmd.Wait(); err != nil {
		t.Fatalf("serve: %v\n%s", err, &p.output)
	}
}

func request(t *testing.T, method, url string) (int, string) {
	t.Helper()
	r, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, string(body)
}

func (c *testCampaign) waitCount(status string, want int) {
	c.t.Helper()
	for deadline := time.Now().Add(30 * time.Second); c.count(status) != want; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			c.t.Fatalf("%d %s, want %d", c.count(status), status, want)
		}
	}
}

func TestServeSendsTriggeredCampaigns(t *testing.T) {
	// the two imported recipients belong to send, not to serve
	c := newCampaign(t, 2)
	smtp := startFakeSMTP(t, nil)
	address := freeAddress(t)
	p := c.startServe(smtp, address, "-rate", "1000", "-retries", "1")

	for _, query := range []string{"size=60", "size=40", "size=5&fail=1"} {
		if status, body := request(t, "POST", "http://"+address+"/campaigns?"+query); status != http.StatusAccepted {
			t.Fatalf("%s: %d %s", query, status, body)
		}
	}
	for _, query := range []string{"size=0", "size=x", "fail=2", "fail=NaN"} {
		if status, _ := request(t, "POST", "http://"+address+"/campaigns?"+query); status != http.StatusBadRequest {
			t.Errorf("%s: status %d", query, status)
		}
	}
	c.waitCount("sent", 100)
	c.waitCount("failed", 5)

	// the gauge drops right after the commit
	time.Sleep(200 * time.Millisecond)
	_, metrics := request(t, "GET", "http://"+address+"/metrics")
	for _, line := range []string{
		`garden_send_deliveries_total{status="sent"} 100`,
		`garden_send_deliveries_total{status="failed"} 5`,
		`garden_send_attempts_total{result="failed"} 10`,
		"garden_send_retries_total 5",
		"garden_send_queue_items 0",
		"go_memstats_heap_inuse_bytes",
	} {
		if !strings.Contains(metrics, line) {
			t.Errorf("metrics lack %q", line)
		}
	}
	stopServe(t, p)

	if accepted := smtp.accepted(); accepted != 100 {
		t.Errorf("%d messages accepted, want 100", accepted)
	}
	if pending := c.count("pending"); pending != 2 {
		t.Errorf("%d pending, want the 2 imported ones", pending)
	}
}

func TestServeResumesAndSendIgnoresItsCampaigns(t *testing.T) {
	c := newCampaign(t, 2)
	smtp := startFakeSMTP(t, slowReply)
	address := freeAddress(t)
	first := c.startServe(smtp, address, "-workers", "4")
	request(t, "POST", "http://"+address+"/campaigns?size=100")
	waitAccepted(t, smtp, 20)
	stopServe(t, first)
	if c.count("pending") <= 2 {
		t.Fatal("the campaign ended before the stop")
	}

	c.run(sendArgs(smtp)...)
	accepted := smtp.accepted()
	if c.count("pending") == 0 {
		t.Fatal("send took the deliveries of serve")
	}

	second := c.startServe(smtp, address, "-workers", "4")
	c.waitCount("pending", 0)
	stopServe(t, second)
	if total := smtp.accepted(); total != 102 || accepted >= total {
		t.Errorf("%d messages accepted, want 102", total)
	}
}
