package main

import (
	"bufio"
	"net"
	"net/textproto"
	"strings"
	"sync"
	"testing"
)

// fakeSMTP is a local server which counts the messages it accepts per recipient.
type fakeSMTP struct {
	// reject, if set before the first connection, refuses a recipient.
	reject func(recipient string, attempt int) bool
	// beforeReply, if set, runs after a message is accepted and before the client
	// is told. Delaying here widens the window in which a killed sender has sent
	// a message but not recorded it.
	beforeReply func()

	address string

	mu       sync.Mutex
	attempts map[string]int
	received map[string]int
	total    int
}

func startFakeSMTP(t *testing.T, configure func(*fakeSMTP)) *fakeSMTP {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })

	s := &fakeSMTP{address: listener.Addr().String(), attempts: map[string]int{}, received: map[string]int{}}
	if configure != nil {
		configure(s)
	}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go s.serve(conn)
		}
	}()
	return s
}

func (s *fakeSMTP) serve(conn net.Conn) {
	defer conn.Close()
	r := textproto.NewReader(bufio.NewReader(conn))
	w := textproto.NewWriter(bufio.NewWriter(conn))
	w.PrintfLine("220 fake")

	var recipient string
	for {
		line, err := r.ReadLine()
		if err != nil {
			return
		}
		switch command := strings.ToUpper(line); {
		case strings.HasPrefix(command, "RCPT TO:"):
			recipient = line[strings.Index(line, "<")+1 : strings.LastIndex(line, ">")]
			s.mu.Lock()
			s.attempts[recipient]++
			attempt := s.attempts[recipient]
			s.mu.Unlock()
			if s.reject != nil && s.reject(recipient, attempt) {
				w.PrintfLine("550 rejected")
				continue
			}
			w.PrintfLine("250 ok")
		case command == "DATA":
			w.PrintfLine("354 go on")
			// an incomplete message, as from a killed sender, is not accepted
			if _, err := r.ReadDotBytes(); err != nil {
				return
			}
			s.mu.Lock()
			s.received[recipient]++
			s.total++
			s.mu.Unlock()
			if s.beforeReply != nil {
				s.beforeReply()
			}
			w.PrintfLine("250 ok")
		case command == "QUIT":
			w.PrintfLine("221 bye")
			return
		default:
			w.PrintfLine("250 ok")
		}
	}
}

func (s *fakeSMTP) accepted() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.total
}

func (s *fakeSMTP) count(recipient string) (attempts, received int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts[recipient], s.received[recipient]
}
