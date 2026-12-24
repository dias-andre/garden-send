package main

import (
	"context"
	"errors"
	"fmt"
	"mime"
	"mime/quotedprintable"
	"net"
	"net/mail"
	"net/smtp"
	"strings"
	"time"
)

// composeService is the Mailpit service name in docker-compose.yml.
const composeService = "mailpit"

// localAddress resolves the SMTP server and returns the address to dial. This
// tool must never send real e-mail, so it only accepts loopback addresses, or
// the compose service when it resolves to a private address.
func localAddress(ctx context.Context, address string) (string, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return "", fmt.Errorf("smtp address %q: %w", address, err)
	}
	ips, err := net.DefaultResolver.LookupIP(ctx, "ip", host)
	if err != nil {
		return "", fmt.Errorf("smtp host %q: %w", host, err)
	}
	for _, ip := range ips {
		if !ip.IsLoopback() && !(host == composeService && ip.IsPrivate()) {
			return "", fmt.Errorf("refusing smtp server %q (%s): only local fake servers are allowed", address, ip)
		}
	}
	if len(ips) == 0 {
		return "", errors.New("smtp host has no address")
	}
	// dial the address which was checked, not the name
	return net.JoinHostPort(ips[0].String(), port), nil
}

type message struct {
	from    *mail.Address
	subject string
	body    string
}

// render builds the e-mail of a delivery. The Message-ID depends only on the
// delivery, so a repeated send can be recognized as the same message.
func (m message) render(id int64, recipient string) ([]byte, error) {
	var b strings.Builder
	header := func(name, value string) { fmt.Fprintf(&b, "%s: %s\r\n", name, value) }

	header("From", m.from.String())
	header("To", (&mail.Address{Address: recipient}).String())
	header("Subject", mime.QEncoding.Encode("utf-8", m.subject))
	header("Date", time.Now().Format(time.RFC1123Z))
	header("Message-ID", fmt.Sprintf("<delivery-%d@garden-send>", id))
	header("X-Delivery-ID", fmt.Sprint(id))
	header("MIME-Version", "1.0")
	header("Content-Type", "text/plain; charset=utf-8")
	header("Content-Transfer-Encoding", "quoted-printable")
	b.WriteString("\r\n")

	body := quotedprintable.NewWriter(&b)
	if _, err := body.Write([]byte(m.body)); err != nil {
		return nil, err
	}
	if err := body.Close(); err != nil {
		return nil, err
	}
	return []byte(b.String()), nil
}

// sendMail delivers one message, giving up when ctx is done. It returns nil once
// the server has accepted the message.
func sendMail(ctx context.Context, address, from, recipient string, data []byte) error {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", address)
	if err != nil {
		return err
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return err
		}
	}

	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	client, err := smtp.NewClient(conn, host)
	if err != nil {
		return err
	}
	if err := client.Mail(from); err != nil {
		return err
	}
	if err := client.Rcpt(recipient); err != nil {
		return err
	}
	w, err := client.Data()
	if err != nil {
		return err
	}
	if _, err := w.Write(data); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	// the message is accepted: a failing QUIT must not send it again
	_ = client.Quit()
	return nil
}
