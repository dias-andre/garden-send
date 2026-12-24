package main

import (
	"context"
	"slices"
	"strings"
	"testing"
)

func TestReadRecipients(t *testing.T) {
	got, err := readRecipients(strings.NewReader("\ufeffname,Email\nAlice, alice@example.com\nBob,Bob <bob@example.com>\n"))
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"alice@example.com", "bob@example.com"}; !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}

	got, err = readRecipients(strings.NewReader("carol@example.com\n"))
	if err != nil || !slices.Equal(got, []string{"carol@example.com"}) {
		t.Errorf("without header: %v, %v", got, err)
	}

	for _, invalid := range []string{"email\nnot-an-address\n", "name,email\nAlice\n"} {
		if _, err := readRecipients(strings.NewReader(invalid)); err == nil {
			t.Errorf("%q: want an error", invalid)
		}
	}
}

func TestOnlyLocalSMTP(t *testing.T) {
	ctx := context.Background()
	for _, address := range []string{"127.0.0.1:1025", "[::1]:1025"} {
		if _, err := localAddress(ctx, address); err != nil {
			t.Errorf("%s: %v", address, err)
		}
	}
	// documentation and private addresses: nothing is contacted
	for _, address := range []string{"192.0.2.1:25", "10.0.0.1:25", "0.0.0.0:25"} {
		if _, err := localAddress(ctx, address); err == nil {
			t.Errorf("%s: want a refusal", address)
		}
	}
}
