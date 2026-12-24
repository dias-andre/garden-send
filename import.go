package main

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"net/mail"
	"slices"
	"strings"
)

// readRecipients reads e-mail addresses from a CSV file. They are taken from the
// column named "email" if the first row is a header, or from the first column.
// An invalid address fails the whole file.
func readRecipients(r io.Reader) ([]string, error) {
	reader := csv.NewReader(r)
	reader.FieldsPerRecord = -1
	reader.TrimLeadingSpace = true

	var recipients []string
	column := 0
	for first := true; ; first = false {
		record, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return recipients, nil
		}
		if err != nil {
			return nil, fmt.Errorf("read csv: %w", err)
		}
		if first {
			// spreadsheets often prefix the file with a byte order mark
			record[0] = strings.TrimPrefix(record[0], "\ufeff")
			header := slices.IndexFunc(record, func(s string) bool {
				return strings.EqualFold(strings.TrimSpace(s), "email")
			})
			if header >= 0 {
				column = header
				continue
			}
		}

		line, _ := reader.FieldPos(0)
		if column >= len(record) {
			return nil, fmt.Errorf("line %d: missing email column", line)
		}
		value := strings.TrimSpace(record[column])
		address, err := mail.ParseAddress(value)
		if err != nil {
			return nil, fmt.Errorf("line %d: invalid address %q: %w", line, value, err)
		}
		recipients = append(recipients, address.Address)
	}
}
