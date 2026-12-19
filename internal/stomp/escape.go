package stomp

import (
	"fmt"
	"strings"
)

func escapeHeader(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case ':':
			b.WriteString(`\c`)
		case '\\':
			b.WriteString(`\\`)
		case '\r':
			b.WriteString(`\r`)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteByte(c)
		}
	}

	return b.String()
}

func unescapeHeader(s string) (string, error) {
	if !strings.ContainsAny(s, "\\:\r\n") {
		return s, nil
	}

	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c != '\\' {
			b.WriteByte(c)
			continue
		}

		i++
		if i == len(s) {
			return "", fmt.Errorf("stomp: illegal escape in header value %q", s)
		}

		switch s[i] {
		case '\\':
			b.WriteByte('\\')
		case 'n':
			b.WriteByte('\n')
		case 'c':
			b.WriteByte(':')
		case 'r':
			b.WriteByte('\r')
		default:
			return "", fmt.Errorf("stomp: illegal escape \\%c in header value %q", s[i], s)
		}
	}

	return b.String(), nil
}
