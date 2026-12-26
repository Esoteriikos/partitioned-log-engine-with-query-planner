// Package clf turns web server access logs in the Common Log Format into the
// JSON lines the engine takes.
//
//	host ident user [day/mon/year:hh:mm:ss zone] "request" status bytes
package clf

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// Options controls conversion.
type Options struct {
	WithHost bool // include the client's address, which identifies people
}

// ErrFormat marks a line that is not in the Common Log Format.
var ErrFormat = errors.New("not in Common Log Format")

type record struct {
	TS       string `json:"ts"`
	Host     string `json:"host,omitempty"`
	Section  string `json:"section"`
	Method   string `json:"method,omitempty"`
	Path     string `json:"path"`
	Protocol string `json:"protocol,omitempty"`
	Status   int    `json:"status"`
	Bytes    *int64 `json:"bytes"` // null where the server logged "-"
}

// Convert returns one log line as JSON. Section is the first directory of
// the path, or "root"; it is the natural partition key for a site.
func Convert(line string, o Options) ([]byte, error) {
	line = strings.TrimRight(line, "\r\n")
	host, rest, ok := strings.Cut(line, " ")
	if !ok {
		return nil, ErrFormat
	}
	_, rest, ok = strings.Cut(rest, "[")
	if !ok {
		return nil, ErrFormat
	}
	stamp, rest, ok := strings.Cut(rest, "] \"")
	if !ok {
		return nil, ErrFormat
	}
	ts, err := time.Parse("02/Jan/2006:15:04:05 -0700", stamp)
	if err != nil {
		return nil, ErrFormat
	}
	// the request may itself contain quotes, so split at the last one
	q := strings.LastIndex(rest, "\" ")
	if q < 0 {
		return nil, ErrFormat
	}
	request, tail := rest[:q], strings.Fields(rest[q+2:])
	if len(tail) < 2 {
		return nil, ErrFormat
	}
	r := record{TS: ts.UTC().Format(time.RFC3339)}
	if r.Status, err = strconv.Atoi(tail[0]); err != nil {
		return nil, ErrFormat
	}
	if tail[1] != "-" {
		n, err := strconv.ParseInt(tail[1], 10, 64)
		if err != nil {
			return nil, ErrFormat
		}
		r.Bytes = &n
	}
	if o.WithHost {
		r.Host = host
	}
	if !utf8.ValidString(request) {
		// these logs predate UTF-8; read the bytes as Latin-1
		b := make([]rune, 0, len(request))
		for i := 0; i < len(request); i++ {
			b = append(b, rune(request[i]))
		}
		request = string(b)
	}
	// METHOD path PROTOCOL, where early clients leave out the protocol and
	// some paths contain spaces
	r.Path = request
	if m, p, ok := strings.Cut(request, " "); ok && m == strings.ToUpper(m) {
		r.Method, r.Path = m, p
		if i := strings.LastIndex(p, " HTTP/"); i >= 0 {
			r.Path, r.Protocol = p[:i], strings.TrimSpace(p[i+1:])
		}
	}
	r.Section = section(r.Path)
	return json.Marshal(r)
}

func section(path string) string {
	parts := strings.SplitN(path, "/", 3)
	if len(parts) == 3 && parts[0] == "" && parts[1] != "" {
		return parts[1]
	}
	return "root"
}
