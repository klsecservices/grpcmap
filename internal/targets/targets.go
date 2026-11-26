package targets

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
)

// Target is a normalized network endpoint.
type Target struct {
	Raw        string `json:"target"`
	Host       string `json:"host"`
	Port       int    `json:"port"`
	ParseError string `json:"-"`
}

// Options are the target-related flags shared by every scanner module.
type Options struct {
	Values []string
	Files  []string
	Port   int
}

// RawOptions are the shared input flags for targets that must retain their
// complete spelling, such as URLs.
type RawOptions struct {
	Values []string
	Files  []string
}

// Resolve expands positional values, repeated target flags, files, comma
// separated input, and "-" (stdin) into normalized endpoints. Hostnames without
// an explicit port receive opts.Port.
func Resolve(args []string, opts Options, stdin io.Reader) ([]Target, error) {
	if opts.Port < 1 || opts.Port > 65535 {
		return nil, fmt.Errorf("port must be between 1 and 65535")
	}

	values, err := ResolveRaw(args, RawOptions{Values: opts.Values, Files: opts.Files}, stdin)
	if err != nil {
		return nil, err
	}
	resolved := make([]Target, 0, len(values))
	for _, raw := range values {
		resolved = append(resolved, parseOrError(raw, opts.Port))
	}
	return resolved, nil
}

// ResolveRaw expands positional values, repeated target flags, files,
// comma-separated input, and "-" (stdin) without interpreting the values as
// host:port endpoints.
func ResolveRaw(args []string, opts RawOptions, stdin io.Reader) ([]string, error) {
	values := append([]string{}, opts.Values...)
	values = append(values, args...)
	for _, path := range opts.Files {
		lines, err := readPath(path, stdin)
		if err != nil {
			return nil, err
		}
		values = append(values, lines...)
	}

	var resolved []string
	stdinRead := false
	for _, value := range values {
		for _, raw := range splitValue(value) {
			if raw == "-" {
				if stdinRead {
					continue
				}
				lines, err := readLines(stdin)
				if err != nil {
					return nil, fmt.Errorf("read stdin: %w", err)
				}
				stdinRead = true
				resolved = append(resolved, lines...)
				continue
			}

			if info, err := os.Stat(raw); err == nil && !info.IsDir() {
				lines, err := readPath(raw, stdin)
				if err != nil {
					return nil, err
				}
				resolved = append(resolved, lines...)
				continue
			}

			resolved = append(resolved, raw)
		}
	}

	if len(resolved) == 0 {
		return nil, errors.New("no targets provided; pass targets as arguments, with -t, with -i, or via stdin using '-'")
	}
	return resolved, nil
}

func readPath(path string, stdin io.Reader) ([]string, error) {
	if path == "-" {
		lines, err := readLines(stdin)
		if err != nil {
			return nil, fmt.Errorf("read stdin: %w", err)
		}
		return lines, nil
	}

	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open targets file %q: %w", path, err)
	}
	lines, readErr := readLines(file)
	closeErr := file.Close()
	if readErr != nil {
		return nil, fmt.Errorf("read targets file %q: %w", path, readErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("close targets file %q: %w", path, closeErr)
	}
	return lines, nil
}

func parseOrError(raw string, defaultPort int) Target {
	target, err := Parse(raw, defaultPort)
	if err == nil {
		return target
	}
	return Target{Raw: strings.TrimSpace(raw), ParseError: err.Error()}
}

// Parse accepts host, host:port, bracketed IPv6, and bare IPv6.
func Parse(raw string, defaultPort int) (Target, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return Target{}, errors.New("target cannot be empty")
	}

	host, port, err := splitHostPort(raw, defaultPort)
	if err != nil {
		return Target{}, fmt.Errorf("invalid target %q: %w", raw, err)
	}
	if host == "" {
		return Target{}, fmt.Errorf("invalid target %q: host cannot be empty", raw)
	}
	if port < 1 || port > 65535 {
		return Target{}, fmt.Errorf("invalid target %q: port must be between 1 and 65535", raw)
	}

	return Target{
		Raw:  net.JoinHostPort(host, strconv.Itoa(port)),
		Host: host,
		Port: port,
	}, nil
}

func splitHostPort(raw string, defaultPort int) (string, int, error) {
	if host, portText, err := net.SplitHostPort(raw); err == nil {
		port, err := strconv.Atoi(strings.TrimSpace(portText))
		return strings.TrimSpace(host), port, err
	}

	if strings.HasPrefix(raw, "[") && strings.HasSuffix(raw, "]") {
		return strings.TrimSpace(raw[1 : len(raw)-1]), defaultPort, nil
	}

	if strings.Count(raw, ":") == 1 {
		host, portText, _ := strings.Cut(raw, ":")
		port, err := strconv.Atoi(strings.TrimSpace(portText))
		if err != nil {
			return "", 0, fmt.Errorf("invalid port %q", strings.TrimSpace(portText))
		}
		return strings.TrimSpace(host), port, nil
	}

	// A string with multiple colons and no brackets is a bare IPv6 address.
	if strings.Count(raw, ":") > 1 {
		if ip := net.ParseIP(raw); ip == nil {
			return "", 0, errors.New("ambiguous address; bracket IPv6 when specifying a port")
		}
		return raw, defaultPort, nil
	}

	return raw, defaultPort, nil
}

func splitValue(value string) []string {
	var values []string
	for _, field := range strings.FieldsFunc(value, func(r rune) bool {
		return r == ',' || r == '\n' || r == '\r'
	}) {
		if field = strings.TrimSpace(field); field != "" {
			values = append(values, field)
		}
	}
	return values
}

func readLines(reader io.Reader) ([]string, error) {
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	var lines []string
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		lines = append(lines, splitValue(line)...)
	}
	return lines, scanner.Err()
}
