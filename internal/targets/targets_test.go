package targets

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseWithAndWithoutPorts(t *testing.T) {
	tests := []struct {
		raw      string
		port     int
		wantRaw  string
		wantHost string
		wantPort int
	}{
		{raw: "example.com", port: 2181, wantRaw: "example.com:2181", wantHost: "example.com", wantPort: 2181},
		{raw: "example.com:2281", port: 2181, wantRaw: "example.com:2281", wantHost: "example.com", wantPort: 2281},
		{raw: "[::1]:2181", port: 9999, wantRaw: "[::1]:2181", wantHost: "::1", wantPort: 2181},
		{raw: "::1", port: 2181, wantRaw: "[::1]:2181", wantHost: "::1", wantPort: 2181},
	}
	for _, test := range tests {
		t.Run(test.raw, func(t *testing.T) {
			got, err := Parse(test.raw, test.port)
			if err != nil {
				t.Fatal(err)
			}
			if got.Raw != test.wantRaw || got.Host != test.wantHost || got.Port != test.wantPort {
				t.Fatalf("Parse() = %#v", got)
			}
		})
	}
}

func TestResolveFileAndStdin(t *testing.T) {
	file := filepath.Join(t.TempDir(), "targets.txt")
	if err := os.WriteFile(file, []byte("# comment\none\ntwo:2281\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := Resolve(
		[]string{"-"},
		Options{Files: []string{file}, Port: 2181},
		strings.NewReader("three\n"),
	)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"three:2181", "one:2181", "two:2281"}
	if len(got) != len(want) {
		t.Fatalf("Resolve() = %#v, want %v", got, want)
	}
	for index := range want {
		if got[index].Raw != want[index] {
			t.Fatalf("Resolve()[%d] = %q, want %q", index, got[index].Raw, want[index])
		}
	}
}

func TestResolveRejectsMissingTargets(t *testing.T) {
	if _, err := Resolve(nil, Options{Port: 2181}, strings.NewReader("")); err == nil {
		t.Fatal("Resolve() error = nil")
	}
}

func TestResolveRawPreservesURLs(t *testing.T) {
	got, err := ResolveRaw(
		[]string{"https://metrics.example:9443/metrics", "-"},
		RawOptions{},
		strings.NewReader("http://other.example/metrics\n"),
	)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"https://metrics.example:9443/metrics", "http://other.example/metrics"}
	if len(got) != len(want) {
		t.Fatalf("ResolveRaw() = %#v, want %v", got, want)
	}
	for index := range want {
		if got[index] != want[index] {
			t.Fatalf("ResolveRaw()[%d] = %q, want %q", index, got[index], want[index])
		}
	}
}

func TestResolveRetainsInvalidTargets(t *testing.T) {
	got, err := Resolve(
		[]string{"valid.example", "invalid.example:not-a-port", "another.example:2281"},
		Options{Port: 2181},
		strings.NewReader(""),
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("Resolve() returned %d targets, want 3", len(got))
	}
	if got[0].ParseError != "" || got[2].ParseError != "" {
		t.Fatalf("valid targets contain parse errors: %#v", got)
	}
	if got[1].Raw != "invalid.example:not-a-port" || got[1].ParseError == "" {
		t.Fatalf("invalid target = %#v", got[1])
	}
}
