package runner

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"
)

// BindFlags installs execution flags shared by scanner modules.
func BindFlags(flags *pflag.FlagSet, opts *Options, defaultTimeout time.Duration) {
	opts.Concurrency = 10
	opts.Timeout = defaultTimeout
	flags.IntVarP(&opts.Concurrency, "concurrency", "c", 10, "Maximum concurrent target scans")
	allowZero := defaultTimeout == 0
	help := "Per-target timeout. Bare numbers are seconds (for example 5, 5s, or 1m)"
	if allowZero {
		help += ". Use 0 for no target deadline"
	}
	flags.Var(&durationValue{value: &opts.Timeout, allowZero: allowZero}, "timeout", help)
}

type durationValue struct {
	value     *time.Duration
	allowZero bool
}

func (d *durationValue) String() string {
	if d == nil || d.value == nil {
		return ""
	}
	return d.value.String()
}

func (d *durationValue) Set(raw string) error {
	raw = strings.TrimSpace(raw)
	if _, err := strconv.Atoi(raw); err == nil {
		raw += "s"
	}

	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return err
	}
	if d.allowZero && parsed < 0 {
		return fmt.Errorf("timeout must be at least 0")
	}
	if !d.allowZero && parsed <= 0 {
		return fmt.Errorf("timeout must be greater than 0")
	}
	*d.value = parsed
	return nil
}

func (d *durationValue) Type() string { return "duration" }
