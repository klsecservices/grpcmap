package runner

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/spf13/pflag"
)

func TestBindFlagsAcceptsZeroOnlyWithNoDeadlineDefault(t *testing.T) {
	for _, test := range []struct {
		name           string
		defaultTimeout time.Duration
		value          string
		want           time.Duration
		wantErr        bool
	}{
		{name: "zero", value: "0"},
		{name: "zero duration", value: "0s"},
		{name: "positive override", value: "15", want: 15 * time.Second},
		{name: "negative", value: "-1s", wantErr: true},
		{name: "zero with positive default", defaultTimeout: time.Second, value: "0", wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
			var opts Options
			BindFlags(flags, &opts, test.defaultTimeout)
			err := flags.Parse([]string{"--timeout", test.value})
			if (err != nil) != test.wantErr {
				t.Fatalf("parse timeout %q error = %v, want error %t", test.value, err, test.wantErr)
			}
			if err == nil && opts.Timeout != test.want {
				t.Fatalf("timeout = %v, want %v", opts.Timeout, test.want)
			}
		})
	}
}

func TestStreamWithZeroTimeoutUsesOnlyParentDeadline(t *testing.T) {
	parentWithDeadline, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for _, parent := range []context.Context{context.Background(), parentWithDeadline} {
		err := Stream(parent, []int{0}, Options{Concurrency: 1}, func(ctx context.Context, _ int) context.Context {
			return ctx
		}, func(ctx context.Context) error {
			deadline, hasDeadline := ctx.Deadline()
			want, wantDeadline := parent.Deadline()
			if hasDeadline != wantDeadline || !deadline.Equal(want) {
				t.Fatalf("scan deadline = (%v, %t), want (%v, %t)", deadline, hasDeadline, want, wantDeadline)
			}
			if ctx.Err() != context.Canceled {
				t.Fatalf("scan context after scan returned: %v", ctx.Err())
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestStreamWithZeroTimeoutPropagatesParentCancellation(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	observed := make(chan error, 1)
	_ = Stream(parent, []int{0}, Options{Concurrency: 1}, func(ctx context.Context, _ int) int {
		cancel()
		observed <- ctx.Err()
		return 0
	}, func(int) error { return nil })
	if got := <-observed; got != context.Canceled {
		t.Fatalf("scan context after cancel = %v, want %v", got, context.Canceled)
	}
}

func TestRunPreservesInputOrder(t *testing.T) {
	var got []int
	err := Stream(context.Background(), []int{3, 2, 1}, Options{
		Concurrency: 3,
		Timeout:     time.Second,
	}, func(ctx context.Context, value int) int {
		time.Sleep(time.Duration(value) * time.Millisecond)
		return value * 2
	}, func(value int) error {
		got = append(got, value)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []int{6, 4, 2}
	for index := range want {
		if got[index] != want[index] {
			t.Fatalf("Run() = %v, want %v", got, want)
		}
	}
}

func TestRunRejectsInvalidOptions(t *testing.T) {
	err := Stream(
		context.Background(),
		[]int{1},
		Options{},
		func(context.Context, int) int { return 0 },
		func(int) error { return nil },
	)
	if err == nil {
		t.Fatal("Run() error = nil")
	}
}

func TestStreamBoundsWorkBehindSlowEarlyResult(t *testing.T) {
	started := make(chan int, 5)
	releaseFirst := make(chan struct{})
	done := make(chan error, 1)
	var (
		mu      sync.Mutex
		emitted []int
	)

	go func() {
		done <- Stream(
			context.Background(),
			[]int{0, 1, 2, 3, 4},
			Options{Concurrency: 2, Timeout: time.Second},
			func(ctx context.Context, value int) int {
				started <- value
				if value == 0 {
					select {
					case <-releaseFirst:
					case <-ctx.Done():
					}
				}
				return value
			},
			func(value int) error {
				mu.Lock()
				emitted = append(emitted, value)
				mu.Unlock()
				return nil
			},
		)
	}()

	seen := map[int]bool{}
	for range 2 {
		seen[<-started] = true
	}
	if !seen[0] || !seen[1] {
		t.Fatalf("initial window = %v, want items 0 and 1", seen)
	}
	select {
	case value := <-started:
		t.Fatalf("item %d started before the first ordered result was released", value)
	case <-time.After(20 * time.Millisecond):
	}

	close(releaseFirst)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	for index, value := range emitted {
		if value != index {
			t.Fatalf("emitted = %v, want input order", emitted)
		}
	}
}
