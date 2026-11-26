package grpcmap

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Veids/grpcmap/internal/runner"
	"github.com/Veids/grpcmap/internal/targets"
	"github.com/Veids/grpcmap/internal/terminal"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/metadata"
	reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1alpha"
	"google.golang.org/grpc/status"
)

type options struct {
	targets          targets.Options
	runner           runner.Options
	methods          []string
	probeFile        string
	noReflection     bool
	noProbePreflight bool
	probeConcurrency int
	rpcTimeout       time.Duration
	maxTimeouts      int
	targetRate       int
	globalRate       int
	json             bool
	verbose          int
}

type methodOptions struct {
	paths       []string
	noPreflight bool
	concurrency int
}

type result struct {
	Target           string        `json:"target"`
	Scheme           string        `json:"scheme,omitempty"`
	GRPC             bool          `json:"grpc"`
	Reflection       bool          `json:"reflection"`
	TLS              *tlsCertInfo  `json:"tls,omitempty"`
	Services         []string      `json:"services"`
	Methods          []methodProbe `json:"method_probes,omitempty"`
	Error            string        `json:"error,omitempty"`
	TimedOutAttempts int           `json:"timed_out_attempts,omitempty"`
	StopReason       string        `json:"stop_reason,omitempty"`

	invalid           bool
	reflectionSkipped bool
	timeoutLimit      int
}

type grpcProbeResult struct {
	Services   []string
	Methods    []methodProbe
	TLS        *tlsCertInfo
	GRPC       bool
	Reflection bool
	Err        error
}

// rpcBudget belongs to one target. Probes may run concurrently, so it is safe
// for concurrent use.
type rpcBudget struct {
	perRPC         time.Duration
	limit          int
	targetInterval time.Duration
	targetNext     time.Time
	globalPacer    *rpcPacer
	pace           sync.Mutex

	timeouts    atomic.Int64 // Timed-out RPCs
	charged     atomic.Int64 // Timed-out RPCs counted toward limit
	deadlineCut atomic.Bool  // The target deadline has already ended RPCs early
}

func (budget *rpcBudget) reached() bool {
	return budget.limit > 0 && budget.charged.Load() >= int64(budget.limit)
}

// record counts a timed-out RPC. RPCs cut short by the target deadline all end
// together, so they count once toward the limit, as they do when probes run
// one at a time.
func (budget *rpcBudget) record(ctx context.Context, err error) {
	if !isTimeout(err) {
		return
	}
	budget.timeouts.Add(1)
	if ctx.Err() == nil || budget.deadlineCut.CompareAndSwap(false, true) {
		budget.charged.Add(1)
	}
}

// wait blocks until the next RPC may start. One caller paces at a time, so
// concurrent probes cannot start closer together than the target interval.
func (budget *rpcBudget) wait(ctx context.Context) error {
	budget.pace.Lock()
	defer budget.pace.Unlock()
	if err := waitUntil(ctx, budget.targetNext); err != nil {
		return err
	}
	if budget.globalPacer != nil {
		if err := budget.globalPacer.wait(ctx); err != nil {
			return err
		}
	}
	if budget.targetInterval > 0 {
		budget.targetNext = time.Now().Add(budget.targetInterval)
	}
	return nil
}

type tlsCertInfo struct {
	Subject  string   `json:"subject,omitempty"`
	Issuer   string   `json:"issuer,omitempty"`
	DNSNames []string `json:"dns_names,omitempty"`
}

type certCapture struct {
	mu   sync.Mutex
	info tlsCertInfo
	set  bool
}

type methodProbe struct {
	Method string `json:"method"`
	Status string `json:"status"`
	Code   string `json:"code,omitempty"`
	Detail string `json:"detail,omitempty"`

	// No gRPC server replied: an HTTP front end or the connection did.
	noAnswer bool
}

const (
	methodSupported    = "supported"
	methodAbsent       = "absent"
	methodInconclusive = "inconclusive"

	preflightMethod = "/com.dont.exist.service/NonExistentMethod"

	stopTimeoutLimit   = "timeout_limit"
	stopTargetDeadline = "target_deadline"
)

// NewCommand returns the independently testable gRPC scanner module.
func NewCommand() *cobra.Command {
	opts := options{}
	command := &cobra.Command{
		Use:           "grpcmap [targets...]",
		Short:         "Discover gRPC services and probe methods",
		Args:          cobra.ArbitraryArgs,
		SilenceErrors: true,
		SilenceUsage:  true,
		RunE: func(command *cobra.Command, args []string) error {
			return run(command, args, opts)
		},
	}

	targets.BindFlags(command.Flags(), &opts.targets, 50051)
	runner.BindFlags(command.Flags(), &opts.runner, 0)
	command.Flags().StringSliceVar(&opts.methods, "probe", nil, "Method path(s) to probe when reflection is unavailable or skipped")
	command.Flags().StringVar(&opts.probeFile, "probe-file", "", "Read method paths from a file, one per line")
	command.Flags().BoolVar(&opts.noReflection, "no-reflection", false, "Skip server reflection and run method probes (requires --probe or --probe-file)")
	command.Flags().BoolVar(&opts.noProbePreflight, "no-probe-preflight", false, "Skip the missing-method control before method probes")
	command.Flags().IntVar(&opts.probeConcurrency, "probe-concurrency", 1, "Concurrent method probes per target (1 runs them one at a time)")
	command.Flags().DurationVar(&opts.rpcTimeout, "rpc-timeout", time.Second, "Timeout per reflection or method RPC (for example 500ms or 2s)")
	command.Flags().IntVar(&opts.maxTimeouts, "max-timeouts", 5, "Stop a target after this many timed-out RPCs across TLS and plaintext (0 disables)")
	command.Flags().IntVar(&opts.targetRate, "target-rate", 0, "Maximum RPC starts per second per target (0 disables)")
	command.Flags().IntVar(&opts.globalRate, "global-rate", 0, "Maximum RPC starts per second across all targets (0 disables)")
	command.Flags().BoolVarP(&opts.json, "json", "j", false, "Emit one JSON object per target")
	command.Flags().CountVarP(&opts.verbose, "verbose", "v", "Include non-gRPC targets and inconclusive probes except Unimplemented and Unavailable, with a note on what is hidden; repeat (-vv) to also keep Unavailable probes and tally every probe outcome")
	command.Example = strings.TrimSpace(`
  grpcmap api.internal:50051
  grpcmap -i targets.txt --concurrency 50 --timeout 3 --json
  grpcmap api.internal:50051 --no-reflection --probe grpc.health.v1.Health/Check
  grpcmap api.internal:50051 --no-reflection --probe-file probes.txt
  printf '%s\n' host1:50051 host2 | grpcmap - --probe grpc.health.v1.Health/Check`)
	return command
}

func run(command *cobra.Command, args []string, opts options) error {
	if opts.rpcTimeout <= 0 {
		return errors.New("--rpc-timeout must be greater than 0")
	}
	if opts.maxTimeouts < 0 {
		return errors.New("--max-timeouts must be at least 0")
	}
	if opts.targetRate < 0 {
		return errors.New("--target-rate must be at least 0")
	}
	if opts.globalRate < 0 {
		return errors.New("--global-rate must be at least 0")
	}
	methods := methodOptions{
		paths: normalizeMethods(opts.methods), noPreflight: opts.noProbePreflight, concurrency: opts.probeConcurrency,
	}
	if command.Flags().Changed("probe-file") {
		lines, err := readProbeFile(opts.probeFile)
		if err != nil {
			return err
		}
		methods.paths = append(methods.paths, normalizeMethods(lines)...)
	}
	if opts.noReflection && len(methods.paths) == 0 {
		return errors.New("--no-reflection requires at least one method path via --probe or --probe-file")
	}
	if opts.probeConcurrency < 1 {
		return errors.New("--probe-concurrency must be at least 1")
	}
	inputs, err := targets.Resolve(args, opts.targets, command.InOrStdin())
	if err != nil {
		return err
	}
	writer := command.OutOrStdout()
	encoder := json.NewEncoder(writer)
	var globalPacer *rpcPacer
	if opts.globalRate > 0 {
		globalPacer = &rpcPacer{interval: rpcInterval(opts.globalRate)}
	}
	targetInterval := rpcInterval(opts.targetRate)
	return runner.Stream(
		command.Context(),
		inputs,
		opts.runner,
		func(ctx context.Context, target targets.Target) result {
			if target.ParseError != "" {
				return result{
					Target: target.Raw, Services: []string{},
					Error: target.ParseError, invalid: true,
				}
			}
			return scanDual(ctx, target, methods, opts.noReflection, &rpcBudget{
				perRPC:         opts.rpcTimeout,
				limit:          opts.maxTimeouts,
				targetInterval: targetInterval,
				globalPacer:    globalPacer,
			})
		},
		func(item result) error {
			return writeResult(writer, encoder, item, opts.json, opts.verbose)
		},
	)
}

// writeResult reports one target. Verbose level 1 adds target misses and
// inconclusive probes; level 2 also keeps Unavailable probes and tallies every
// probed method. Whatever the level leaves out is accounted for by a note, so
// that a missing row is never a surprise.
func writeResult(writer io.Writer, encoder *json.Encoder, item result, jsonOutput bool, verbose int) error {
	if !item.GRPC && verbose == 0 && !item.invalid {
		return nil
	}
	var notes []string
	if !jsonOutput {
		if verbose >= 2 {
			if tally := probeTally(item.Methods); tally != "" {
				notes = append(notes, tally)
			}
		} else {
			notes = hiddenNotes(item.Methods, verbose)
		}
	}
	item.Methods = visibleMethods(item.Methods, verbose)
	if jsonOutput {
		return encoder.Encode(item)
	}
	stopNote := ""
	switch item.StopReason {
	case stopTimeoutLimit:
		stopNote = fmt.Sprintf(" (RPC timeout limit of %d reached)", item.timeoutLimit)
	case stopTargetDeadline:
		stopNote = " (target deadline reached)"
	}
	if !item.GRPC {
		_, err := fmt.Fprintln(writer, terminal.Paint(
			terminal.Red,
			fmt.Sprintf("[-] %s: %s%s", item.Target, item.Error, stopNote),
		))
		return err
	}
	heading := fmt.Sprintf("[+] %s (%s):", item.Target, item.Scheme)
	switch {
	case item.reflectionSkipped:
		heading += " gRPC available (server reflection skipped)"
	case !item.Reflection:
		heading += " gRPC available (server reflection not enabled)"
	}
	if _, err := fmt.Fprintln(writer, terminal.Paint(terminal.GreenBold, heading+stopNote)); err != nil {
		return err
	}
	printTLSInfo(writer, item.TLS)
	for _, note := range notes {
		if _, err := fmt.Fprintln(writer, terminal.Paint(terminal.Gray, "    "+note)); err != nil {
			return err
		}
	}
	for _, service := range item.Services {
		if _, err := fmt.Fprintln(writer, terminal.Paint(terminal.Gray, "    └── "+service)); err != nil {
			return err
		}
	}
	for _, probe := range item.Methods {
		label := probe.Code
		if label == "" {
			label = probe.Status
		} else if probe.Status != methodSupported {
			label = probe.Status + " [" + label + "]"
		}
		line := fmt.Sprintf("    └── %s → %s", probe.Method, label)
		if probe.Detail != "" {
			line += ": " + probe.Detail
		}
		style := terminal.Yellow
		if probe.Status == methodSupported {
			style = terminal.Green
		} else if probe.Status == methodAbsent {
			style = terminal.Red
		}
		if _, err := fmt.Fprintln(writer, terminal.Paint(style, line)); err != nil {
			return err
		}
	}
	return nil
}

func scanDual(ctx context.Context, target targets.Target, methods methodOptions, noReflection bool, budget *rpcBudget) result {
	var scanErrors []string
	item := result{Target: target.Raw, Services: []string{}}
	for _, useTLS := range []bool{true, false} {
		if ctx.Err() != nil || budget.reached() {
			break
		}
		scheme := "Plain"
		if useTLS {
			scheme = "TLS"
		}
		probe := probeGRPC(ctx, target, useTLS, methods, noReflection, budget)
		if probe.Reflection {
			item = result{
				Target: target.Raw, Scheme: scheme, GRPC: true, Reflection: true,
				TLS: probe.TLS, Services: probe.Services,
			}
			break
		}
		if probe.GRPC {
			item = result{
				Target: target.Raw, Scheme: scheme, GRPC: true,
				TLS: probe.TLS, Services: emptyStrings(probe.Services), Methods: probe.Methods,
				reflectionSkipped: noReflection,
			}
		}
		if probe.Err != nil {
			scanErrors = append(scanErrors, scheme+": "+formatScanError(probe.Err))
		}
	}
	item.TimedOutAttempts, item.timeoutLimit = int(budget.timeouts.Load()), budget.limit
	switch {
	case budget.reached():
		item.StopReason = stopTimeoutLimit
	case errors.Is(ctx.Err(), context.DeadlineExceeded) && !item.Reflection:
		item.StopReason = stopTargetDeadline
	}
	if !item.GRPC {
		if len(scanErrors) == 0 && ctx.Err() != nil {
			scanErrors = append(scanErrors, formatScanError(ctx.Err()))
		}
		item.Error = strings.Join(scanErrors, "; ")
	}
	return item
}

func probeGRPC(ctx context.Context, target targets.Target, useTLS bool, methods methodOptions, noReflection bool, budget *rpcBudget) grpcProbeResult {
	conn, capture, err := dialGRPC(target, useTLS)
	if err != nil {
		return grpcProbeResult{Err: err}
	}
	defer conn.Close()

	if noReflection {
		probe := probeMethods(ctx, conn, methods, budget)
		probe.TLS = capture.result()
		return probe
	}

	if err := budget.wait(ctx); err != nil {
		return grpcProbeResult{Err: err}
	}
	rpcCtx, cancel := context.WithTimeout(ctx, budget.perRPC)
	services, grpcSeen, err := listReflectionServices(rpcCtx, conn)
	cancel()
	budget.record(ctx, err)
	if err == nil {
		return grpcProbeResult{
			Services: emptyStrings(services), GRPC: true, Reflection: true, TLS: capture.result(),
		}
	}
	if grpcSeen {
		probe := probeMethods(ctx, conn, methods, budget)
		probe.GRPC, probe.TLS, probe.Err = true, capture.result(), err
		return probe
	}
	return grpcProbeResult{Err: err}
}

func dialGRPC(target targets.Target, useTLS bool) (*grpc.ClientConn, *certCapture, error) {
	var transport credentials.TransportCredentials
	var capture *certCapture
	if useTLS {
		capture = &certCapture{}
		transport = credentials.NewTLS(&tls.Config{
			InsecureSkipVerify: true, // Audit unknown/self-signed endpoints and report the peer certificate.
			VerifyConnection: func(state tls.ConnectionState) error {
				capture.record(state)
				return nil
			},
		})
	} else {
		transport = insecure.NewCredentials()
	}
	conn, err := grpc.NewClient(target.Raw, grpc.WithTransportCredentials(transport))
	return conn, capture, err
}

func listReflectionServices(ctx context.Context, conn *grpc.ClientConn) ([]string, bool, error) {
	stream, err := reflectionpb.NewServerReflectionClient(conn).ServerReflectionInfo(ctx)
	if err != nil {
		return nil, false, err
	}
	if err := stream.Send(&reflectionpb.ServerReflectionRequest{
		MessageRequest: &reflectionpb.ServerReflectionRequest_ListServices{ListServices: ""},
	}); err != nil {
		return nil, streamIsGRPC(stream), err
	}
	response, err := stream.Recv()
	grpcSeen := streamIsGRPC(stream)
	if err != nil {
		return nil, grpcSeen, err
	}
	list := response.GetListServicesResponse()
	if list == nil {
		return []string{}, true, nil
	}
	services := make([]string, 0, len(list.Service))
	for _, service := range list.Service {
		services = append(services, service.GetName())
	}
	return services, true, nil
}

func streamIsGRPC(stream reflectionpb.ServerReflection_ServerReflectionInfoClient) bool {
	if header, err := stream.Header(); err == nil && responseIsGRPC(header) {
		return true
	}
	return responseIsGRPC(stream.Trailer())
}

func responseIsGRPC(md metadata.MD) bool {
	for _, value := range md.Get("content-type") {
		if value == "application/grpc" || strings.HasPrefix(value, "application/grpc+") || strings.HasPrefix(value, "application/grpc;") {
			return true
		}
	}
	return false
}

type rawCodec struct{}

func (rawCodec) Marshal(value any) (mem.BufferSlice, error) {
	data, ok := value.([]byte)
	if !ok {
		return nil, fmt.Errorf("raw codec cannot marshal %T", value)
	}
	if len(data) == 0 {
		return nil, nil
	}
	return mem.BufferSlice{mem.SliceBuffer(data)}, nil
}

func (rawCodec) Unmarshal(data mem.BufferSlice, value any) error {
	if output, ok := value.(*[]byte); ok {
		*output = data.Materialize()
	}
	return nil
}

func (rawCodec) Name() string { return "proto" }

// probeAttempt is the outcome of one method probe. The zero value means the
// method was never probed.
type probeAttempt struct {
	probe    methodProbe
	err      error
	grpcSeen bool
	probed   bool
}

func probeMethods(ctx context.Context, conn *grpc.ClientConn, methods methodOptions, budget *rpcBudget) grpcProbeResult {
	result := grpcProbeResult{Methods: make([]methodProbe, 0, len(methods.paths))}
	var baseline []byte
	var baselineOK bool
	var control methodProbe // How the server rejected the missing-method control
	if !methods.noPreflight && len(methods.paths) > 0 && !budget.reached() {
		if err := budget.wait(ctx); err != nil {
			return grpcProbeResult{Err: err}
		}
		output, grpcSeen, err := invokeMethod(ctx, conn, preflightMethod, budget)
		baselineOK = err == nil
		if baselineOK {
			baseline = output
		}
		control = rejectedControl(err, grpcSeen)
		result.GRPC = baselineOK || grpcSeen
		if !result.GRPC {
			result.Err = err
		}
	}

	// The control runs first because probes are classified against it. Probes
	// waiting for a rate slot give up as soon as the timeout limit is reached,
	// while probes already in flight finish on the scan context.
	launchCtx, stopLaunching := context.WithCancel(ctx)
	defer stopLaunching()
	attempt := func(method string) probeAttempt {
		if budget.reached() {
			return probeAttempt{}
		}
		// A wait cut short by the timeout limit leaves the method unprobed.
		err := budget.wait(launchCtx)
		if budget.reached() {
			return probeAttempt{}
		}
		if err != nil {
			return probeAttempt{err: err}
		}
		output, grpcSeen, err := invokeMethod(ctx, conn, method, budget)
		probe := classifyMethodProbe(method, err, grpcSeen)
		switch {
		case baselineOK && err == nil && bytes.Equal(baseline, output):
			probe.Status, probe.Detail = methodInconclusive, "response matches the missing-method preflight"
		case err != nil && control.Code != "" && probe.noAnswer == control.noAnswer &&
			probe.Code == control.Code && probe.Detail == control.Detail:
			// Rejected exactly like a method that cannot exist, so the answer is
			// no evidence the method exists either.
			probe.Status = methodAbsent
		}
		return probeAttempt{probe: probe, err: err, grpcSeen: grpcSeen, probed: true}
	}

	// Each worker writes to its own method's slot, so the probes keep input
	// order however the RPCs interleave.
	attempts := make([]probeAttempt, len(methods.paths))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range min(max(methods.concurrency, 1), len(methods.paths)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for index := range jobs {
				attempts[index] = attempt(methods.paths[index])
				if budget.reached() {
					stopLaunching()
				}
			}
		}()
	}
	for index := range methods.paths {
		if budget.reached() {
			break
		}
		if err := ctx.Err(); err != nil {
			attempts[index] = probeAttempt{err: err}
			break
		}
		jobs <- index
	}
	close(jobs)
	wg.Wait()
	for _, attempt := range attempts {
		if result.Err == nil {
			result.Err = attempt.err
		}
		if attempt.probed {
			result.GRPC = result.GRPC || attempt.err == nil || attempt.grpcSeen
			result.Methods = append(result.Methods, attempt.probe)
		}
	}
	return result
}

func invokeMethod(ctx context.Context, conn *grpc.ClientConn, method string, budget *rpcBudget) ([]byte, bool, error) {
	var output []byte
	var header, trailer metadata.MD
	rpcCtx, cancel := context.WithTimeout(ctx, budget.perRPC)
	defer cancel()
	err := conn.Invoke(
		rpcCtx, method, []byte{}, &output, grpc.ForceCodecV2(rawCodec{}),
		grpc.Header(&header), grpc.Trailer(&trailer),
	)
	budget.record(ctx, err)
	return output, responseIsGRPC(header) || responseIsGRPC(trailer), err
}

// rejectedControl describes the missing-method control's failure the way
// classifyMethodProbe describes a probe, so the two can be compared. The reply
// need not be gRPC: what an HTTP front end answers for a method that cannot
// exist is as good a baseline as a status from the gRPC server. A control that
// timed out or failed without a status says nothing, and is the zero value.
func rejectedControl(err error, grpcSeen bool) methodProbe {
	if err == nil || isTimeout(err) {
		return methodProbe{}
	}
	probe := classifyMethodProbe(preflightMethod, err, grpcSeen)
	if probe.Code == "" { // Not a status: nothing to compare.
		return methodProbe{}
	}
	return probe
}

func classifyMethodProbe(method string, err error, grpcSeen bool) methodProbe {
	probe := methodProbe{Method: method}
	if err == nil {
		probe.Status, probe.Code = methodSupported, codes.OK.String()
		return probe
	}
	if isTimeout(err) {
		probe.Status, probe.Code, probe.Detail = methodInconclusive, codes.DeadlineExceeded.String(), "timed out"
		return probe
	}
	probe.noAnswer = !grpcSeen
	grpcStatus, ok := status.FromError(err)
	if !ok {
		probe.Status, probe.Detail = methodInconclusive, err.Error()
		return probe
	}
	probe.Status = methodInconclusive
	probe.Code = grpcStatus.Code().String()
	if grpcSeen && grpcStatus.Code() == codes.Unimplemented {
		probe.Status = methodAbsent
	}
	probe.Detail = methodProbeDetail(grpcStatus.Message())
	return probe
}

func methodProbeDetail(message string) string {
	detail := strings.TrimSpace(message)
	prefix := strings.ToLower(detail[:min(len(detail), 16)])
	for _, tag := range []string{"<!doctype html", "<html>", "<html ", "<head>", "<body>", "<meta "} {
		if strings.HasPrefix(prefix, tag) {
			return "received an HTML error page"
		}
	}
	return detail
}

// hiddenNotes accounts, one line per outcome, for the probes that verbose
// leaves out of the report. Each line quotes the outcome's most common answer,
// so the reason stays visible without rerunning at a higher verbose level.
// Unimplemented probes are counted only by the -vv tally.
func hiddenNotes(methods []methodProbe, verbose int) []string {
	type answer struct {
		outcome, code, detail string
	}
	counts := map[answer]int{}
	for _, method := range methods {
		if outcome := probeOutcome(method); hiddenOutcome(outcome, verbose) {
			counts[answer{outcome, method.Code, method.Detail}]++
		}
	}
	var notes []string
	// The last outcome is never listed, so its note names no flag to rerun with.
	for _, hidden := range []struct{ outcome, remedy string }{
		{methodInconclusive, " Run with -v to see them."},
		{outcomeUnavailable, " Run with -vv to see them."},
		{outcomeNoAnswer, " Run with -vv to see them."},
		{outcomeLikeControl, ""},
	} {
		total := 0
		for key, count := range counts {
			if key.outcome == hidden.outcome {
				total += count
			}
		}
		if total == 0 {
			continue
		}
		// Visiting probes in input order lets ties go to the earliest answer.
		common, example := 0, ""
		for _, method := range methods {
			if count := counts[answer{hidden.outcome, method.Code, method.Detail}]; count > common {
				common, example = count, exampleAnswer(hidden.outcome, method)
			}
		}
		note := fmt.Sprintf("Hidden: %d %s", total, hidden.outcome)
		if example != "" {
			note += ", e.g. " + example
		}
		notes = append(notes, note+"."+hidden.remedy)
	}
	return notes
}

// exampleAnswer quotes a probe's status message for a note about hidden probes.
// Unavailable is the note's own subject, so only its message is quoted.
func exampleAnswer(outcome string, method methodProbe) string {
	var parts []string
	if outcome != outcomeUnavailable && method.Code != "" {
		parts = append(parts, method.Code)
	}
	if message := shorten(method.Detail); message != "" {
		parts = append(parts, `"`+message+`"`)
	}
	return strings.Join(parts, " ")
}

// shorten clips a status message to fit a report line, ending it at one of its
// clauses when it has one near the limit.
func shorten(text string) string {
	const limit = 80
	runes := []rune(text)
	if len(runes) <= limit {
		return text
	}
	clipped := string(runes[:limit])
	if clause := strings.LastIndex(clipped, "; "); clause > 0 {
		clipped = clipped[:clause]
	}
	return clipped + "…"
}

// Report buckets of a probed method, besides the statuses a probe can have.
const (
	outcomeUnavailable = "unavailable"
	// No gRPC server replied, so an HTTP front end or the connection did, which
	// says nothing about the method.
	outcomeNoAnswer      = "without a gRPC answer"
	outcomeUnimplemented = "unimplemented"
	// The server answered as it did for the missing-method control, which says
	// nothing about whether the method exists.
	outcomeLikeControl = "answered like the missing-method control"
)

// probeOutcome sorts a probed method into its report bucket. Unimplemented is
// the expected answer for a method the server lacks, and so is any answer the
// server also gave to the missing-method control.
func probeOutcome(method methodProbe) string {
	switch {
	case method.Status == methodSupported:
		return methodSupported
	case method.Status == methodAbsent && method.Code != codes.Unimplemented.String():
		return outcomeLikeControl
	case method.Code == codes.Unimplemented.String():
		return outcomeUnimplemented
	case method.Code == codes.Unavailable.String():
		return outcomeUnavailable
	case method.noAnswer:
		return outcomeNoAnswer
	}
	return methodInconclusive
}

// hiddenOutcome reports whether rows of an outcome are left out of the report
// at this verbose level. Unimplemented rows are never listed and get no note,
// since they are the expected answer for most probes; the -vv tally counts them.
func hiddenOutcome(outcome string, verbose int) bool {
	switch outcome {
	case methodInconclusive:
		return verbose == 0
	case outcomeUnavailable, outcomeNoAnswer:
		return verbose < 2
	case outcomeLikeControl:
		return true
	}
	return false
}

// visibleMethods keeps the probes that are listed at this verbose level.
func visibleMethods(methods []methodProbe, verbose int) []methodProbe {
	var visible []methodProbe
	for _, method := range methods {
		if outcome := probeOutcome(method); outcome != outcomeUnimplemented && !hiddenOutcome(outcome, verbose) {
			visible = append(visible, method)
		}
	}
	return visible
}

// probeTally counts every probed method by outcome, most worth reading first,
// and leaves out the outcomes nobody hit.
func probeTally(methods []methodProbe) string {
	counts := map[string]int{}
	example := ""
	for _, method := range methods {
		outcome := probeOutcome(method)
		counts[outcome]++
		// No verbose level lists these rows, so the tally quotes their answer.
		if outcome == outcomeLikeControl && example == "" {
			example = exampleAnswer(outcome, method)
		}
	}
	var outcomes []string
	for _, outcome := range []string{methodSupported, methodInconclusive, outcomeUnavailable, outcomeNoAnswer, outcomeLikeControl, outcomeUnimplemented} {
		if counts[outcome] == 0 {
			continue
		}
		counted := fmt.Sprintf("%d %s", counts[outcome], outcome)
		if outcome == outcomeLikeControl || outcome == outcomeUnimplemented {
			counted += " (hidden)"
		}
		if outcome == outcomeLikeControl && example != "" {
			counted += ", e.g. " + example
		}
		outcomes = append(outcomes, counted)
	}
	if outcomes == nil {
		return ""
	}
	return fmt.Sprintf("%d probes: %s", len(methods), strings.Join(outcomes, ", "))
}

func readProbeFile(path string) ([]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open --probe-file %q: %w", path, err)
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	var lines []string
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line != "" && !strings.HasPrefix(line, "#") {
			lines = append(lines, line)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read --probe-file %q: %w", path, err)
	}
	return lines, nil
}

func normalizeMethods(values []string) []string {
	var methods []string
	for _, value := range values {
		for _, method := range strings.Split(value, ",") {
			method = strings.TrimSpace(method)
			if method == "" {
				continue
			}
			if !strings.HasPrefix(method, "/") {
				method = "/" + method
			}
			methods = append(methods, method)
		}
	}
	return methods
}

func isTimeout(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded
}

func formatScanError(err error) string {
	if isTimeout(err) {
		return "timed out"
	}
	if grpcStatus, ok := status.FromError(err); ok {
		return "gRPC error: " + strings.ToUpper(grpcStatus.Code().String())
	}
	return "connection failed: " + err.Error()
}

func (capture *certCapture) record(state tls.ConnectionState) {
	if len(state.PeerCertificates) == 0 {
		return
	}
	leaf := state.PeerCertificates[0]
	capture.mu.Lock()
	defer capture.mu.Unlock()
	capture.info = tlsCertInfo{
		Subject: leaf.Subject.String(), Issuer: leaf.Issuer.String(), DNSNames: leaf.DNSNames,
	}
	capture.set = true
}

func (capture *certCapture) result() *tlsCertInfo {
	if capture == nil {
		return nil
	}
	capture.mu.Lock()
	defer capture.mu.Unlock()
	if !capture.set {
		return nil
	}
	info := capture.info
	return &info
}

func printTLSInfo(writer io.Writer, info *tlsCertInfo) {
	if info == nil {
		return
	}
	if info.Subject != "" {
		fmt.Fprintln(writer, terminal.Paint(terminal.Gray, "    TLS subject:  "+info.Subject))
	}
	if info.Issuer != "" {
		fmt.Fprintln(writer, terminal.Paint(terminal.Gray, "    TLS issuer:   "+info.Issuer))
	}
	if len(info.DNSNames) > 0 {
		fmt.Fprintln(writer, terminal.Paint(terminal.Gray, "    TLS DNS:      "+strings.Join(info.DNSNames, ", ")))
	}
}

func emptyStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}
