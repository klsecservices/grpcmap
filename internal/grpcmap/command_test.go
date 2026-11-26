package grpcmap

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
)

const htmlBlockPage = "<!doctype html><meta charset=utf-8><title>Forbidden</title>"

func TestNormalizeMethods(t *testing.T) {
	got := normalizeMethods([]string{"a.B/C, /d.E/F"})
	want := []string{"/a.B/C", "/d.E/F"}
	for index := range want {
		if got[index] != want[index] {
			t.Fatalf("normalizeMethods() = %v, want %v", got, want)
		}
	}
}

func TestClassifyMethodProbe(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		grpcSeen bool
		want     string
	}{
		{name: "ok", grpcSeen: true, want: methodSupported},
		{name: "missing", err: status.Error(codes.Unimplemented, "unknown method"), grpcSeen: true, want: methodAbsent},
		{name: "auth required", err: status.Error(codes.Unauthenticated, "token required"), grpcSeen: true, want: methodInconclusive},
		{name: "HTML block page", err: status.Error(codes.PermissionDenied, htmlBlockPage), grpcSeen: true, want: methodInconclusive},
		{name: "HTTP 404 mapping", err: status.Error(codes.Unimplemented, "unexpected HTTP status code"), want: methodInconclusive},
		{name: "unknown with no message", err: status.Error(codes.Unknown, ""), grpcSeen: true, want: methodInconclusive},
		{name: "unknown with decode hint", err: status.Error(codes.Unknown, "cannot unmarshal protobuf"), grpcSeen: true, want: methodInconclusive},
		{name: "invalid argument", err: status.Error(codes.InvalidArgument, "field required"), grpcSeen: true, want: methodInconclusive},
		{name: "client timeout", err: context.DeadlineExceeded, want: methodInconclusive},
		{name: "gRPC timeout", err: status.Error(codes.DeadlineExceeded, "deadline exceeded"), grpcSeen: true, want: methodInconclusive},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := classifyMethodProbe("/service/method", test.err, test.grpcSeen); got.Status != test.want {
				t.Fatalf("classifyMethodProbe() = %#v, want status %s", got, test.want)
			}
		})
	}
}

func TestRejectedControl(t *testing.T) {
	for _, test := range []struct {
		name     string
		err      error
		grpcSeen bool
		want     [2]string
		noAnswer bool
	}{
		{name: "accepted", err: nil, grpcSeen: true},
		{name: "client timeout", err: context.DeadlineExceeded, grpcSeen: true},
		{name: "timeout status", err: status.Error(codes.DeadlineExceeded, "server timed out"), grpcSeen: true},
		{name: "not a status", err: errors.New("connection refused"), grpcSeen: true},
		{
			name:     "rejected by the server",
			err:      status.Error(codes.Unauthenticated, "forbidden (via AWS)"),
			grpcSeen: true,
			want:     [2]string{"Unauthenticated", "forbidden (via AWS)"},
		},
		{
			// What the gRPC client reports for a front end's HTTP 403.
			name: "an HTTP front end's reply counts, marked as no gRPC answer",
			err: status.Error(codes.PermissionDenied,
				"unexpected HTTP status code received from server: 403 (Forbidden); malformed header: missing HTTP content-type"),
			want:     [2]string{"PermissionDenied", "unexpected HTTP status code received from server: 403 (Forbidden); malformed header: missing HTTP content-type"},
			noAnswer: true,
		},
		{
			name:     "message shortened like a probe's detail",
			err:      status.Error(codes.PermissionDenied, htmlBlockPage),
			grpcSeen: true,
			want:     [2]string{"PermissionDenied", "received an HTML error page"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := rejectedControl(test.err, test.grpcSeen)
			if got.Code != test.want[0] || got.Detail != test.want[1] || got.noAnswer != test.noAnswer {
				t.Fatalf("rejectedControl() = (%q, %q, no answer %t), want (%q, %q, no answer %t)",
					got.Code, got.Detail, got.noAnswer, test.want[0], test.want[1], test.noAnswer)
			}
		})
	}
}

func listenLoopback(t *testing.T) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		if os.IsPermission(err) || strings.Contains(err.Error(), "operation not permitted") {
			t.Skipf("local TCP listen is not permitted: %v", err)
		}
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

func TestCommandProbesWithReflectionAvailable(t *testing.T) {
	listener := listenLoopback(t)
	var reflectionCalls atomic.Int32
	server := grpc.NewServer(
		grpc.StreamInterceptor(
			func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
				if strings.HasSuffix(info.FullMethod, "/ServerReflectionInfo") {
					reflectionCalls.Add(1)
				}
				return handler(srv, stream)
			},
		),
		grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			method, _ := grpc.MethodFromServerStream(stream)
			switch method {
			case "/example.Service/Other", "/example.Service/FileProbe":
				return status.Error(codes.InvalidArgument, "request field required")
			default:
				return status.Error(codes.Unimplemented, "unknown method")
			}
		}),
	)
	healthpb.RegisterHealthServer(server, health.NewServer())
	reflection.Register(server)
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()

	for _, test := range []struct {
		name           string
		flags          []string
		method         string
		wantStatus     string
		wantCode       string
		wantReflection bool
	}{
		{name: "default", flags: []string{"--json"}, method: healthpb.Health_Check_FullMethodName, wantReflection: true},
		{name: "forced", flags: []string{"--no-reflection", "--json"}, method: healthpb.Health_Check_FullMethodName, wantStatus: methodSupported, wantCode: codes.OK.String()},
		{name: "missing method", flags: []string{"--no-reflection", "--json", "--verbose"}, method: "/example.Service/Missing"},
		{name: "human", flags: []string{"--no-reflection"}, method: healthpb.Health_Check_FullMethodName},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			command := NewCommand()
			args := []string{listener.Addr().String(), "--timeout", "2", "--probe", test.method}
			command.SetArgs(append(args, test.flags...))
			command.SetOut(&output)
			if err := command.Execute(); err != nil {
				t.Fatal(err)
			}

			calls := reflectionCalls.Swap(0)
			if (calls > 0) != test.wantReflection {
				t.Fatalf("reflection RPC count = %d, want reflection %v", calls, test.wantReflection)
			}
			if test.name == "human" {
				if !strings.Contains(output.String(), "server reflection skipped") ||
					!strings.Contains(output.String(), test.method+" → OK") {
					t.Fatalf("unexpected human output: %q", output.String())
				}
				return
			}

			var got result
			if err := json.Unmarshal(output.Bytes(), &got); err != nil {
				t.Fatalf("json.Unmarshal() error = %v, output = %q", err, output.String())
			}
			if strings.Contains(output.String(), "\x1b[") || strings.Contains(output.String(), `\u001b[`) {
				t.Fatalf("JSON contains ANSI colors: %q", output.String())
			}
			if !got.GRPC || got.Scheme != "Plain" || got.Reflection != test.wantReflection ||
				(len(got.Services) > 0) != test.wantReflection {
				t.Fatalf("unexpected discovery result: %#v", got)
			}
			if test.wantStatus == "" {
				if len(got.Methods) != 0 {
					t.Fatalf("unexpected reported probes: %#v", got.Methods)
				}
				return
			}
			if len(got.Methods) != 1 || got.Methods[0].Method != test.method ||
				got.Methods[0].Status != test.wantStatus || got.Methods[0].Code != test.wantCode {
				t.Fatalf("method probes = %#v, want %s %s [%s]", got.Methods, test.method, test.wantStatus, test.wantCode)
			}
		})
	}

	probeFile := filepath.Join(t.TempDir(), "probes.txt")
	contents := "  # Probe list\r\n\r\n  grpc.health.v1.Health/Check  \r\n/example.Service/Missing\n/example.Service/FileProbe"
	if err := os.WriteFile(probeFile, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		inline []string
		want   []string
	}{
		{name: "file only", want: []string{healthpb.Health_Check_FullMethodName, "/example.Service/FileProbe"}},
		{
			name:   "file and inline",
			inline: []string{"--probe", "example.Service/Other"},
			want:   []string{"/example.Service/Other", healthpb.Health_Check_FullMethodName, "/example.Service/FileProbe"},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			command := NewCommand()
			args := []string{listener.Addr().String(), "--no-reflection", "--json", "--verbose", "--probe-file", probeFile}
			command.SetArgs(append(args, test.inline...))
			command.SetOut(&output)
			if err := command.Execute(); err != nil {
				t.Fatal(err)
			}
			var got result
			if err := json.Unmarshal(output.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			var paths []string
			for _, method := range got.Methods {
				paths = append(paths, method.Method)
			}
			if !got.GRPC || got.Reflection || !slices.Equal(paths, test.want) {
				t.Fatalf("gRPC = %v, reflection = %v, probe paths = %q, want %q", got.GRPC, got.Reflection, paths, test.want)
			}
		})
	}
}

func TestCommandStopsAfterTimeoutLimitAndContinuesToNextTarget(t *testing.T) {
	slowListener := listenLoopback(t)
	healthyListener := listenLoopback(t)
	var calls atomic.Int32
	slow := grpc.NewServer(grpc.UnaryInterceptor(
		func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			switch calls.Add(1) {
			case 2:
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err()
			case 4:
				return nil, status.Error(codes.DeadlineExceeded, "server timed out")
			}
			return handler(ctx, req)
		},
	))
	healthy := grpc.NewServer()
	healthpb.RegisterHealthServer(slow, health.NewServer())
	healthpb.RegisterHealthServer(healthy, health.NewServer())
	t.Cleanup(slow.Stop)
	t.Cleanup(healthy.Stop)
	go func() { _ = slow.Serve(slowListener) }()
	go func() { _ = healthy.Serve(healthyListener) }()

	for _, test := range []struct {
		name, limit, stopReason string
		wantCalls               int32
	}{
		{name: "limited", limit: "2", stopReason: stopTimeoutLimit, wantCalls: 4},
		{name: "disabled", limit: "0", wantCalls: 5},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls.Store(0)
			var output bytes.Buffer
			command := NewCommand()
			methods := strings.Repeat(healthpb.Health_Check_FullMethodName+",", 5)
			command.SetArgs([]string{
				slowListener.Addr().String(), healthyListener.Addr().String(),
				"--probe", methods, "--no-reflection", "--json", "--verbose",
				"--max-timeouts", test.limit, "--rpc-timeout", "250ms",
			})
			command.SetOut(&output)
			if err := command.Execute(); err != nil {
				t.Fatal(err)
			}
			decoder := json.NewDecoder(&output)
			var first, second result
			if err := decoder.Decode(&first); err != nil {
				t.Fatal(err)
			}
			if err := decoder.Decode(&second); err != nil {
				t.Fatal(err)
			}
			if got := calls.Load(); got != test.wantCalls {
				t.Fatalf("slow target made %d calls, want %d", got, test.wantCalls)
			}
			if first.Target != slowListener.Addr().String() || !first.GRPC ||
				first.TimedOutAttempts != 2 || first.StopReason != test.stopReason ||
				len(first.Methods) != int(test.wantCalls) {
				t.Fatalf("unexpected slow target result: %#v", first)
			}
			for _, index := range []int{1, 3} {
				probe := first.Methods[index]
				if probe.Status != methodInconclusive || probe.Code != "DeadlineExceeded" {
					t.Fatalf("unexpected timed-out probe: %#v", probe)
				}
			}
			if second.Target != healthyListener.Addr().String() || !second.GRPC ||
				second.TimedOutAttempts != 0 || second.StopReason != "" || len(second.Methods) != 5 {
				t.Fatalf("unexpected healthy target result: %#v", second)
			}
		})
	}
}

func TestCommandFiltersCatchAllErrors(t *testing.T) {
	listener := listenLoopback(t)
	const unknown = "/fixture.MissingService/Get"
	const blocked = "/fixture.OtherMissingService/Get"
	const unavailable = "/fixture.UnavailableService/Get"
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		method, _ := grpc.MethodFromServerStream(stream)
		switch method {
		case blocked:
			return status.Error(codes.PermissionDenied, htmlBlockPage)
		case unavailable:
			return status.Error(codes.Unavailable, "service temporarily unavailable")
		default:
			return status.Error(codes.Unknown, "")
		}
	}))
	healthpb.RegisterHealthServer(server, health.NewServer())
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()

	// The server answers unknown exactly as it answers the control, so that
	// probe is never listed; each level keeps one more of the other answers.
	health := methodProbe{Method: healthpb.Health_Check_FullMethodName, Status: methodSupported, Code: codes.OK.String()}
	page := methodProbe{Method: blocked, Status: methodInconclusive, Code: codes.PermissionDenied.String(), Detail: "received an HTML error page"}
	down := methodProbe{Method: unavailable, Status: methodInconclusive, Code: codes.Unavailable.String(), Detail: "service temporarily unavailable"}
	for _, test := range []struct {
		name  string
		flags []string
		want  []methodProbe
	}{
		{name: "default", want: []methodProbe{health}},
		{name: "verbose", flags: []string{"-v"}, want: []methodProbe{page, health}},
		{name: "debug", flags: []string{"-vv"}, want: []methodProbe{page, down, health}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			command := NewCommand()
			args := []string{
				listener.Addr().String(), "--no-reflection", "--json",
				"--probe", strings.Join([]string{unknown, blocked, unavailable, healthpb.Health_Check_FullMethodName}, ","),
			}
			command.SetArgs(append(args, test.flags...))
			command.SetOut(&output)
			if err := command.Execute(); err != nil {
				t.Fatal(err)
			}
			var got result
			if err := json.Unmarshal(output.Bytes(), &got); err != nil {
				t.Fatalf("invalid JSON: %v (%q)", err, output.String())
			}
			if !got.GRPC || !slices.Equal(got.Methods, test.want) {
				t.Fatalf("unexpected result: %#v", got)
			}
		})
	}
}

func TestCommandListsNoProbeAnsweredLikeTheControl(t *testing.T) {
	listener := listenLoopback(t)
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, _ grpc.ServerStream) error {
		return status.Error(codes.Unauthenticated, "forbidden (via AWS)")
	}))
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()

	target := listener.Addr().String()
	probes := []string{
		"grpc.health.v1.Health/Check", "grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
		"core.CoreApi/GetConfig", "cosmos.tx.v1beta1.Service/GetTx", "zticket.Service/Book",
	}
	var listed []string
	for _, path := range probes {
		listed = append(listed, "    └── /"+path+" → inconclusive [Unauthenticated]: forbidden (via AWS)")
	}
	note := "    Hidden: 5 answered like the missing-method control, e.g. Unauthenticated \"forbidden (via AWS)\"."
	for _, test := range []struct {
		name  string
		flags []string
		want  []string
	}{
		{name: "default", want: []string{note}},
		{name: "verbose", flags: []string{"-v"}, want: []string{note}},
		{
			name:  "debug",
			flags: []string{"-vv"},
			want:  []string{"    5 probes: 5 answered like the missing-method control (hidden), e.g. Unauthenticated \"forbidden (via AWS)\""},
		},
		{name: "without the control they stay inconclusive", flags: []string{"-v", "--no-probe-preflight"}, want: listed},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			command := NewCommand()
			command.SetArgs(append([]string{target, "--no-reflection", "--probe", strings.Join(probes, ",")}, test.flags...))
			command.SetOut(&output)
			if err := command.Execute(); err != nil {
				t.Fatal(err)
			}
			if got := reportLines(output.String()); !slices.Equal(got, test.want) {
				t.Fatalf("report lines = %q, want %q", got, test.want)
			}
		})
	}
	for _, flags := range [][]string{{"-v"}, {"-vv"}, {}} {
		var output bytes.Buffer
		command := NewCommand()
		command.SetArgs(append([]string{target, "--no-reflection", "--probe", strings.Join(probes, ","), "--json"}, flags...))
		command.SetOut(&output)
		if err := command.Execute(); err != nil {
			t.Fatal(err)
		}
		var got result
		if err := json.Unmarshal(output.Bytes(), &got); err != nil {
			t.Fatalf("invalid JSON with %v: %v (%q)", flags, err, output.String())
		}
		if !got.GRPC || len(got.Methods) != 0 {
			t.Fatalf("JSON with %v lists probes answered like the control: %#v", flags, got.Methods)
		}
	}
}

func TestCommandListsOnlyProbesTheServerAnswersDifferently(t *testing.T) {
	listener := listenLoopback(t)
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		method, _ := grpc.MethodFromServerStream(stream)
		switch method {
		case "/fixture.Real/Get":
			return status.Error(codes.PermissionDenied, "role required")
		case "/fixture.Real/Login":
			// The control's status with another message: a finding worth listing.
			return status.Error(codes.Unauthenticated, "token required")
		case "/fixture.Real/Page":
			// The control's message with another status: a finding as well.
			return status.Error(codes.PermissionDenied, "forbidden (via AWS)")
		case "/fixture.Real/Down":
			return status.Error(codes.Unavailable, "overloaded")
		case "/fixture.Real/Missing":
			return status.Error(codes.Unimplemented, "unknown service")
		}
		return status.Error(codes.Unauthenticated, "forbidden (via AWS)")
	}))
	healthpb.RegisterHealthServer(server, health.NewServer())
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()

	probes := []string{
		"/fixture.A/One", "/fixture.Real/Get", "/fixture.B/Two", healthpb.Health_Check_FullMethodName,
		"/fixture.C/Three", "/fixture.Real/Login", "/fixture.Real/Page", "/fixture.Real/Down", "/fixture.Real/Missing",
	}
	likeControl := "    Hidden: 3 answered like the missing-method control, e.g. Unauthenticated \"forbidden (via AWS)\"."
	get := "    └── /fixture.Real/Get → inconclusive [PermissionDenied]: role required"
	ok := "    └── " + healthpb.Health_Check_FullMethodName + " → OK"
	login := "    └── /fixture.Real/Login → inconclusive [Unauthenticated]: token required"
	page := "    └── /fixture.Real/Page → inconclusive [PermissionDenied]: forbidden (via AWS)"
	down := "    └── /fixture.Real/Down → inconclusive [Unavailable]: overloaded"
	for _, test := range []struct {
		name  string
		flags []string
		want  []string
	}{
		{
			name: "default",
			want: []string{
				"    Hidden: 3 inconclusive, e.g. PermissionDenied \"role required\". Run with -v to see them.",
				"    Hidden: 1 unavailable, e.g. \"overloaded\". Run with -vv to see them.",
				likeControl, ok,
			},
		},
		{name: "verbose", flags: []string{"-v"}, want: []string{
			"    Hidden: 1 unavailable, e.g. \"overloaded\". Run with -vv to see them.", likeControl, get, ok, login, page,
		}},
		{name: "debug", flags: []string{"-vv"}, want: []string{
			"    9 probes: 1 supported, 3 inconclusive, 1 unavailable, 3 answered like the missing-method control (hidden), e.g. Unauthenticated \"forbidden (via AWS)\", 1 unimplemented (hidden)",
			get, ok, login, page, down,
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			command := NewCommand()
			command.SetArgs(append([]string{listener.Addr().String(), "--no-reflection", "--probe", strings.Join(probes, ",")}, test.flags...))
			command.SetOut(&output)
			if err := command.Execute(); err != nil {
				t.Fatal(err)
			}
			if got := reportLines(output.String()); !slices.Equal(got, test.want) {
				t.Fatalf("report lines = %q, want %q", got, test.want)
			}
		})
	}
}

func TestCommandIgnoresAControlThatTimedOut(t *testing.T) {
	listener := listenLoopback(t)
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, _ grpc.ServerStream) error {
		return status.Error(codes.DeadlineExceeded, "server timed out")
	}))
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()

	var output bytes.Buffer
	command := NewCommand()
	command.SetArgs([]string{
		listener.Addr().String(), "--no-reflection", "--json", "-v",
		"--probe", strings.Join(probePaths(3), ","), "--rpc-timeout", "100ms",
	})
	command.SetOut(&output)
	if err := command.Execute(); err != nil {
		t.Fatal(err)
	}
	var got result
	if err := json.Unmarshal(output.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON: %v (%q)", err, output.String())
	}
	// The probes fail exactly as the control did, but a control that timed out
	// says nothing about the server's answers, so the probes stay inconclusive.
	if len(got.Methods) != 3 || got.TimedOutAttempts != 4 || got.StopReason != "" {
		t.Fatalf("unexpected result: %#v", got)
	}
	for _, probe := range got.Methods {
		if probe.Status != methodInconclusive || probe.Code != codes.DeadlineExceeded.String() {
			t.Fatalf("unexpected probe: %#v", probe)
		}
	}
}

// forbiddenFrontEnd starts a gRPC server behind a plaintext HTTP/2 front end.
// The server answers Unimplemented, or whatever answers holds for a method.
// Once forbidden says so, the front end answers a request itself with HTTP 403
// and no content type, the way a WAF does, so the gRPC server never sees it.
// It returns the target address.
func forbiddenFrontEnd(t *testing.T, forbidden func(requests int32, path string) bool, answers map[string]error) string {
	t.Helper()
	listener := listenLoopback(t)
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		method, _ := grpc.MethodFromServerStream(stream)
		if answer, ok := answers[method]; ok {
			return answer
		}
		return status.Error(codes.Unimplemented, "unknown service")
	}))
	healthpb.RegisterHealthServer(server, health.NewServer())

	var requests atomic.Int32
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	frontEnd := &http.Server{
		Protocols: protocols,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if forbidden(requests.Add(1), r.URL.Path) {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			server.ServeHTTP(w, r)
		}),
	}
	t.Cleanup(func() { _ = frontEnd.Close() })
	go func() { _ = frontEnd.Serve(listener) }()
	return listener.Addr().String()
}

// forbiddenRow is how the gRPC client reports the front end's HTTP 403.
const forbiddenDetail = "unexpected HTTP status code received from server: 403 (Forbidden); malformed header: missing HTTP content-type"

func forbiddenRow(path string) string {
	return "    └── " + path + " → inconclusive [PermissionDenied]: " + forbiddenDetail
}

const forbiddenExample = "PermissionDenied \"unexpected HTTP status code received from server: 403 (Forbidden)…\""

func TestCommandTreatsAFrontEndsReplyForTheControlAsTheBaseline(t *testing.T) {
	// The front end refuses everything but the health check, the control first
	// of all, so its reply is known to say nothing about whether a method exists.
	target := forbiddenFrontEnd(t, func(_ int32, path string) bool {
		return path != healthpb.Health_Check_FullMethodName
	}, nil)
	probes := []string{"/fixture.A/One", healthpb.Health_Check_FullMethodName, "/fixture.B/Two", "/fixture.C/Three"}
	ok := "    └── " + healthpb.Health_Check_FullMethodName + " → OK"
	likeControl := "    Hidden: 3 answered like the missing-method control, e.g. " + forbiddenExample + "."
	for _, test := range []struct {
		name  string
		flags []string
		want  []string
	}{
		{name: "default", want: []string{likeControl, ok}},
		{name: "verbose", flags: []string{"-v"}, want: []string{likeControl, ok}},
		{
			name:  "debug",
			flags: []string{"-vv"},
			want: []string{
				"    4 probes: 1 supported, 3 answered like the missing-method control (hidden), e.g. " + forbiddenExample,
				ok,
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			command := NewCommand()
			command.SetArgs(append([]string{target, "--no-reflection", "--probe", strings.Join(probes, ",")}, test.flags...))
			command.SetOut(&output)
			if err := command.Execute(); err != nil {
				t.Fatal(err)
			}
			if got := reportLines(output.String()); !slices.Equal(got, test.want) {
				t.Fatalf("report lines = %q, want %q", got, test.want)
			}
		})
	}
}

func TestCommandDoesNotMistakeAGRPCReplyForTheFrontEnds(t *testing.T) {
	// The front end refuses the control and all probes but one. That one reaches
	// the gRPC server, which happens to answer with the very words the gRPC
	// client uses for the front end's 403.
	const same = "/fixture.Real/Same"
	target := forbiddenFrontEnd(t, func(_ int32, path string) bool { return path != same },
		map[string]error{same: status.Error(codes.PermissionDenied, forbiddenDetail)})
	likeControl := "    Hidden: 1 answered like the missing-method control, e.g. " + forbiddenExample + "."
	for _, test := range []struct {
		name  string
		flags []string
		want  []string
	}{
		{
			name: "default",
			want: []string{
				"    Hidden: 1 inconclusive, e.g. " + forbiddenExample + ". Run with -v to see them.",
				likeControl,
			},
		},
		{name: "verbose", flags: []string{"-v"}, want: []string{likeControl, forbiddenRow(same)}},
		{
			name:  "debug",
			flags: []string{"-vv"},
			want: []string{
				"    2 probes: 1 inconclusive, 1 answered like the missing-method control (hidden), e.g. " + forbiddenExample,
				forbiddenRow(same),
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			command := NewCommand()
			command.SetArgs(append([]string{target, "--no-reflection", "--probe", "/fixture.A/One," + same}, test.flags...))
			command.SetOut(&output)
			if err := command.Execute(); err != nil {
				t.Fatal(err)
			}
			if got := reportLines(output.String()); !slices.Equal(got, test.want) {
				t.Fatalf("report lines = %q, want %q", got, test.want)
			}
		})
	}
}

func TestCommandHoldsRepliesWithoutAGRPCAnswerUntilDebug(t *testing.T) {
	// The gRPC server answers the first three requests of a scan: the control
	// and two probes. After that the front end refuses everything, so the
	// remaining probes get an HTTP 403 instead of a gRPC answer.
	answered := func(requests int32, _ string) bool { return requests > 3 }
	probes := []string{"/fixture.A/One", "/fixture.Real/Get", "/fixture.C/Three", healthpb.Health_Check_FullMethodName}
	// The server's own PermissionDenied says something about its method and
	// stays listed from -v; the front end's does not.
	get := "    └── /fixture.Real/Get → inconclusive [PermissionDenied]: role required"
	noAnswer := "    Hidden: 2 without a gRPC answer, e.g. " + forbiddenExample + ". Run with -vv to see them."
	for _, test := range []struct {
		name  string
		flags []string
		want  []string
	}{
		{
			name: "default",
			want: []string{
				"    Hidden: 1 inconclusive, e.g. PermissionDenied \"role required\". Run with -v to see them.",
				noAnswer,
			},
		},
		{name: "verbose", flags: []string{"-v"}, want: []string{noAnswer, get}},
		{
			name:  "debug",
			flags: []string{"-vv"},
			want: []string{
				"    4 probes: 1 inconclusive, 2 without a gRPC answer, 1 unimplemented (hidden)",
				get,
				forbiddenRow("/fixture.C/Three"),
				forbiddenRow(healthpb.Health_Check_FullMethodName),
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			// A fresh front end per level, since it counts requests across scans.
			target := forbiddenFrontEnd(t, answered, map[string]error{
				"/fixture.Real/Get": status.Error(codes.PermissionDenied, "role required"),
			})
			var output bytes.Buffer
			command := NewCommand()
			command.SetArgs(append([]string{target, "--no-reflection", "--probe", strings.Join(probes, ",")}, test.flags...))
			command.SetOut(&output)
			if err := command.Execute(); err != nil {
				t.Fatal(err)
			}
			if got := reportLines(output.String()); !slices.Equal(got, test.want) {
				t.Fatalf("report lines = %q, want %q", got, test.want)
			}
		})
	}
}

func TestClassifyMethodProbeMarksRepliesWithoutAGRPCServer(t *testing.T) {
	for _, test := range []struct {
		name     string
		err      error
		grpcSeen bool
		want     bool
	}{
		{name: "accepted", err: nil, grpcSeen: true},
		{name: "client timeout", err: context.DeadlineExceeded},
		{name: "timeout status", err: status.Error(codes.DeadlineExceeded, "server timed out"), grpcSeen: true},
		{name: "status from the server", err: status.Error(codes.PermissionDenied, "role required"), grpcSeen: true},
		{name: "HTTP reply from a front end", err: status.Error(codes.PermissionDenied, forbiddenDetail), want: true},
		{name: "not even a status", err: errors.New("connection reset by peer"), want: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := classifyMethodProbe("/service/method", test.err, test.grpcSeen).noAnswer; got != test.want {
				t.Fatalf("noAnswer = %t, want %t", got, test.want)
			}
		})
	}
}

var ansiCodes = regexp.MustCompile(`\x1b\[[0-9;]*m`)

// reportLines returns the tally, the note about hidden probes, and the probe
// rows of a human report, without colors.
func reportLines(text string) []string {
	var lines []string
	for _, line := range strings.Split(ansiCodes.ReplaceAllString(text, ""), "\n") {
		if strings.Contains(line, "→") || strings.Contains(line, "Hidden:") || strings.Contains(line, " probes: ") {
			lines = append(lines, line)
		}
	}
	return lines
}

func TestCommandReportsWhyProbesAreMissing(t *testing.T) {
	listener := listenLoopback(t)
	const unavailable = "/fixture.UnavailableService/Get"
	const denied = "/fixture.PrivateService/Get"
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		method, _ := grpc.MethodFromServerStream(stream)
		switch method {
		case unavailable:
			return status.Error(codes.Unavailable, "service temporarily unavailable")
		case denied:
			return status.Error(codes.PermissionDenied, "role required")
		}
		return status.Error(codes.Unimplemented, "unknown method")
	}))
	healthpb.RegisterHealthServer(server, health.NewServer())
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()

	ok := "    └── " + healthpb.Health_Check_FullMethodName + " → OK"
	blocked := "    └── " + denied + " → inconclusive [PermissionDenied]: role required"
	down := "    └── " + unavailable + " → inconclusive [Unavailable]: service temporarily unavailable"
	hiddenDenied := "    Hidden: 1 inconclusive, e.g. PermissionDenied \"role required\". Run with -v to see them."
	hiddenDown := "    Hidden: 1 unavailable, e.g. \"service temporarily unavailable\". Run with -vv to see them."
	probes := strings.Join([]string{"/fixture.MissingService/Get", unavailable, denied, healthpb.Health_Check_FullMethodName}, ",")
	for _, test := range []struct {
		name  string
		flags []string
		want  []string
	}{
		{
			name: "default",
			want: []string{hiddenDenied, hiddenDown, ok},
		},
		{
			name:  "verbose",
			flags: []string{"-v"},
			want:  []string{hiddenDown, blocked, ok},
		},
		{
			name:  "debug",
			flags: []string{"-vv"},
			want:  []string{"    4 probes: 1 supported, 1 inconclusive, 1 unavailable, 1 unimplemented (hidden)", down, blocked, ok},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			command := NewCommand()
			command.SetArgs(append([]string{listener.Addr().String(), "--no-reflection", "--probe", probes}, test.flags...))
			command.SetOut(&output)
			if err := command.Execute(); err != nil {
				t.Fatal(err)
			}
			if got := reportLines(output.String()); !slices.Equal(got, test.want) {
				t.Fatalf("report lines = %q, want %q", got, test.want)
			}
		})
	}
}

const rateLimitedDetail = `unexpected HTTP status code received from server: 429 (Too Many Requests); transport: received unexpected content-type "text/html; charset=UTF-8"`

func TestHiddenNotes(t *testing.T) {
	supported := methodProbe{Status: methodSupported, Code: codes.OK.String()}
	absent := methodProbe{Status: methodAbsent, Code: codes.Unimplemented.String()}
	denied := methodProbe{Status: methodInconclusive, Code: codes.PermissionDenied.String(), Detail: "role required"}
	down := func(message string) methodProbe {
		return methodProbe{Status: methodInconclusive, Code: codes.Unavailable.String(), Detail: message}
	}
	const hiddenDenied = "Hidden: 1 inconclusive, e.g. PermissionDenied \"role required\". Run with -v to see them."
	const hiddenDown = "Hidden: 1 unavailable, e.g. \"unavailable\". Run with -vv to see them."
	for _, test := range []struct {
		name    string
		methods []methodProbe
		verbose int
		want    []string
	}{
		{name: "nothing probed"},
		{name: "nothing hidden", methods: []methodProbe{supported, absent}, verbose: 1},
		{name: "only unimplemented is not worth a note", methods: []methodProbe{supported, absent}},
		{
			name:    "inconclusive hidden by default",
			methods: []methodProbe{supported, absent, denied},
			want:    []string{hiddenDenied},
		},
		{
			name:    "unavailable hidden by default",
			methods: []methodProbe{supported, down("unavailable"), down("unavailable")},
			want:    []string{"Hidden: 2 unavailable, e.g. \"unavailable\". Run with -vv to see them."},
		},
		{
			name:    "both hidden get a line each",
			methods: []methodProbe{denied, denied, down("unavailable")},
			want: []string{
				"Hidden: 2 inconclusive, e.g. PermissionDenied \"role required\". Run with -v to see them.",
				hiddenDown,
			},
		},
		{
			name:    "verbose still hides unavailable",
			methods: []methodProbe{denied, down("unavailable")},
			verbose: 1,
			want:    []string{hiddenDown},
		},
		{
			name: "answered like the control, with its status kept",
			methods: []methodProbe{
				denied,
				{Status: methodAbsent, Code: codes.Unauthenticated.String(), Detail: "forbidden (via AWS)"},
				{Status: methodAbsent, Code: codes.Unauthenticated.String(), Detail: "forbidden (via AWS)"},
				{Status: methodAbsent, Code: codes.Unauthenticated.String(), Detail: "forbidden (via AWS)"},
			},
			want: []string{
				"Hidden: 1 inconclusive, e.g. PermissionDenied \"role required\". Run with -v to see them.",
				"Hidden: 3 answered like the missing-method control, e.g. Unauthenticated \"forbidden (via AWS)\".",
			},
		},
		{
			name: "answered like the control with an Unavailable status, so not reported as unavailable",
			methods: []methodProbe{
				{Status: methodAbsent, Code: codes.Unavailable.String(), Detail: "no healthy upstream"},
				{Status: methodAbsent, Code: codes.Unavailable.String(), Detail: "no healthy upstream"},
			},
			want: []string{"Hidden: 2 answered like the missing-method control, e.g. Unavailable \"no healthy upstream\"."},
		},
		{
			name: "only answered like the control, with no flag to list them",
			methods: []methodProbe{
				{Status: methodAbsent, Code: codes.Unauthenticated.String(), Detail: "forbidden (via AWS)"},
				{Status: methodAbsent, Code: codes.Unauthenticated.String(), Detail: "forbidden (via AWS)"},
			},
			verbose: 1,
			want:    []string{"Hidden: 2 answered like the missing-method control, e.g. Unauthenticated \"forbidden (via AWS)\"."},
		},
		{
			name: "without a gRPC answer, held until -vv at every level",
			methods: []methodProbe{
				{Status: methodInconclusive, Code: codes.PermissionDenied.String(), Detail: forbiddenDetail, noAnswer: true},
				{Status: methodInconclusive, Code: codes.PermissionDenied.String(), Detail: forbiddenDetail, noAnswer: true},
			},
			verbose: 1,
			want:    []string{"Hidden: 2 without a gRPC answer, e.g. " + forbiddenExample + ". Run with -vv to see them."},
		},
		{
			name: "an HTTP 404 from a front end is still just unimplemented",
			methods: []methodProbe{
				{Status: methodInconclusive, Code: codes.Unimplemented.String(), Detail: "unexpected HTTP status code received from server: 404 (Not Found)", noAnswer: true},
			},
		},
		{
			name: "unavailable is still reported as unavailable, with or without a gRPC answer",
			methods: []methodProbe{
				{Status: methodInconclusive, Code: codes.Unavailable.String(), Detail: "unexpected HTTP status code received from server: 503 (Service Unavailable)", noAnswer: true},
				{Status: methodInconclusive, Code: codes.Unavailable.String(), Detail: "no healthy upstream"},
			},
			verbose: 1,
			want:    []string{"Hidden: 2 unavailable, e.g. \"unexpected HTTP status code received from server: 503 (Service Unavailable)\". Run with -vv to see them."},
		},
		{
			name:    "the most common answer is quoted",
			methods: []methodProbe{down("first"), down("usual"), down("usual"), down("first"), down("usual")},
			want:    []string{"Hidden: 5 unavailable, e.g. \"usual\". Run with -vv to see them."},
		},
		{
			name:    "a tie goes to the earliest answer",
			methods: []methodProbe{down("first"), down("later"), down("first"), down("later")},
			want:    []string{"Hidden: 4 unavailable, e.g. \"first\". Run with -vv to see them."},
		},
		{
			name:    "a long answer ends at its last clause",
			methods: []methodProbe{down(rateLimitedDetail)},
			want: []string{
				"Hidden: 1 unavailable, e.g. \"unexpected HTTP status code received from server: 429 (Too Many Requests)…\". Run with -vv to see them.",
			},
		},
		{
			name:    "an answer without a message has nothing to quote",
			methods: []methodProbe{down(""), {Status: methodInconclusive, Code: codes.Unknown.String()}},
			want: []string{
				"Hidden: 1 inconclusive, e.g. Unknown. Run with -v to see them.",
				"Hidden: 1 unavailable. Run with -vv to see them.",
			},
		},
		{
			name: "an answer without a code quotes its message alone",
			methods: []methodProbe{
				{Status: methodInconclusive, Detail: "response matches the missing-method preflight"},
			},
			want: []string{
				"Hidden: 1 inconclusive, e.g. \"response matches the missing-method preflight\". Run with -v to see them.",
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := hiddenNotes(test.methods, test.verbose)
			if !slices.Equal(got, test.want) {
				t.Fatalf("hiddenNotes(verbose=%d) = %q, want %q", test.verbose, got, test.want)
			}
		})
	}
}

func TestShorten(t *testing.T) {
	const limit = 80
	for _, test := range []struct {
		name string
		text string
		want string
	}{
		{name: "short", text: "error reading from server: EOF", want: "error reading from server: EOF"},
		{name: "exactly the limit", text: strings.Repeat("a", limit), want: strings.Repeat("a", limit)},
		{
			name: "long, with a clause near the limit",
			text: rateLimitedDetail,
			want: "unexpected HTTP status code received from server: 429 (Too Many Requests)…",
		},
		{
			name: "long, with no clause to end at",
			text: strings.Repeat("a", limit) + "tail",
			want: strings.Repeat("a", limit) + "…",
		},
		{
			name: "long, ending at its first clause when the rest is one clause",
			text: "upstream connect error; reset reason: " + strings.Repeat("x", 90),
			want: "upstream connect error…",
		},
		{
			name: "multibyte characters are not split",
			text: strings.Repeat("é", limit) + "é",
			want: strings.Repeat("é", limit) + "…",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := shorten(test.text); got != test.want {
				t.Fatalf("shorten() = %q, want %q", got, test.want)
			}
		})
	}
}

func classified(errs ...error) []methodProbe {
	methods := make([]methodProbe, 0, len(errs))
	for _, err := range errs {
		methods = append(methods, classifyMethodProbe("/fixture.Service/Get", err, true))
	}
	return methods
}

func TestProbeTally(t *testing.T) {
	for _, test := range []struct {
		name    string
		methods []methodProbe
		want    string
	}{
		{name: "no probes", want: ""},
		{
			name: "every outcome",
			methods: classified(
				nil, nil,
				status.Error(codes.Unimplemented, "unknown method"),
				status.Error(codes.Unavailable, "unavailable"),
				errors.New("probe failed"),
			),
			want: "5 probes: 2 supported, 1 inconclusive, 1 unavailable, 1 unimplemented (hidden)",
		},
		{
			name:    "outcomes nobody hit are left out",
			methods: classified(status.Error(codes.Unimplemented, "unknown method"), context.DeadlineExceeded),
			want:    "2 probes: 1 inconclusive, 1 unimplemented (hidden)",
		},
		{
			name: "every bucket",
			methods: append(classified(nil, errors.New("probe failed"), status.Error(codes.Unavailable, "unavailable"), status.Error(codes.Unimplemented, "unknown method")),
				methodProbe{Status: methodAbsent, Code: codes.Unauthenticated.String(), Detail: "forbidden (via AWS)"},
				methodProbe{Status: methodAbsent, Code: codes.Unauthenticated.String(), Detail: "forbidden (via AWS)"}),
			want: "6 probes: 1 supported, 1 inconclusive, 1 unavailable, 2 answered like the missing-method control (hidden), e.g. Unauthenticated \"forbidden (via AWS)\", 1 unimplemented (hidden)",
		},
		{
			name: "answered like the missing-method control, with only a status to quote",
			methods: append(classified(nil, status.Error(codes.PermissionDenied, "role required")),
				methodProbe{Status: methodAbsent, Code: codes.Unknown.String()}),
			want: "3 probes: 1 supported, 1 inconclusive, 1 answered like the missing-method control (hidden), e.g. Unknown",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := probeTally(test.methods); got != test.want {
				t.Fatalf("probeTally() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestCommandVerboseFlagCountsRepetitions(t *testing.T) {
	for _, test := range []struct {
		flags []string
		want  int
	}{
		{flags: []string{"-v"}, want: 1},
		{flags: []string{"-vv"}, want: 2},
		{flags: []string{"-v", "-v"}, want: 2},
		{flags: []string{"--verbose", "--verbose"}, want: 2},
		{flags: []string{"--verbose=2"}, want: 2},
	} {
		t.Run(strings.Join(test.flags, " "), func(t *testing.T) {
			var output bytes.Buffer
			command := NewCommand()
			command.SetArgs(append([]string{"invalid.example:not-a-port"}, test.flags...))
			command.SetOut(&output)
			if err := command.Execute(); err != nil {
				t.Fatal(err)
			}
			if got, err := command.Flags().GetCount("verbose"); err != nil || got != test.want {
				t.Fatalf("--verbose count = %d, %v; want %d", got, err, test.want)
			}
		})
	}
}

func TestCommandFiltersResponsesThatMatchMissingMethodPreflight(t *testing.T) {
	listener := listenLoopback(t)
	const missing = "/fixture.MissingService/Get"
	observed := make(chan string, 8)
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		method, _ := grpc.MethodFromServerStream(stream)
		observed <- method
		if err := stream.RecvMsg(&healthpb.HealthCheckRequest{}); err != nil {
			return err
		}
		return stream.SendMsg(&healthpb.HealthCheckResponse{})
	}))
	healthpb.RegisterHealthServer(server, health.NewServer())
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()

	ok := methodProbe{Method: healthpb.Health_Check_FullMethodName, Status: methodSupported, Code: codes.OK.String()}
	for _, test := range []struct {
		name      string
		flags     []string
		want      []methodProbe
		wantCalls []string
	}{
		{name: "default", want: []methodProbe{ok}, wantCalls: []string{preflightMethod, missing}},
		{
			name: "verbose", flags: []string{"--verbose"},
			want: []methodProbe{
				{Method: missing, Status: methodInconclusive, Code: codes.OK.String(), Detail: "response matches the missing-method preflight"},
				ok,
			},
			wantCalls: []string{preflightMethod, missing},
		},
		{
			name: "concurrent", flags: []string{"--verbose", "--probe-concurrency", "4"},
			want: []methodProbe{
				{Method: missing, Status: methodInconclusive, Code: codes.OK.String(), Detail: "response matches the missing-method preflight"},
				ok,
			},
			wantCalls: []string{preflightMethod, missing},
		},
		{
			name: "disabled", flags: []string{"--no-probe-preflight"},
			want:      []methodProbe{{Method: missing, Status: methodSupported, Code: codes.OK.String()}, ok},
			wantCalls: []string{missing},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			command := NewCommand()
			args := []string{
				listener.Addr().String(), "--no-reflection", "--json",
				"--probe", missing + "," + healthpb.Health_Check_FullMethodName,
			}
			command.SetArgs(append(args, test.flags...))
			command.SetOut(&output)
			if err := command.Execute(); err != nil {
				t.Fatal(err)
			}
			var got result
			if err := json.Unmarshal(output.Bytes(), &got); err != nil {
				t.Fatalf("invalid JSON: %v (%q)", err, output.String())
			}
			if !got.GRPC || !slices.Equal(got.Methods, test.want) {
				t.Fatalf("unexpected result: %#v, want methods %#v", got, test.want)
			}
			var calls []string
			for len(observed) > 0 {
				calls = append(calls, <-observed)
			}
			if !slices.Equal(calls, test.wantCalls) {
				t.Fatalf("observed calls = %q, want %q", calls, test.wantCalls)
			}
		})
	}
}

func TestCommandPreflightUsesTimeoutBudget(t *testing.T) {
	listener := listenLoopback(t)
	var calls atomic.Int32
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		calls.Add(1)
		<-stream.Context().Done()
		return status.FromContextError(stream.Context().Err()).Err()
	}))
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()

	var output bytes.Buffer
	command := NewCommand()
	command.SetArgs([]string{
		listener.Addr().String(), "--no-reflection", "--json", "--verbose",
		"--probe", "/fixture.MissingService/Get", "--max-timeouts", "1", "--rpc-timeout", "250ms",
	})
	command.SetOut(&output)
	if err := command.Execute(); err != nil {
		t.Fatal(err)
	}
	var got result
	if err := json.Unmarshal(output.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON: %v (%q)", err, output.String())
	}
	if calls.Load() != 1 || got.TimedOutAttempts != 1 || got.StopReason != stopTimeoutLimit || len(got.Methods) != 0 {
		t.Fatalf("calls = %d, unexpected result: %#v", calls.Load(), got)
	}
}

// hangAfterFirstRPC starts a plaintext server that answers only its first RPC,
// which makes the target count as gRPC so that its probes are reported, and
// holds every later RPC until the client gives up. It returns the address and
// the number of calls received.
func hangAfterFirstRPC(t *testing.T) (string, *atomic.Int32) {
	t.Helper()
	listener := listenLoopback(t)
	var calls atomic.Int32
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		if calls.Add(1) == 1 {
			return status.Error(codes.InvalidArgument, "request field required")
		}
		<-stream.Context().Done()
		return status.FromContextError(stream.Context().Err()).Err()
	}))
	healthpb.RegisterHealthServer(server, health.NewServer())
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()
	return listener.Addr().String(), &calls
}

func probePaths(count int) []string {
	paths := make([]string, count)
	for index := range paths {
		paths[index] = fmt.Sprintf("/example.Service/P%d", index)
	}
	return paths
}

func TestCommandRunsProbesConcurrently(t *testing.T) {
	const count = 6
	paths := probePaths(count)
	listener := listenLoopback(t)
	var inFlight atomic.Int32
	allStarted := make(chan struct{})
	// The server holds every call until all of them overlap. Probed one at a
	// time they never overlap, so each times out until the limit stops the
	// target; all at once they release each other, answering earlier probes
	// last so that completion order differs from input order.
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		method, _ := grpc.MethodFromServerStream(stream)
		if inFlight.Add(1) == count {
			close(allStarted)
		}
		defer inFlight.Add(-1)
		select {
		case <-allStarted:
		case <-stream.Context().Done():
			return status.FromContextError(stream.Context().Err()).Err()
		}
		time.Sleep(time.Duration(count-slices.Index(paths, method)) * 10 * time.Millisecond)
		return status.Error(codes.InvalidArgument, "request field required")
	}))
	healthpb.RegisterHealthServer(server, health.NewServer())
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()

	for _, test := range []struct {
		name, concurrency, rpcTimeout, stopReason string
		wantGRPC                                  bool
		wantTimeouts                              int
	}{
		{name: "one at a time", concurrency: "1", rpcTimeout: "100ms", stopReason: stopTimeoutLimit, wantTimeouts: 5},
		{name: "all at once", concurrency: "6", rpcTimeout: "2s", wantGRPC: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			command := NewCommand()
			command.SetArgs([]string{
				listener.Addr().String(), "--no-reflection", "--no-probe-preflight", "--json", "--verbose",
				"--probe", strings.Join(paths, ","), "--probe-concurrency", test.concurrency,
				"--rpc-timeout", test.rpcTimeout,
			})
			command.SetOut(&output)
			if err := command.Execute(); err != nil {
				t.Fatal(err)
			}
			var got result
			if err := json.Unmarshal(output.Bytes(), &got); err != nil {
				t.Fatalf("invalid JSON: %v (%q)", err, output.String())
			}
			if got.GRPC != test.wantGRPC || got.TimedOutAttempts != test.wantTimeouts ||
				got.StopReason != test.stopReason {
				t.Fatalf("unexpected result: %#v", got)
			}
			if !test.wantGRPC {
				return
			}
			if len(got.Methods) != count {
				t.Fatalf("reported %d probes, want %d: %#v", len(got.Methods), count, got.Methods)
			}
			for index, probe := range got.Methods {
				if probe.Method != paths[index] || probe.Status != methodInconclusive ||
					probe.Code != codes.InvalidArgument.String() {
					t.Fatalf("probe %d = %#v, want %s inconclusive [%s] in input order", index, probe, paths[index], codes.InvalidArgument)
				}
			}
		})
	}
}

func TestCommandStopsLaunchingProbesAtTimeoutLimit(t *testing.T) {
	const answered = 1 // The first RPC is answered and is not a timeout.
	target, calls := hangAfterFirstRPC(t)
	// In every case each call after the answered one is a probe that times out,
	// and each is reported.
	for _, test := range []struct {
		name, concurrency, limit string
		flags                    []string
		probes                   int
		wantCalls                [2]int32
		maxElapsed               time.Duration
	}{
		{name: "by the probes in flight", concurrency: "8", limit: "1", probes: 20, wantCalls: [2]int32{9, 9}},
		{name: "by later probes", concurrency: "4", limit: "6", flags: []string{"--json"}, probes: 20, wantCalls: [2]int32{9, 10}},
		// One probe is in flight while the other workers wait for a rate slot
		// 100ms after its timeout. They abandon their slots instead of waiting.
		{
			name: "while others wait for a rate slot", concurrency: "8", limit: "1", probes: 5,
			flags: []string{"--json", "--target-rate", "5"}, wantCalls: [2]int32{2, 2}, maxElapsed: 1800 * time.Millisecond,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls.Store(0)
			var output bytes.Buffer
			command := NewCommand()
			args := []string{
				target, "--no-reflection", "--no-probe-preflight", "--verbose",
				"--probe", strings.Join(probePaths(test.probes), ","), "--probe-concurrency", test.concurrency,
				"--max-timeouts", test.limit, "--rpc-timeout", "100ms",
			}
			args = append(args, test.flags...)
			command.SetArgs(args)
			command.SetOut(&output)
			start := time.Now()
			if err := command.Execute(); err != nil {
				t.Fatal(err)
			}
			if elapsed := time.Since(start); test.maxElapsed > 0 && elapsed > test.maxElapsed {
				t.Fatalf("scan took %v, want under %v: waiting probes should stop at the timeout limit", elapsed, test.maxElapsed)
			}
			received := calls.Load()
			if received < test.wantCalls[0] || received > test.wantCalls[1] {
				t.Fatalf("server received %d calls, want %d to %d", received, test.wantCalls[0], test.wantCalls[1])
			}
			if !slices.Contains(test.flags, "--json") {
				// Probes already in flight are still reported, and the note names the limit.
				if text := output.String(); strings.Count(text, "[DeadlineExceeded]: timed out") != int(received-answered) ||
					!strings.Contains(text, "RPC timeout limit of "+test.limit+" reached") {
					t.Fatalf("unexpected human output: %q", text)
				}
				return
			}
			var got result
			if err := json.Unmarshal(output.Bytes(), &got); err != nil {
				t.Fatalf("invalid JSON: %v (%q)", err, output.String())
			}
			if len(got.Methods) != int(received) || got.TimedOutAttempts != int(received-answered) ||
				got.StopReason != stopTimeoutLimit {
				t.Fatalf("server received %d calls, unexpected result: %#v", received, got)
			}
		})
	}
}

func TestCommandReportsTargetDeadlineForConcurrentProbes(t *testing.T) {
	target, calls := hangAfterFirstRPC(t)
	var output bytes.Buffer
	command := NewCommand()
	command.SetArgs([]string{
		target, "--no-reflection", "--no-probe-preflight", "--json", "--verbose",
		"--probe", strings.Join(probePaths(20), ","), "--probe-concurrency", "8",
		"--timeout", "300ms", "--rpc-timeout", "5s",
	})
	command.SetOut(&output)
	if err := command.Execute(); err != nil {
		t.Fatal(err)
	}
	var got result
	if err := json.Unmarshal(output.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON: %v (%q)", err, output.String())
	}
	// Eight probes are in flight when the deadline ends them together. They count
	// once toward the default limit of five, so the deadline is what stopped the target.
	if received := calls.Load(); received != 9 || got.TimedOutAttempts != 8 ||
		len(got.Methods) != 9 || got.StopReason != stopTargetDeadline {
		t.Fatalf("server received %d calls, unexpected result: %#v", received, got)
	}
}

func TestCommandPacesConcurrentProbes(t *testing.T) {
	const count = 8
	listener := listenLoopback(t)
	starts := make(chan time.Time, count)
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, _ grpc.ServerStream) error {
		starts <- time.Now()
		return status.Error(codes.InvalidArgument, "request field required")
	}))
	healthpb.RegisterHealthServer(server, health.NewServer())
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()

	var output bytes.Buffer
	command := NewCommand()
	command.SetArgs([]string{
		listener.Addr().String(), "--no-reflection", "--no-probe-preflight", "--json", "--verbose",
		"--probe", strings.Join(probePaths(count), ","), "--probe-concurrency", "8", "--target-rate", "50",
	})
	command.SetOut(&output)
	if err := command.Execute(); err != nil {
		t.Fatal(err)
	}
	var got result
	if err := json.Unmarshal(output.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON: %v (%q)", err, output.String())
	}
	if !got.GRPC || len(got.Methods) != count {
		t.Fatalf("unexpected result: %#v", got)
	}
	previous := <-starts
	for range count - 1 {
		next := <-starts
		if gap := next.Sub(previous); gap < 15*time.Millisecond {
			t.Fatalf("probes started %v apart under --target-rate 50, want at least the 20ms interval", gap)
		}
		previous = next
	}
}

func TestRPCBudgetCountsDeadlineCutOnceTowardLimit(t *testing.T) {
	expired, cancel := context.WithTimeout(context.Background(), 0)
	defer cancel()
	budget := rpcBudget{limit: 2}
	for range 2 {
		budget.record(expired, context.DeadlineExceeded)
	}
	if budget.reached() || budget.timeouts.Load() != 2 {
		t.Fatalf("reached() = %t after %d timeouts cut short by the target deadline, want the limit of 2 unmet",
			budget.reached(), budget.timeouts.Load())
	}
	budget.record(context.Background(), context.DeadlineExceeded)
	if !budget.reached() || budget.timeouts.Load() != 3 {
		t.Fatalf("reached() = %t after %d timeouts, want the limit of 2 reached",
			budget.reached(), budget.timeouts.Load())
	}
	budget.record(context.Background(), errors.New("connection refused"))
	if budget.timeouts.Load() != 3 {
		t.Fatalf("timeouts = %d after a non-timeout error, want 3", budget.timeouts.Load())
	}
}

func TestCommandDefaultsToSequentialProbes(t *testing.T) {
	if got := NewCommand().Flags().Lookup("probe-concurrency").DefValue; got != "1" {
		t.Fatalf("--probe-concurrency default = %q, want 1", got)
	}
}

func TestCommandCountsReflectionTimeoutsAcrossTransports(t *testing.T) {
	listener := listenLoopback(t) // Leave connection attempts waiting for a handshake.
	for _, test := range []struct {
		name, targetTimeout, rpcTimeout, stopReason string
		wantTimeouts                                int
	}{
		{name: "both transports without target deadline", targetTimeout: "0", rpcTimeout: "50ms", stopReason: stopTimeoutLimit, wantTimeouts: 2},
		{name: "target deadline", targetTimeout: "50ms", rpcTimeout: "2s", stopReason: stopTargetDeadline, wantTimeouts: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			command := NewCommand()
			command.SetArgs([]string{
				listener.Addr().String(), "--verbose", "--json", "--max-timeouts", "2",
				"--timeout", test.targetTimeout, "--rpc-timeout", test.rpcTimeout,
			})
			command.SetOut(&output)
			if err := command.Execute(); err != nil {
				t.Fatal(err)
			}
			var got result
			if err := json.Unmarshal(output.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if got.GRPC || got.TimedOutAttempts != test.wantTimeouts || got.StopReason != test.stopReason {
				t.Fatalf("unexpected stalled target result: %#v", got)
			}
			if strings.Contains(got.Error, "Plain:") != (test.wantTimeouts == 2) {
				t.Fatalf("unexpected transport attempts: %q", got.Error)
			}
		})
	}
}

func TestCommandDefaultsToNoTargetDeadline(t *testing.T) {
	if got := NewCommand().Flags().Lookup("timeout").DefValue; got != "0s" {
		t.Fatalf("--timeout default = %q, want 0s", got)
	}
}

func TestRateWaitCountsTowardTargetDeadlineWithoutCountingAsRPCTimeout(t *testing.T) {
	first := listenLoopback(t)
	second := listenLoopback(t)
	for _, test := range []struct {
		name    string
		flag    string
		targets []string
	}{
		{name: "per target across transports", flag: "--target-rate", targets: []string{first.Addr().String()}},
		{name: "shared across targets", flag: "--global-rate", targets: []string{first.Addr().String(), second.Addr().String()}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			command := NewCommand()
			args := []string{
				"--concurrency", "2", "--timeout", "250ms", "--rpc-timeout", "50ms",
				"--json", "--verbose", test.flag, "1",
			}
			command.SetArgs(append(args, test.targets...))
			command.SetOut(&output)
			if err := command.Execute(); err != nil {
				t.Fatal(err)
			}
			decoder := json.NewDecoder(&output)
			totalTimeouts := 0
			for _, target := range test.targets {
				var got result
				if err := decoder.Decode(&got); err != nil {
					t.Fatal(err)
				}
				if got.Target != target || got.StopReason != stopTargetDeadline || len(got.Methods) != 0 {
					t.Fatalf("unexpected rate-limited result: %#v", got)
				}
				totalTimeouts += got.TimedOutAttempts
			}
			if totalTimeouts != 1 {
				t.Fatalf("timed-out RPCs = %d, want 1 across %v", totalTimeouts, test.targets)
			}
		})
	}
}

func TestCommandRejectsInvalidTimeoutOptions(t *testing.T) {
	for _, flags := range [][]string{
		{"--rpc-timeout", "0s"}, {"--max-timeouts", "-1"}, {"--target-rate", "-1"}, {"--global-rate", "-1"},
		{"--probe-concurrency", "0"}, {"--probe-concurrency", "-1"},
	} {
		command := NewCommand()
		command.SetArgs(flags)
		if err := command.Execute(); err == nil || !strings.Contains(err.Error(), flags[0]+" must") {
			t.Fatalf("Execute(%v) error = %v, want flag validation failure", flags, err)
		}
	}
}

func TestCommandNoReflectionRequiresProbe(t *testing.T) {
	command := NewCommand()
	command.SetArgs([]string{"--no-reflection"})
	if err := command.Execute(); err == nil || !strings.Contains(err.Error(), "--no-reflection requires at least one method path via --probe or --probe-file") {
		t.Fatalf("Execute() error = %v, want missing probe error", err)
	}
}

func TestCommandRejectsMissingOrBlankProbeFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "probes.txt")
	command := NewCommand()
	command.SetArgs([]string{"--probe-file", path})
	if err := command.Execute(); !errors.Is(err, os.ErrNotExist) || !strings.Contains(err.Error(), path) {
		t.Fatalf("Execute() error = %v, want missing file error for %s", err, path)
	}

	if err := os.WriteFile(path, []byte("# No methods\n\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	command = NewCommand()
	command.SetArgs([]string{"--no-reflection", "--probe-file", path})
	if err := command.Execute(); err == nil || !strings.Contains(err.Error(), "requires at least one method path") {
		t.Fatalf("Execute() error = %v, want missing probe error", err)
	}
}

func TestCommandReportsInvalidTargetWithoutVerbose(t *testing.T) {
	var output bytes.Buffer
	command := NewCommand()
	command.SetArgs([]string{"invalid.example:not-a-port", "--json"})
	command.SetOut(&output)
	command.SetErr(&output)
	if err := command.Execute(); err != nil {
		t.Fatal(err)
	}

	var got result
	if err := json.Unmarshal(output.Bytes(), &got); err != nil {
		t.Fatalf("json.Unmarshal() error = %v, output = %q", err, output.String())
	}
	if got.Target != "invalid.example:not-a-port" || got.Error == "" {
		t.Fatalf("invalid target result = %#v", got)
	}
}

func TestHumanMethodProbeStatus(t *testing.T) {
	const method = "/demo.v1.DemoService/WhoAmI"
	for _, test := range []struct {
		name string
		err  error
		want string
	}{
		{name: "success", want: "OK"},
		{name: "missing credentials", err: status.Error(codes.Unauthenticated, "missing authorization header"), want: "inconclusive [Unauthenticated]: missing authorization header"},
		{name: "insufficient permissions", err: status.Error(codes.PermissionDenied, "role required"), want: "inconclusive [PermissionDenied]: role required"},
		{name: "ambiguous", err: status.Error(codes.Unknown, ""), want: "inconclusive [Unknown]"},
		{name: "missing request field", err: status.Error(codes.InvalidArgument, "endpoint ID not set"), want: "inconclusive [InvalidArgument]: endpoint ID not set"},
		{name: "absent", err: status.Error(codes.Unimplemented, "unknown method")},
		{name: "unavailable", err: status.Error(codes.Unavailable, "service temporarily unavailable")},
		{name: "HTML block page", err: status.Error(codes.PermissionDenied, htmlBlockPage), want: "inconclusive [PermissionDenied]: received an HTML error page"},
		{name: "no status code", err: errors.New("probe failed"), want: "inconclusive: probe failed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			item := result{
				Target: "grpc.example:50051", Scheme: "Plain", GRPC: true,
				Methods: []methodProbe{classifyMethodProbe(method, test.err, true)},
			}
			if err := writeResult(&output, json.NewEncoder(&output), item, false, 1); err != nil {
				t.Fatal(err)
			}
			if test.want == "" && strings.Contains(output.String(), method) {
				t.Fatalf("hidden method appears in human output: %q", output.String())
			}
			if want := method + " → " + test.want; test.want != "" && !strings.Contains(output.String(), want) {
				t.Fatalf("human output = %q, want line containing %q", output.String(), want)
			}
			if strings.Contains(output.String(), htmlBlockPage) {
				t.Fatalf("human output contains the HTML body: %q", output.String())
			}
			output.Reset()
			if err := writeResult(&output, json.NewEncoder(&output), item, false, 0); err != nil {
				t.Fatal(err)
			}
			if shown := strings.Contains(output.String(), method); shown != (test.err == nil) {
				t.Fatalf("unexpected default human output: %q", output.String())
			}
		})
	}
}

func TestTimeoutVisibility(t *testing.T) {
	const method = "/demo.v1.DemoService/Slow"
	item := result{
		Target: "grpc.example:50051", Scheme: "Plain", GRPC: true,
		Methods:          []methodProbe{classifyMethodProbe(method, context.DeadlineExceeded, true)},
		TimedOutAttempts: 8, // In flight when the limit was reached.
		StopReason:       stopTimeoutLimit,
		timeoutLimit:     1,
	}
	for _, verbose := range []int{0, 1} {
		var human bytes.Buffer
		if err := writeResult(&human, json.NewEncoder(&human), item, false, verbose); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(human.String(), "RPC timeout limit of 1 reached") ||
			strings.Contains(human.String(), method) != (verbose > 0) ||
			(verbose > 0 && !strings.Contains(human.String(), method+" → inconclusive [DeadlineExceeded]: timed out")) {
			t.Fatalf("human output (verbose=%d) = %q", verbose, human.String())
		}

		var output bytes.Buffer
		if err := writeResult(&output, json.NewEncoder(&output), item, true, verbose); err != nil {
			t.Fatal(err)
		}
		var got result
		if err := json.Unmarshal(output.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(output.String(), `\u001b[`) || got.TimedOutAttempts != 8 ||
			got.StopReason != stopTimeoutLimit || (len(got.Methods) > 0) != (verbose > 0) {
			t.Fatalf("JSON output (verbose=%d) = %q", verbose, output.String())
		}
		if verbose > 0 && got.Methods[0] != item.Methods[0] {
			t.Fatalf("JSON deadline probe = %#v", got.Methods[0])
		}
	}
}

func TestHumanOutputIncludesANSIColors(t *testing.T) {
	var output bytes.Buffer
	item := result{
		Target: "grpc.example:50051", Scheme: "Plain", GRPC: true,
		Services: []string{"example.Service"},
	}
	if err := writeResult(&output, json.NewEncoder(&output), item, false, 0); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "\x1b[") {
		t.Fatalf("human output does not contain ANSI colors: %q", output.String())
	}
}
