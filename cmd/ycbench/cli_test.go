package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	s "github.com/OraCache/oracache/gen/sharding/v1"
	"google.golang.org/grpc"
)

type testCP struct {
	s.UnimplementedShardAdminServer
}

func (testCP) GetConfig(context.Context, *s.GetConfigRequest) (*s.Topology, error) {
	return testTopology(), nil
}

func TestCLILateRunReportsBeforeFailure(t *testing.T) {
	const child = "YCBENCH_TEST_MAIN"
	if os.Getenv(child) == "1" {
		os.Args = append(os.Args[:1], flag.Args()...)
		flag.CommandLine = flag.NewFlagSet("ycbench", flag.ExitOnError)
		main()
		os.Exit(0)
	}

	n := testNodes(10)
	n["cp"] = "127.0.0.110"
	l, err := net.Listen("tcp4", n["cp"]+":28081")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	s.RegisterShardAdminServer(server, testCP{})
	go server.Serve(l)
	t.Cleanup(server.Stop)
	cfg := filepath.Join(t.TempDir(), "nodes.json")
	raw, err := json.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg, raw, 0600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCLILateRunReportsBeforeFailure$", "--", "-config", cfg,
		"-phase", "b", "-gateways", "8", "-workers", "7", "-worker", "6", "-start", "1", "-keys", "10000000", "-seconds", "60")
	cmd.Env = append(os.Environ(), child+"=1")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(string(out), "errors or unsent") {
		t.Fatalf("exit=%v output=%q", err, out)
	}
	for _, part := range []string{" b worker=6 gateway=all-b seed=980 start_ns=1000000000 ", " GET planned=428520 success=0 ", " PUT planned=85680 success=0 "} {
		if !strings.Contains(string(out), part) {
			t.Fatalf("missing summary text %q", part)
		}
	}
	gate := regexp.MustCompile(`^gw([2-8])?-b$`)
	seen := make(map[[3]any]bool)
	totals := make(map[string]int)
	for _, line := range strings.Split(string(out), "\n") {
		if raw, found := strings.CutPrefix(line, "PAIR "); found {
			var r pair
			if err := json.Unmarshal([]byte(raw), &r); err != nil {
				t.Fatal(err)
			}
			k := [3]any{r.Gateway, r.Op, r.Second}
			if seen[k] || !gate.MatchString(r.Gateway) || r.Region != "b" || r.Worker != 6 || r.Second < 0 || r.Second >= 60 ||
				(r.Op != "GET" && r.Op != "PUT") || r.OK != 0 || r.Failed != 0 || r.Deadline != 0 || r.Planned != r.Unsent {
				t.Fatal(r)
			}
			seen[k] = true
			totals[r.Op] += r.Planned
		}
	}
	if len(seen) != 8*2*60 || totals["GET"] != 428520 || totals["PUT"] != 85680 {
		t.Fatalf("got %d PAIR rows, totals=%v", len(seen), totals)
	}
}
