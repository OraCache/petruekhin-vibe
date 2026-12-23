package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRatioMatrix(t *testing.T) {
	rates := [2]int{50000, 10000}
	for _, arm := range [][2]int{{5, 5}, {10, 5}, {8, 7}, {7, 8}, {5, 10}} {
		g, w := arm[0], arm[1]
		t.Run(fmt.Sprintf("%dG-%dW", g, w), func(t *testing.T) {
			seen := make([]bool, 60000)
			for second := range 60 {
				clear(seen)
				var regional, first [10][2]int
				for i := range w {
					p := loadPlan{gateways: g, workers: w, worker: i, rates: rates}
					var worker [10][2]int
					var count [2]int
					last := -1
					p.slots(second, func(op, ordinal, gateway, slot int) {
						if slot <= last || slot >= len(seen) || seen[slot] || ordinal != count[op] || (op == 1) != (slot%6 == 5) {
							t.Fatalf("worker=%d second=%d op=%d ordinal=%d slot=%d", i, second, op, ordinal, slot)
						}
						last, seen[slot] = slot, true
						count[op]++
						worker[gateway][op]++
						regional[gateway][op]++
						if ordinal == 0 {
							first[gateway][op]++
						}
					})
					for op, rate := range rates {
						want := rate / w
						if i < rate%w {
							want++
						}
						if count[op] != want {
							t.Fatalf("worker=%d op=%d count=%d want=%d", i, op, count[op], want)
						}
						for j := range g {
							if got := worker[j][op]; got < want/g || got > (want+g-1)/g {
								t.Fatalf("worker=%d gateway=%d op=%d count=%d for share=%d", i, j, op, got, want)
							}
						}
					}
				}
				for i, ok := range seen {
					if !ok {
						t.Fatalf("missing regional second=%d slot=%d", second, i)
					}
				}
				for j := range g {
					for op, rate := range rates {
						if got := regional[j][op]; got < rate/g || got > (rate+g-1)/g {
							t.Fatalf("regional gateway=%d op=%d count=%d rate=%d", j, op, got, rate)
						}
						if got := first[j][op]; got < w/g || got > (w+g-1)/g {
							t.Fatalf("worker cycles align: gateway=%d op=%d workers=%d", j, op, got)
						}
					}
				}
			}
		})
	}
}

func TestPairs(t *testing.T) {
	p := loadPlan{gateways: 3, workers: 2, worker: 1, rates: [2]int{10, 4}}
	out := [2][]sample{
		{{}, {err: "miss"}, {err: "deadline", deadline: true}, {err: "unsent_late"}, {}, {}, {}, {}, {}, {}},
		{{err: "unsent_limit"}, {}, {}, {}},
	}
	var b bytes.Buffer
	if err := writePairs(&b, []string{"gw-b", "gw2-b", "gw3-b"}, "b", 1, p, 2, out); err != nil {
		t.Fatal(err)
	}
	var totals [2][5]int
	seen := make(map[[3]string]bool)
	for _, line := range strings.Split(strings.TrimSpace(b.String()), "\n") {
		raw, ok := strings.CutPrefix(line, "PAIR ")
		if !ok {
			t.Fatal(line)
		}
		var r map[string]any
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			t.Fatal(err)
		}
		if len(r) != 10 || r["region"] != "b" || r["worker"] != float64(1) {
			t.Fatal(r)
		}
		switch r["gateway"] {
		case "gw-b", "gw2-b", "gw3-b":
		default:
			t.Fatal(r)
		}
		op := 0
		switch r["op"] {
		case "GET":
		case "PUT":
			op = 1
		default:
			t.Fatal(r)
		}
		if r["second"] != float64(0) && r["second"] != float64(1) {
			t.Fatal(r)
		}
		k := [3]string{r["gateway"].(string), r["op"].(string), fmt.Sprint(r["second"])}
		if seen[k] {
			t.Fatalf("duplicate %v", k)
		}
		seen[k] = true
		var counters [5]int
		for i, field := range []string{"planned", "ok", "failed", "unsent", "deadline"} {
			v, ok := r[field].(float64)
			if !ok || v < 0 || v != float64(int(v)) {
				t.Fatal(r)
			}
			counters[i] = int(v)
			totals[op][i] += int(v)
		}
		if counters[0] != counters[1]+counters[2]+counters[3] || counters[4] > counters[2] {
			t.Fatal(r)
		}
	}
	if len(seen) != 12 || totals != [2][5]int{{10, 7, 2, 1, 1}, {4, 3, 0, 1, 0}} {
		t.Fatalf("%d rows, totals=%v\n%s", len(seen), totals, b.String())
	}
}

type recordingGateway struct {
	testGateway
	record func(context.Context, string, string)
}

func (g *recordingGateway) Get(ctx context.Context, r *pb.GetRequest, opts ...grpc.CallOption) (*pb.GetResponse, error) {
	g.record(ctx, "GET", r.Key)
	return g.testGateway.Get(ctx, r, opts...)
}

func (g *recordingGateway) Put(ctx context.Context, r *pb.PutRequest, opts ...grpc.CallOption) (*pb.PutResponse, error) {
	g.record(ctx, "PUT", r.Key)
	return g.testGateway.Put(ctx, r, opts...)
}

func TestRegionalKeyTrace(t *testing.T) {
	trace := func(g, w int, seed int64) map[time.Duration]string {
		const reads, writes, seconds = 73, 19, 2
		calls := make(map[time.Duration]string)
		synctest.Test(t, func(t *testing.T) {
			start := time.Now().Add(time.Second)
			var mu sync.Mutex
			clients := make([]pb.CacheGatewayClient, g)
			for i := range clients {
				clients[i] = &recordingGateway{record: func(ctx context.Context, op, k string) {
					d, ok := ctx.Deadline()
					if !ok {
						t.Error("missing RPC deadline")
					}
					slot := d.Sub(start) - time.Second
					mu.Lock()
					defer mu.Unlock()
					if _, ok := calls[slot]; ok {
						t.Errorf("duplicate slot %s", slot)
					}
					calls[slot] = op + " " + k
				}}
			}
			var wg sync.WaitGroup
			for i := range w {
				wg.Go(func() {
					p := loadPlan{gateways: g, workers: w, worker: i, rates: [2]int{reads, writes}}
					measure(clients, p, 10000000, seconds, seed, start)
				})
			}
			wg.Wait()
		})
		if len(calls) != (reads+writes)*seconds {
			t.Fatalf("got %d calls", len(calls))
		}
		return calls
	}
	a := trace(5, 5, 970)
	if !maps.Equal(a, trace(8, 7, 970)) || maps.Equal(a, trace(5, 5, 980)) {
		t.Fatal("trace must change with region seed, not gateway or worker count")
	}
}

type deadlineGateway struct{ pb.CacheGatewayClient }

func (deadlineGateway) Get(context.Context, *pb.GetRequest, ...grpc.CallOption) (*pb.GetResponse, error) {
	return nil, context.DeadlineExceeded
}

func (deadlineGateway) Put(context.Context, *pb.PutRequest, ...grpc.CallOption) (*pb.PutResponse, error) {
	return nil, status.Error(codes.DeadlineExceeded, "timeout")
}

func TestRPCDeadlinesAgreeInPairAndSummary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := loadPlan{gateways: 1, workers: 1, rates: [2]int{1, 1}}
		out := measure([]pb.CacheGatewayClient{deadlineGateway{}}, p, 1, 1, 970, time.Now())
		var b bytes.Buffer
		if err := writePairs(&b, []string{"gw-a"}, "a", 0, p, 1, out); err != nil {
			t.Fatal(err)
		}
		for op, msg := range []string{"context deadline exceeded", "timeout"} {
			s := summary(out[op])
			if s.Errors[fmt.Sprintf("DeadlineExceeded:%q", msg)] != 1 {
				t.Fatal(s)
			}
		}
		if strings.Count(b.String(), `"failed":1,"unsent":0,"deadline":1`) != 2 {
			t.Fatal(b.String())
		}
	})
}
