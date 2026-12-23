package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"sort"
	"strconv"
	"sync"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func key(i int) string      { return "bench-" + strconv.Itoa(i) }
func value(k string) []byte { v := make([]byte, 10000); copy(v, k); return v }
func get(ctx context.Context, c pb.CacheGatewayClient, k string) (string, error) {
	r, err := c.Get(ctx, &pb.GetRequest{Key: k})
	if err != nil {
		return "", err
	}
	if r.GetStatus() != pb.GetStatus_GET_STATUS_HIT {
		return "", fmt.Errorf("%s", r.GetStatus())
	}
	if !bytes.Equal(r.Data, value(k)) {
		return "", fmt.Errorf("wrong_value")
	}
	return r.GetServedBy().GetInstance(), nil
}
func put(ctx context.Context, c pb.CacheGatewayClient, k string, seed bool) error {
	req := &pb.PutRequest{Key: k, Data: value(k)}
	if seed {
		req.ExpectedRev = new(uint64)
	}
	r, err := c.Put(ctx, req)
	if err != nil {
		return err
	}
	if r.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		return fmt.Errorf("%s", r.GetStatus())
	}
	return nil
}
func warm(c pb.CacheGatewayClient, n int) {
	start := time.Now()
	for base := 0; base < n; base += 384 {
		var wg sync.WaitGroup
		end := min(n, base+384)
		for i := base; i < end; i++ {
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				for {
					err := put(ctx, c, key(i), true)
					if err == nil {
						return
					}
					if status.Code(err) != codes.ResourceExhausted || ctx.Err() != nil {
						log.Fatalf("warm batch=%d key=%d: %v", base, i, err)
					}
					time.Sleep(50 * time.Millisecond)
				}
			})
		}
		wg.Wait()
		if end == n || end%96000 == 0 {
			log.Printf("warm keys=%d elapsed=%s", end, time.Since(start))
		}
	}
}

type sample struct {
	us       int64
	err      string
	deadline bool
}
type stats struct {
	OK, Unsent, UnsentLimit, UnsentLate int
	Errors                              map[string]int
	P50, P99                            int64
}

func summary(out []sample) stats {
	s := stats{Errors: map[string]int{}}
	a := make([]int64, 0, len(out))
	for _, r := range out {
		switch r.err {
		case "":
			a = append(a, r.us)
		case "unsent_limit":
			s.UnsentLimit++
			s.Unsent++
		case "unsent_late":
			s.UnsentLate++
			s.Unsent++
		default:
			s.Errors[r.err]++
		}
	}
	sort.Slice(a, func(i, j int) bool { return a[i] < a[j] })
	s.OK = len(a)
	if s.OK > 0 {
		s.P50 = a[(s.OK*50-1)/100]
		s.P99 = a[(s.OK*99-1)/100]
	}
	return s
}

const gets = 10000 // Legacy per-worker GET/s.

var ops = [2]string{"GET", "PUT"}

type loadPlan struct {
	gateways, workers, worker int
	rates                     [2]int
}

func (p loadPlan) shares() (counts [2]int) {
	for op, rate := range p.rates {
		counts[op] = rate / p.workers
		if p.worker < rate%p.workers {
			counts[op]++
		}
	}
	return counts
}

func (p loadPlan) slots(second int, visit func(op, ordinal, gateway, slot int)) {
	rate := p.rates[0] + p.rates[1]
	counts := p.shares()
	var next, phase, tail [2]int
	for op, n := range p.rates {
		next[op] = p.worker
		phase[op] = second*max(1, n%p.gateways) + op
		tail[op] = p.worker*(n/p.workers) + min(p.worker, n%p.workers)
	}
	var ordinal [2]int
	for ordinal != counts {
		// Merge this worker's strided GET and PUT ordinals on the regional slot clock.
		read, write := rate, rate
		if ordinal[0] < counts[0] {
			read = next[0] * rate / p.rates[0]
		}
		if ordinal[1] < counts[1] {
			write = ((next[1]+1)*rate - 1) / p.rates[1]
		}
		op, slot := 0, read
		if write < read {
			op, slot = 1, write
		}
		i := ordinal[op]
		offset := p.worker
		// Stagger full cycles by worker; the remaining slots share one regional rotation.
		if i >= counts[op]-counts[op]%p.gateways {
			offset = tail[op]
		}
		visit(op, i, (phase[op]+i+offset)%p.gateways, slot)
		ordinal[op]++
		next[op] += p.workers
	}
}

func traceKey(seed int64, slot, n int) string {
	// The region and absolute planned slot, not the gateway or worker, fix the key.
	return key(int(rand.NewPCG(uint64(seed), uint64(slot)).Uint64() % uint64(n)))
}

func measure(clients []pb.CacheGatewayClient, p loadPlan, n, sec int, seed int64, start time.Time) (out [2][]sample) {
	rate := p.rates[0] + p.rates[1]
	counts := p.shares()
	for op, count := range counts {
		out[op] = make([]sample, sec*count)
	}
	limit := make(chan struct{}, 16384)
	var wg sync.WaitGroup
	for second := range sec {
		p.slots(second, func(op, ordinal, gateway, slot int) {
			row := &out[op][second*counts[op]+ordinal]
			due := start.Add(time.Duration(second)*time.Second + time.Second*time.Duration(slot)/time.Duration(rate))
			time.Sleep(time.Until(due))
			select {
			case limit <- struct{}{}:
			default:
				row.err = "unsent_limit"
				return
			}
			wg.Go(func() {
				defer func() { <-limit }()
				if time.Since(due) > 100*time.Millisecond {
					row.err = "unsent_late"
					return
				}
				ctx, cancel := context.WithDeadline(context.Background(), due.Add(time.Second))
				defer cancel()
				k := traceKey(seed, second*rate+slot, n)
				c := clients[gateway]
				var err error
				if op == 1 {
					err = put(ctx, c, k, false)
				} else {
					_, err = get(ctx, c, k)
				}
				row.us = time.Since(due).Microseconds()
				if err != nil {
					st, ok := status.FromError(err)
					if !ok {
						st = status.FromContextError(err)
					}
					if ok || st.Code() != codes.Unknown {
						row.err = fmt.Sprintf("%s:%q", st.Code(), st.Message())
						row.deadline = st.Code() == codes.DeadlineExceeded
					} else {
						row.err = err.Error()
					}
				}
			})
		})
	}
	wg.Wait()
	return out
}

type pair struct {
	Gateway  string `json:"gateway"`
	Worker   int    `json:"worker"`
	Region   string `json:"region"`
	Op       string `json:"op"`
	Second   int    `json:"second"`
	Planned  int    `json:"planned"`
	OK       int    `json:"ok"`
	Failed   int    `json:"failed"`
	Unsent   int    `json:"unsent"`
	Deadline int    `json:"deadline"`
}

func writePairs(w io.Writer, names []string, region string, worker int, p loadPlan, sec int, out [2][]sample) error {
	enc := json.NewEncoder(w)
	counts := p.shares()
	for second := range sec {
		rows := make([][2]pair, len(names))
		p.slots(second, func(op, ordinal, gateway, _ int) {
			row := &rows[gateway][op]
			row.Planned++
			s := out[op][second*counts[op]+ordinal]
			switch s.err {
			case "":
				row.OK++
			case "unsent_late", "unsent_limit":
				row.Unsent++
			default:
				row.Failed++
				if s.deadline {
					row.Deadline++
				}
			}
		})
		for i, byOp := range rows {
			for op, row := range byOp {
				row.Gateway, row.Worker, row.Region, row.Op, row.Second = names[i], worker, region, ops[op], second
				if _, err := io.WriteString(w, "PAIR "); err != nil {
					return err
				}
				if err := enc.Encode(row); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
