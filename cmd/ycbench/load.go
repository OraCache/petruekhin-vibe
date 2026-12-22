package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"math/rand"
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
	us  int64
	err string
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

const gets = 10000

func measure(clients []pb.CacheGatewayClient, n, sec, puts int, seed int64, start time.Time) (stats, stats) {
	rate := gets + puts
	reads, writes := make([]sample, sec*gets), make([]sample, sec*puts)
	limit := make(chan struct{}, 16384)
	rng := rand.New(rand.NewSource(seed))
	var wg sync.WaitGroup
	// Accumulate fractional PUT slots to spread non-integral ratios evenly.
	credit, written := 0, 0
	for i := range sec * rate {
		c := clients[i%len(clients)]
		credit += puts
		write := credit >= rate
		var row *sample
		if write {
			credit -= rate
			row = &writes[written]
			written++
		} else {
			row = &reads[i-written]
		}
		due := start.Add(time.Second * time.Duration(i) / time.Duration(rate))
		time.Sleep(time.Until(due))
		k := key(rng.Intn(n))
		select {
		case limit <- struct{}{}:
		default:
			row.err = "unsent_limit"
			continue
		}
		wg.Go(func() {
			defer func() { <-limit }()
			if time.Since(due) > 100*time.Millisecond {
				row.err = "unsent_late"
				return
			}
			ctx, cancel := context.WithDeadline(context.Background(), due.Add(time.Second))
			defer cancel()
			var err error
			if write {
				err = put(ctx, c, k, false)
			} else {
				_, err = get(ctx, c, k)
			}
			row.us = time.Since(due).Microseconds()
			if err != nil {
				if st, ok := status.FromError(err); ok {
					row.err = fmt.Sprintf("%s:%q", st.Code(), st.Message())
				} else {
					row.err = err.Error()
				}
			}
		})
	}
	wg.Wait()
	return summary(reads), summary(writes)
}
