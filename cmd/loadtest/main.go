package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"github.com/cespare/xxhash/v2"
	"log"
	"math/rand"
	"net/http"
	"net/netip"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

var storage = flag.Int("storage", 28091, "storage gRPC")
var gateway = flag.Int("gateway", 28080, "gateway gRPC")
var raft = flag.Int("raft", 28191, "storage HTTP /status")
var smoke = flag.Bool("smoke", false, "1000 keys, 200 GET/s + 10 PUT/s for 5s per path")

func valid(ips []string) bool {
	seen := map[string]bool{}
	for _, ip := range ips {
		a, e := netip.ParseAddr(ip)
		if e != nil || !netip.MustParsePrefix("127.93.0.0/24").Contains(a) || seen[ip] {
			return false
		}
		seen[ip] = true
	}
	return len(ips) == 8
}

var httpClient = http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

type state struct {
	RegionID, GroupID                                 string
	ShardID                                           uint32
	PeerID, LeaderID, Term, AppliedIndex, CommitIndex uint64
	Ready, Member, IsLearner                          bool
}

func inspect(ip string) (state, error) {
	var s state
	r, e := httpClient.Get(fmt.Sprintf("http://%s:%d/status", ip, *raft))
	if e != nil {
		return s, e
	}
	defer r.Body.Close()
	if r.StatusCode != 200 {
		return s, fmt.Errorf("%s: %s", ip, r.Status)
	}
	e = json.NewDecoder(r.Body).Decode(&s)
	return s, e
}

type leader struct {
	ip, region, group string
	shard             uint32
	term              uint64
}

func elect(ips []string) (leader, error) {
	var first state
	var l leader
	seen := map[uint64]bool{}
	var low, high uint64
	for i, ip := range ips {
		s, e := inspect(ip)
		if e != nil {
			return l, e
		}
		if i == 0 {
			first = s
			low = s.AppliedIndex
		}
		low = min(low, s.AppliedIndex)
		high = max(high, s.CommitIndex)
		if !s.Ready || !s.Member || s.IsLearner || s.PeerID == 0 || seen[s.PeerID] || s.RegionID != first.RegionID || s.GroupID != first.GroupID || s.ShardID != first.ShardID || s.Term != first.Term || s.LeaderID != first.LeaderID {
			return l, fmt.Errorf("%s inconsistent/not ready: %+v", ip, s)
		}
		seen[s.PeerID] = true
		if s.PeerID == s.LeaderID {
			l = leader{ip, s.RegionID, s.GroupID, s.ShardID, s.Term}
		}
	}
	if l.ip == "" || low < high {
		return l, fmt.Errorf("%v no stable leader or lag: %d/%d", ips, low, high)
	}
	return l, nil
}
func wait(check func() error) {
	end := time.Now().Add(60 * time.Second)
	for {
		e := check()
		if e == nil {
			return
		}
		if time.Now().After(end) {
			log.Fatal(e)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
func ready(ips []string) leader {
	var l leader
	wait(func() error { var e error; l, e = elect(ips); return e })
	return l
}

type client = pb.CacheGatewayClient

func connect(ip string, port int) client {
	addr := fmt.Sprintf("%s:%d", ip, port)
	c, e := grpc.NewClient("passthrough:///"+addr, grpc.WithNoProxy(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if e != nil {
		log.Fatal(e)
	}
	if port == 28080 && os.Getenv("FRONT") == "S" {
		p, e := openPipe(c)
		if e != nil {
			log.Fatal(e)
		}
		log.Print("opened stream")
		return p
	}
	return pb.NewCacheGatewayClient(c)
}
func key(i int) string { return "bench-" + strconv.Itoa(i) }
func hit(c client, i int, data []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	r, e := c.Get(ctx, &pb.GetRequest{Key: key(i)})
	if e != nil {
		return e
	}
	if r.GetStatus() != pb.GetStatus_GET_STATUS_HIT || !bytes.Equal(r.GetData(), data) {
		return fmt.Errorf("%s: %s or stale value", key(i), r.GetStatus())
	}
	return nil
}
func put(ctx context.Context, c client, i int, data []byte) string {
	r, e := c.Put(ctx, &pb.PutRequest{Key: key(i), Data: data})
	if e != nil {
		return e.Error()
	}
	if r.GetStatus() != pb.PutStatus_PUT_STATUS_OK {
		return r.GetStatus().String()
	}
	return ""
}

var resume = flag.Int("resume", 0, "completed prefix from this pilot")
var masterIP string

func metric(name string) int {
	r, e := httpClient.Get(fmt.Sprintf("http://%s:%d/metrics", masterIP, *raft))
	if e != nil {
		log.Fatal(e)
	}
	defer r.Body.Close()
	sc := bufio.NewScanner(r.Body)
	for sc.Scan() {
		if strings.HasPrefix(sc.Text(), name+"{") {
			v, err := strconv.ParseFloat(strings.Fields(sc.Text())[1], 64)
			if err != nil {
				log.Fatal(err)
			}
			return int(v)
		}
	}
	log.Fatal("missing metric ", name)
	return -1
}
func warm(a []client, b client, n int, data []byte) {
	for base := *resume; base < n; base += 384 {
		if masterIP != "" {
			for metric("oracache_replication_outbox_pending") > 1800 { // 128 buckets, 512 KiB each; leave headroom for skew.
				time.Sleep(100 * time.Millisecond)
			}
		}
		end := min(n, base+384)
		var w sync.WaitGroup
		write := func(i int) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			for {
				e := put(ctx, a[i%len(a)], i, data)
				if e == "" {
					return
				}
				if e == "ResourceExhausted" && ctx.Err() == nil {
					time.Sleep(50 * time.Millisecond)
					continue
				}
				log.Fatalf("warm %d: %s", i, e)
			}
		}
		for j := range 96 {
			w.Go(func() {
				for i := base + j; i < end-1; i += 96 {
					write(i)
				}
			})
		}
		w.Wait()
		// The final write follows every ACK in this batch; Raft indices are not comparable across regions.
		write(end - 1)
		if end == n {
			if masterIP != "" {
				wait(func() error {
					if metric("oracache_replication_outbox_pending") != 0 {
						return fmt.Errorf("waiting for outbox drain")
					}
					return nil
				})
			}
			wait(func() error { return hit(b, end-1, data) })
		}
	}
}

type sample struct {
	us, lag int64
	err     string
}
type stats struct {
	OK, Unsent, UnsentLimit, UnsentLate int
	Errors                              map[string]int
	P50, P99                            int64
}

func summary(out []sample) stats {
	s := stats{Errors: map[string]int{}}
	var a []int64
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
		case "unsent":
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
func measure(raw *bufio.Writer, name string, clients [][]client, n, sec, puts int, data []byte) bool {
	rate := 21 * puts
	out := make([]sample, sec*rate)
	limit := make(chan bool, 32768)
	rng := rand.New(rand.NewSource(39))
	var w sync.WaitGroup
	start := time.Now()
	for i := range out {
		due := start.Add(time.Second * time.Duration(i) / time.Duration(rate))
		time.Sleep(time.Until(due))
		k := rng.Intn(n)
		select {
		case limit <- true:
		default:
			out[i].err = "unsent_limit"
			continue
		}
		w.Go(func() {
			defer func() { <-limit }()
			if time.Since(due) > 100*time.Millisecond {
				out[i].err = "unsent_late"
				return
			}
			ctx, cancel := context.WithDeadline(context.Background(), due.Add(time.Second))
			defer cancel()
			c := clients[0][i%10]
			if len(clients) == 2 {
				c = clients[owner(k)][i%10]
			}
			out[i].lag = time.Since(due).Microseconds()
			if i%21 == 0 {
				out[i].err = put(ctx, c, k, data)
			} else {
				r, e := c.Get(ctx, &pb.GetRequest{Key: key(k)})
				if e != nil {
					out[i].err = status.Code(e).String()
				} else if r.GetStatus() != pb.GetStatus_GET_STATUS_HIT || len(r.GetData()) != len(data) {
					out[i].err = "invalid/" + r.GetStatus().String()
				}
			}
			out[i].us = time.Since(due).Microseconds()
		})
	}
	w.Wait()
	elapsed := time.Since(start)
	ok := true
	for _, op := range []string{"GET", "PUT"} {
		var rows []sample
		for i, r := range out {
			if (i%21 == 0) != (op == "PUT") {
				continue
			}
			rows = append(rows, r)
			fmt.Fprintf(raw, "%s,%d,%s,%d,%s,%d\n", name, i, op, r.us, r.err, r.lag)
		}
		s := summary(rows)
		ok = ok && s.OK == len(rows)
		log.Printf("%s start_ns=%d elapsed=%s %s planned=%d success/s=%.2f latency_us=%+v", name, start.UnixNano(), elapsed, op, len(rows), float64(s.OK)/float64(sec), s)
	}
	if e := raw.Flush(); e != nil {
		log.Fatal(e)
	}
	return ok
}
func owner(i int) int { return int(xxhash.Sum64String(key(i)) % 2) }
func main() {
	flag.Parse()
	ips := flag.Args()
	n := 4096
	sec, e := strconv.Atoi(ips[4])
	if e != nil {
		panic(e)
	}
	var paths [4][]client
	for j, ip := range ips[:4] {
		if j == 3 {
			paths[j] = paths[2]
			continue
		}
		port := 28091
		if j >= 2 {
			port = 28080
		}
		for z := range 10 {
			if j == 2 && z > 0 && os.Getenv("FRONT") != "T" {
				paths[j] = append(paths[j], paths[j][0])
				continue
			}
			paths[j] = append(paths[j], connect(ip, port))
		}
	}
	data := make([]byte, 10000)
	rand.New(rand.NewSource(5)).Read(data)
	ha := paths[2]
	gw := paths[3]
	counts := [2]int{}
	buckets := map[uint64]bool{}
	for i := range n {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := put(ctx, ha[i%10], i, data)
		cancel()
		if err != "" {
			log.Fatal(i, err)
		}
		counts[owner(i)]++
		buckets[xxhash.Sum64String(key(i))%128] = true
	}
	for i := range n {
		if err := hit(paths[owner(i)][0], i, data); err != nil {
			log.Fatal(i, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		r, err := paths[1-owner(i)][0].Get(ctx, &pb.GetRequest{Key: key(i)})
		cancel()
		if status.Convert(err).Message() != "STALE_ROUTE" {
			log.Fatal("wrong owner", i, err, r.GetStatus())
		}
		if err := hit(ha[i%10], i, data); err != nil {
			log.Fatal(i, err)
		}
		if err := hit(gw[i%10], i, data); err != nil {
			log.Fatal(i, err)
		}
	}
	log.Print("verified ", counts, " buckets ", len(buckets))
	if len(buckets) != 128 {
		log.Fatal("coverage")
	}
	var verify sync.WaitGroup
	for i := range 256 {
		verify.Go(func() {
			v := []byte(fmt.Sprintf("value-%d", i))
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if e := put(ctx, ha[i%10], i, v); e != "" {
				log.Fatal(e)
			}
			if e := hit(gw[i%10], i, v); e != nil {
				log.Fatal(e)
			}
			if e := put(ctx, gw[i%10], i, data); e != "" {
				log.Fatal(e)
			}
		})
	}
	verify.Wait()
	log.Print("256 parallel unique values passed")
	raw := bufio.NewWriter(os.Stdout)
	for j, id := range []int{0, 2} {
		p := paths[id : id+1]
		if id == 0 {
			p = paths[:2]
		}
		data[0]++
		measure(raw, fmt.Sprintf("%d-%d", j, id), p, n, map[bool]int{true: 2, false: sec}[id == 0], 500, data)
	}
}
