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
		if e != nil || !netip.MustParsePrefix("10.82.10.0/23").Contains(a) || seen[ip] {
			return false
		}
		seen[ip] = true
	}
	return len(ips) == 7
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
	if !valid(ips) {
		log.Fatal("bad inventory")
	}
	mode := os.Getenv("MODE")
	if !strings.Contains("WXRBCDFG", mode) || len(mode) != 1 {
		log.Fatal("mode")
	}
	a, b := ready(ips[:3]), ready(ips[3:6])
	if a.shard != 0 || b.shard != 1 || a.region != "region-a" || a.region != b.region {
		log.Fatal("topology")
	}
	log.Printf("leaders=%+v/%+v", a, b)
	const n = 2000000
	data := make([]byte, 10000)
	rand.New(rand.NewSource(5)).Read(data)
	clients := [][]client{}
	for _, l := range []leader{a, b} {
		c := connect(l.ip, *storage)
		path := []client{}
		for range 10 {
			path = append(path, c)
		}
		clients = append(clients, path)
	}
	counts := [2]int{}
	for i := range n {
		counts[owner(i)]++
	}
	if mode == "W" {
		for _, ip := range ips[:6] {
			masterIP = ip
			if metric("oracache_storage_keys") != 0 {
				log.Fatal("not empty")
			}
		}
		start := time.Now()
		for first := 0; first < n; first += 384 {
			var wg sync.WaitGroup
			for i := first; i < min(n, first+384); i++ {
				wg.Go(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
					defer cancel()
					for {
						e := put(ctx, clients[owner(i)][0], i, data)
						if e == "" {
							return
						}
						if !strings.Contains(e, "ResourceExhausted") || ctx.Err() != nil {
							log.Fatal(i, e)
						}
						time.Sleep(50 * time.Millisecond)
					}
				})
			}
			wg.Wait()
			if first%96000 == 0 {
				log.Print(first, time.Since(start))
			}
		}
		log.Printf("warm %v %v", counts, time.Since(start))
	}
	check := func() {
		if ready(ips[:3]) != a || ready(ips[3:6]) != b {
			log.Fatal("term change")
		}
		for j, ip := range ips[:6] {
			masterIP = ip
			if k := metric("oracache_storage_keys"); k != counts[j/3] {
				log.Fatal("keys ", j, " ", k, " want ", counts[j/3])
			}
		}
	}
	check()
	log.Print("counts ", counts)
	if mode == "W" || mode == "X" {
		for i := range 128 {
			k := i * (n - 1) / 127
			if e := hit(clients[owner(k)][0], k, data); e != nil {
				log.Fatal(e)
			}
		}
		return
	}
	if mode != "R" {
		c := connect(ips[6], 28080)
		path := []client{}
		for range 10 {
			path = append(path, c)
		}
		clients = [][]client{path}
		for i := range 64 {
			k := i * (n - 1) / 63
			wait(func() error { return hit(c, k, data) })
		}
	}
	raw := bufio.NewWriter(os.Stdout)
	measure(raw, mode, clients, n, 60, 500, data)
	check()
	log.Print("complete")
}
