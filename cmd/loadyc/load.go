package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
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
	if port == *gateway && os.Getenv("FRONT") == "S" {
		p, err := openPipe(c)
		if err != nil {
			log.Fatal(err)
		}
		log.Print("opened stream ", addr)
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
		return status.Code(e).String()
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
func measure(raw *bufio.Writer, name string, clients []client, n, sec, puts int, data []byte) bool {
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
			c := clients[i%len(clients)]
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
			fmt.Fprintf(raw, "%s,%d,%s,%d,%s\n", name, i, op, r.us, r.err)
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
func main() {
	flag.Parse()
	ips := flag.Args()
	if !valid(ips) {
		log.Fatal("need 8 distinct private IPv4: a-1..3 b-1..3 gw-a gw-b")
	}
	for _, port := range []int{*storage, *gateway, *raft} {
		if port < 1 || port > 65535 {
			log.Fatal("invalid port")
		}
	}
	n, sec, puts := 1000000, 60, 500
	if *smoke {
		n, sec, puts = 1000, 5, 10
	}
	a, b := ready(ips[:3]), ready(ips[3:6])
	if a.region != "region-a" || b.region != "region-b" || a.shard != b.shard {
		log.Fatal("unexpected regions/shards")
	}
	log.Printf("A=%+v B=%+v keys=%d GET/s=%d PUT/s=%d seconds=%d", a, b, n, 20*puts, puts, sec)
	var direct, via []client
	for range 10 {
		direct = append(direct, connect(a.ip, *storage))
		if len(via) == 0 {
			via = append(via, connect(ips[6], *gateway))
		}
	}
	replica := connect(b.ip, *storage)
	gwB := connect(ips[7], *gateway)
	raw := bufio.NewWriter(os.Stdout)
	fmt.Fprintln(raw, "phase,slot,op,latency_us,error")
	data := make([]byte, 10000)
	rand.New(rand.NewSource(time.Now().UnixNano())).Read(data)
	start := time.Now()
	masterIP = a.ip
	if *resume < 0 || *resume >= n || *resume%384 != 0 {
		log.Fatal("invalid prefix")
	}
	if *resume > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		v, e := direct[0].Get(ctx, &pb.GetRequest{Key: key(0)})
		if e != nil || len(v.GetData()) != len(data) {
			log.Fatal("missing seed")
		}
		copy(data, v.GetData())
		if hit(direct[0], *resume-1, data) != nil {
			log.Fatal("invalid prefix end")
		}
	}
	log.Printf("warm from %d", *resume)
	warm(direct, replica, n, data)
	if metric("oracache_storage_keys") != n {
		log.Fatal("unexpected key count")
	}
	log.Printf("warm bytes=%d elapsed=%s", n*len(data), time.Since(start))
	check := func() {
		if ready(ips[:3]) != a || ready(ips[3:6]) != b {
			log.Fatal("leader/term changed")
		}
	}
	check()
	for _, c := range []client{direct[0], replica, via[0], gwB} {
		for j := range 32 {
			i := j * (n - 1) / 31
			wait(func() error { return hit(c, i, data) })
		}
	}
	log.Print("32 hits verified on A, B and both gateways")
	ok := true
	for i, path := range [][]client{direct, via} {
		data[0]++
		if !measure(raw, []string{"direct", "gateway"}[i], path, n, sec, puts, data) {
			ok = false
		}
		check()
	}
	if !ok {
		log.Fatal("errors or unsent")
	}
}
