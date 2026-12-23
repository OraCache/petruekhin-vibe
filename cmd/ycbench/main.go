package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/netip"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	s "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/OraCache/oracache/internal/partition"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

var regions = []string{"region-a", "region-b"}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
func replica(region string, shard, peer int) string {
	return fmt.Sprintf("%s-%d-%d", strings.TrimPrefix(region, "region-"), shard, peer)
}

type nodes map[string]string

var suffixes = [...]string{"", "2", "3", "4", "5"}

func (n nodes) validate() error {
	names := []string{"cp"}
	for _, region := range regions {
		for _, suffix := range suffixes {
			end := suffix + "-" + strings.TrimPrefix(region, "region-")
			names = append(names, "gw"+end, "load"+end)
		}
		for i := range 8 {
			for p := 1; p <= 3; p++ {
				names = append(names, replica(region, i, p))
			}
		}
	}
	seen := map[string]bool{}
	for _, name := range names {
		ip := n[name]
		a, err := netip.ParseAddr(ip)
		if err != nil || !a.Is4() || (!a.IsPrivate() && !a.IsLoopback()) || seen[ip] {
			return fmt.Errorf("%s: need distinct private or loopback IPv4, got %q", name, ip)
		}
		seen[ip] = true
	}
	if len(n) != len(names) {
		return fmt.Errorf("unexpected node names")
	}
	return nil
}
func dial(addr string) *grpc.ClientConn {
	c, err := grpc.NewClient("passthrough:///"+addr, grpc.WithNoProxy(), grpc.WithDisableRetry(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(err)
	return c
}
func (n nodes) gateway(name string) pb.CacheGatewayClient {
	return pb.NewCacheGatewayClient(dial(n[name] + ":28080"))
}
func group(region, id string) string { return region + "/shard-" + id + "/replication-1" }
func stable(t *s.Topology, shards int) bool {
	if t.GetMasterRegion() != "region-a" || len(t.Target) != 128 || len(t.Current) != 2 {
		return false
	}
	counts := map[string]int{}
	for _, id := range t.Target {
		counts[id]++
	}
	for i := range shards {
		v := counts[strconv.Itoa(i)]
		if v < 128/shards || v > (128+shards-1)/shards {
			return false
		}
	}
	if len(counts) != shards {
		return false
	}
	for _, region := range regions {
		routes := t.Current[region].GetBuckets()
		if len(routes) != 128 {
			return false
		}
		for i, r := range routes {
			id := t.Target[i]
			if r.GetShardId() != id || r.GetGroupId() != group(region, id) {
				return false
			}
		}
	}
	return true
}
func bootstrap(ctx context.Context, cp s.ShardAdminClient) {
	for i := 1; i < 8; i++ {
		id := strconv.Itoa(i)
		groups := map[string]string{}
		for _, r := range regions {
			groups[r] = group(r, id)
		}
		op, err := cp.AddShard(ctx, &s.AddShardRequest{ShardId: id, RaftGroupIdsByRegion: groups})
		must(err)
		for op.Status == "RUNNING" {
			time.Sleep(200 * time.Millisecond)
			op, err = cp.GetOperation(ctx, &s.GetOperationRequest{OperationId: op.Id})
			must(err)
		}
		if op.Status != "DONE" {
			log.Fatalf("shard %s: %v", id, op)
		}
		top, err := cp.GetConfig(ctx, &s.GetConfigRequest{})
		must(err)
		if !stable(top, i+1) {
			log.Fatalf("unstable map after shard %s", id)
		}
		log.Printf("shard=%s DONE revision=%d", id, top.Revision)
	}
}

func metrics(r io.Reader, want int, source bool) error {
	keys, pending := -1., -1.
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := sc.Text()
		var dst *float64
		switch {
		case strings.HasPrefix(line, "oracache_storage_keys{"):
			dst = &keys
		case strings.HasPrefix(line, "oracache_replication_outbox_pending{"):
			dst = &pending
		default:
			continue
		}
		_, v, ok := strings.Cut(line, "} ")
		if !ok {
			return fmt.Errorf("bad metric %q", line)
		}
		var err error
		*dst, err = strconv.ParseFloat(v, 64)
		if err != nil {
			return err
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if keys != float64(want) || (source || pending != -1) && pending != 0 {
		return fmt.Errorf("keys=%g want=%d pending=%g", keys, want, pending)
	}
	return nil
}

var httpClient = http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func inspect(ip string, want int, source bool) error {
	resp, err := httpClient.Get("http://" + ip + ":28191/metrics")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("metrics: %s", resp.Status)
	}
	return metrics(resp.Body, want, source)
}
func check(n nodes, top *s.Topology, keys int) {
	counts := map[string]int{}
	samples := map[uint32]int{}
	for i := range keys {
		b := partition.Of(key(i), 128)
		counts[top.Target[b]]++
		samples[b] = i
	}
	end := time.Now().Add(time.Minute)
	for _, region := range regions {
		for i := range 8 {
			for p := 1; p <= 3; p++ {
				name := replica(region, i, p)
				for {
					err := inspect(n[name], counts[strconv.Itoa(i)], region == top.MasterRegion)
					if err == nil {
						break
					}
					if time.Now().After(end) {
						log.Fatalf("%s: %v", name, err)
					}
					time.Sleep(250 * time.Millisecond)
				}
			}
		}
	}
	for _, side := range []string{"a", "b"} {
		for _, suffix := range suffixes {
			name := "gw" + suffix + "-" + side
			c := n.gateway(name)
			for b, i := range samples {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				// Force one trace per gateway outside the load window, independent of the sampling rate.
				if b == 0 {
					var id [24]byte
					rand.Read(id[:])
					ctx = metadata.AppendToOutgoingContext(ctx, "traceparent", fmt.Sprintf("00-%x-%x-01", id[:16], id[16:]))
					log.Printf("probe gateway=%s trace=%x", name, id[:16])
				}
				by, err := get(ctx, c, key(i))
				cancel()
				if err != nil || !strings.HasPrefix(by, side+"-"+top.Target[b]+"-") {
					log.Fatalf("%s key=%s served_by=%s want shard=%s err=%v", name, key(i), by, top.Target[b], err)
				}
			}
		}
	}
	log.Printf("48 replicas matched %v, outboxes drained, samples/gateway=%d", counts, len(samples))
}
func main() {
	log.SetOutput(os.Stdout)
	if debug.SetMemoryLimit(-1) > 6<<30 {
		debug.SetMemoryLimit(6 << 30)
	}
	config := flag.String("config", "/opt/oracache/nodes.json", "node name to private IPv4 JSON")
	phase := flag.String("phase", "", "bootstrap|warm|a|b|check")
	keys := flag.Int("keys", 10000000, "number of 10000-byte values")
	seconds := flag.Int("seconds", 60, "load duration in seconds (60..900)")
	worker := flag.Int("worker", -1, "regional generator index (0..4)")
	puts := flag.Int("puts", 0, "PUT/s per generator (1000|2000|2500|3000)")
	start := flag.Int64("start", 0, "load start in Unix seconds")
	flag.Parse()
	if flag.NArg() != 0 || *keys <= 0 || *seconds <= 0 || *seconds > 3600 {
		log.Fatal("need positive keys and seconds (max 3600), no positional arguments")
	}
	if *phase == "a" || *phase == "b" {
		if *worker < 0 || *worker >= len(suffixes) || *seconds < 60 || *seconds > 900 || *start <= 0 || *start > 9223372036 {
			log.Fatal("need -worker 0..4, -seconds 60..900 and -start Unix seconds")
		}
		switch *puts {
		case 1000, 2000, 2500, 3000:
		default:
			log.Fatal("need -puts 1000|2000|2500|3000")
		}
	}
	raw, err := os.ReadFile(*config)
	must(err)
	var n nodes
	must(json.Unmarshal(raw, &n))
	must(n.validate())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cp := s.NewShardAdminClient(dial(n["cp"] + ":28081"))
	if *phase == "bootstrap" {
		bootstrap(ctx, cp)
		return
	}
	switch *phase {
	case "warm", "check", "a", "b":
	default:
		log.Fatal("invalid -phase")
	}
	top, err := cp.GetConfig(ctx, &s.GetConfigRequest{})
	must(err)
	if !stable(top, 8) {
		log.Fatal("need stable eight-shard maps with region-a master")
	}
	switch *phase {
	case "warm":
		warm(n.gateway("gw-a"), *keys)
	case "check":
		check(n, top, *keys)
	default:
		name := "all-" + *phase
		var clients []pb.CacheGatewayClient
		for i := range suffixes {
			clients = append(clients, n.gateway("gw"+suffixes[(i+*worker)%len(suffixes)]+"-"+*phase))
		}
		seed := int64((*phase)[0])*10 + int64(*worker)
		when := time.Unix(*start, 0)
		g, p := measure(clients, *keys, *seconds, *puts, seed, when)
		elapsed := time.Since(when)
		report := func(op string, planned int, s stats) {
			log.Printf("%s worker=%d gateway=%s seed=%d start_ns=%d elapsed=%s %s planned=%d success=%d success/s=%.2f latency_us=%+v", *phase, *worker, name, seed, when.UnixNano(), elapsed, op, planned, s.OK, float64(s.OK)/float64(*seconds), s)
		}
		report("GET", gets**seconds, g)
		report("PUT", *puts**seconds, p)
		if g.OK != gets**seconds || p.OK != *puts**seconds {
			log.Fatal("errors or unsent")
		}
	}
}
