package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	pb "github.com/OraCache/oracache/gen/gateway/v1"
	s "github.com/OraCache/oracache/gen/sharding/v1"
	"github.com/cespare/xxhash/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

func must(e error) {
	if e != nil {
		log.Fatal(e)
	}
}
func conn(a string) *grpc.ClientConn {
	c, e := grpc.NewClient("127.94.0."+a, grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(e)
	return c
}
func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
	defer cancel()
	cp := s.NewShardAdminClient(conn("51:28081"))
	var top *s.Topology
	for k := 1; k < 8; k++ {
		id := strconv.Itoa(k)
		m := map[string]string{}
		for _, r := range []string{"region-a", "region-b"} {
			m[r] = r + "/shard-" + id + "/replication-1"
		}
		op, e := cp.AddShard(ctx, &s.AddShardRequest{ShardId: id, RaftGroupIdsByRegion: m})
		must(e)
		for i := 0; ; i++ {
			time.Sleep(200 * time.Millisecond)
			top, e = cp.GetConfig(ctx, &s.GetConfigRequest{})
			must(e)
			ok := len(top.Target) == 128 && len(top.Current) == 2
			for _, rm := range top.Current {
				for j, b := range rm.Buckets {
					if b.ShardId != top.Target[j] {
						ok = false
					}
				}
			}
			if ok {
				break
			}
			if i%50 == 49 {
				o, e := cp.GetOperation(ctx, &s.GetOperationRequest{OperationId: op.Id})
				must(e)
				log.Print(o)
			}
		}
		log.Print("mapped ", k)
		time.Sleep(time.Second)
	}
	var sizes, counts [8]int
	for _, v := range top.Target {
		k, e := strconv.Atoi(v)
		must(e)
		sizes[k]++
	}
	log.Print(sizes)
	for _, n := range sizes {
		if n != 16 {
			log.Fatal(sizes)
		}
	}
	time.Sleep(2 * time.Second)
	clients := []pb.CacheGatewayClient{pb.NewCacheGatewayClient(conn("49:28080")), pb.NewCacheGatewayClient(conn("50:28080"))}
	const N = 16384
	seen := map[uint64]bool{}
	for phase := 0; phase < 3; phase++ {
		var wg sync.WaitGroup
		lim := make(chan bool, 24)
		for i := 0; i < N; i++ {
			key := fmt.Sprintf("bench-%d", i)
			bucket := xxhash.Sum64String(key) % 128
			seen[bucket] = true
			id := top.Target[bucket]
			if phase == 0 {
				k, _ := strconv.Atoi(id)
				counts[k]++
			}
			lim <- true
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-lim }()
				data := make([]byte, 10000)
				copy(data, key)
				var by *pb.ServedBy
				region := "a"
				c, stop := context.WithTimeout(ctx, 5*time.Second)
				defer stop()
				if phase == 0 {
					r, e := clients[0].Put(c, &pb.PutRequest{Key: key, Data: data})
					must(e)
					if r.Status != pb.PutStatus_PUT_STATUS_OK {
						log.Fatal(r.Status)
					}
					by = r.ServedBy
				} else {
					if phase == 2 {
						region = "b"
					}
					r, e := clients[phase-1].Get(c, &pb.GetRequest{Key: key})
					must(e)
					if r.Status != pb.GetStatus_GET_STATUS_HIT || !bytes.Equal(r.Data, data) {
						log.Fatal(key, r.Status)
					}
					by = r.ServedBy
				}
				if !strings.HasPrefix(by.GetInstance(), region+"-"+id+"-") {
					log.Fatal(key, " want ", region, id, " got ", by)
				}
			}()
		}
		wg.Wait()
		log.Print("phase ", phase, " ok ", N, " buckets ", len(seen), counts)
		time.Sleep(2 * time.Second)
	}
	if len(seen) != 128 {
		log.Fatal(len(seen))
	}
	b, _ := json.Marshal(counts)
	must(os.WriteFile("counts", b, 0600))
}
