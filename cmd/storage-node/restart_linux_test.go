//go:build linux

package main

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	pb "github.com/OraCache/oracache/gen/gateway/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestPlannedRestart(t *testing.T) {
	if os.Getenv("ORACACHE_TEST_CHILD") == "1" {
		os.Args = append([]string{os.Args[0]}, os.Args[3:]...)
		main()
		os.Exit(0)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "resume")
	addr := func() string {
		l, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		a := l.Addr().String()
		l.Close()
		return a
	}
	client, raft := addr(), addr()
	start := func(mode string) *exec.Cmd {
		c := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPlannedRestart$", "--", "--node-id=n1", "--peer-id=1", "--peer=1,n1,"+client+",http://"+raft+"/raft", "--grpc-listen="+client, "--raft-listen="+raft, "--tick=10ms", "--snapshot-storage="+mode, "--snapshot-dir="+dir, "--restart-path="+path)
		c.Dir = dir
		c.Env = append(os.Environ(), "ORACACHE_TEST_CHILD=1")
		c.Stderr = os.Stderr
		if e := c.Start(); e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() {
			if c.ProcessState == nil {
				c.Process.Kill()
				c.Wait()
			}
		})
		return c
	}
	var rev uint64
	for _, mode := range []string{"memory", "disk"} {
		c := start(mode)
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		conn, e := grpc.NewClient("passthrough:///"+client, grpc.WithNoProxy(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if e != nil {
			t.Fatal(e)
		}
		defer conn.Close()
		cache := pb.NewCacheGatewayClient(conn)
		for {
			r, e := cache.Get(ctx, &pb.GetRequest{Key: "key"})
			if e == nil {
				if rev != 0 && (r.Rev != rev || string(r.Data) != "saved") {
					t.Fatal("wrong restored value", r)
				}
				break
			}
			if ctx.Err() != nil {
				t.Fatal(e)
			}
			time.Sleep(20 * time.Millisecond)
		}
		res, e := cache.Put(ctx, &pb.PutRequest{Key: "key", Data: []byte("saved"), ExpectedRev: &rev})
		if e != nil || res.GetRev() <= rev {
			t.Fatal(res, e)
		}
		rev = res.Rev
		conn.Close()
		if e = c.Process.Signal(syscall.SIGUSR2); e != nil {
			t.Fatal(e)
		}
		if e = c.Wait(); e != nil {
			t.Fatal(e)
		}
		st, e := os.Stat(path)
		if e != nil || st.Size() == 0 || st.Mode().Perm()&077 != 0 {
			t.Fatal(st, e)
		}
	}
}
