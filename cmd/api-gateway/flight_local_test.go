package main

import (
	"os"
	"runtime/trace"
	"testing"
	"time"
)

func TestLocalFlight(t *testing.T) {
	path := os.Getenv("ORA_FLIGHT_OUT")
	if path == "" {
		t.Skip("set ORA_FLIGHT_OUT to a new file")
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	fr := trace.NewFlightRecorder(trace.FlightRecorderConfig{MinAge: 5 * time.Second, MaxBytes: 16 << 20})
	if err := fr.Start(); err != nil {
		t.Fatal(err)
	}
	defer fr.Stop()
	t.Run("rpc", TestGatewayRoutesRealRaftThroughLeaderAndControlPlaneLoss)
	n, err := fr.WriteTo(f)
	if err != nil || n == 0 {
		t.Fatal(n, err)
	}
	t.Log("flight bytes", n)
}
