package main

import "syscall"

// The Go runtime memory target is soft; cap address space on generator VMs too.
func init() {
	var limit syscall.Rlimit
	must(syscall.Getrlimit(syscall.RLIMIT_AS, &limit))
	if limit.Cur > 8<<30 {
		limit.Cur = 8 << 30
		must(syscall.Setrlimit(syscall.RLIMIT_AS, &limit))
	}
}
