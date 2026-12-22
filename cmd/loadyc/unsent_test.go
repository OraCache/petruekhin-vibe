package main

import "testing"

func TestUnsentReasons(t *testing.T) {
	s := summary([]sample{{us: 17}, {err: "unsent_limit"}, {err: "unsent_late"}, {err: "unsent_late"}, {err: "DeadlineExceeded"}})
	if s.UnsentLimit != 1 || s.UnsentLate != 2 || s.Unsent != 3 || s.OK != 1 || s.P99 != 17 || len(s.Errors) != 1 || s.Errors["DeadlineExceeded"] != 1 {
		t.Fatalf("%+v", s)
	}
}
