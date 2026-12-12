package main

import "testing"

func TestRuleWindow(t *testing.T) {
	for _, tc := range []struct{ value, want string }{
		{"0s", "0 microseconds"}, {"2.5s", "2500000 microseconds"}, {"-1s", ""}, {"30", ""}, {"1ns", ""}, {"25h", ""},
	} {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv("DEDUP_WINDOW", tc.value)
			got, err := ruleWindow("DEDUP_WINDOW", "30s")
			if got != tc.want || (err != nil) != (tc.want == "") {
				t.Fatalf("got %q, %v", got, err)
			}
		})
	}
}
