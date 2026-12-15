package config

import "testing"

func TestPartitionWorkers(t *testing.T) {
	for raw, want := range map[string]int{"": 1, "0": 1, "-1": 1, "oops": 1, " 4 ": 4, "1": 1} {
		t.Setenv("DELIVERY_PARTITION_WORKERS", raw)
		if got := LoadFromEnv().PartitionWorkers; got != want {
			t.Errorf("workers %q: got %d, want %d", raw, got, want)
		}
	}
}
