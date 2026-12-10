package controller

import "fmt"

// Assignment is one worker slot's scenario shard.
type Assignment struct {
	WorkerSlot    uint32
	ScenarioIndex uint32
	ShardID       uint32
	ShardCount    uint32
}

// Assign spreads workers across scenarios.
// The result length is max(workers, scenarios). workers < 1 or scenarios < 1
// returns an error. When workers >= scenarios, slot i runs scenario i%scenarios
// and shard ids are unique inside that scenario. When workers < scenarios, entry
// i is worker i%workers, scenario i, shard 0 of 1, so every scenario is covered.
func Assign(workers, scenarios int) ([]Assignment, error) {
	if workers < 1 || scenarios < 1 {
		return nil, fmt.Errorf("controller: workers and scenarios must be positive")
	}
	if workers < scenarios {
		out := make([]Assignment, scenarios)
		for i := 0; i < scenarios; i++ {
			out[i] = Assignment{
				WorkerSlot:    uint32(i % workers),
				ScenarioIndex: uint32(i),
				ShardID:       0,
				ShardCount:    1,
			}
		}
		return out, nil
	}
	counts := make([]uint32, scenarios)
	for slot := 0; slot < workers; slot++ {
		counts[slot%scenarios]++
	}
	seen := make([]uint32, scenarios)
	out := make([]Assignment, workers)
	for slot := 0; slot < workers; slot++ {
		sc := slot % scenarios
		out[slot] = Assignment{
			WorkerSlot:    uint32(slot),
			ScenarioIndex: uint32(sc),
			ShardID:       seen[sc],
			ShardCount:    counts[sc],
		}
		seen[sc]++
	}
	return out, nil
}
