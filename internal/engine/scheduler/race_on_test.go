//go:build race

package scheduler

// raceSlowdown widens wall-clock budgets in tests: the race detector makes
// the accounting loop several times slower without changing its results.
const raceSlowdown = 4
