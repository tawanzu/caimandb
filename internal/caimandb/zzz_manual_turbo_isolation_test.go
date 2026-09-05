package caimandb

// TestManualInsertOnly_TurboVsLineDatIsolation is the follow-up to the
// investigation in CHANGELOG.md ("Shard Autoscale Cooldown Bug Fix,
// LineDat Drain Pool Decoupled From GOMAXPROCS"): an INSERT-only,
// InsertFast-only load (the exact call cmd_insert.go's INSERT command
// path uses), run under four LineDat/Turbo combinations with everything
// else held constant, to answer the open "aislar Turbo" question from
// the original report.
//
// Skipped unless CAIMANDB_MANUAL_BENCH=1, same convention as
// TestManualConcurrentCRUDLoad/TestManualImportBenchmark1M -- this is a
// hardware-dependent measurement, not a correctness test.
import (
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestManualInsertOnly_TurboVsLineDatIsolation(t *testing.T) {
	if os.Getenv("CAIMANDB_MANUAL_BENCH") != "1" {
		t.Skip("set CAIMANDB_MANUAL_BENCH=1 to run")
	}

	// Pin GOMAXPROCS to 2 for the duration of this test, regardless of
	// the sandbox's real core count: the report this follows up on was
	// measured on a 2-CPU box, and LineDatDrainWorkers/turbo pool
	// sizing/prepareInsertDoc's worker count all key off
	// runtime.GOMAXPROCS(0) (see linedat.go/ops_insert.go/turbo/pool.go)
	// -- forcing it here reproduces that box's *derived config*
	// (drain_workers, prep workers, turbo min/max) even on different
	// real hardware, which is what this comparison is actually about.
	// Absolute wall-clock numbers below are still specific to whatever
	// this sandbox's real hardware is; only the *relative* differences
	// between the four configurations are meaningful across machines.
	prevProcs := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(prevProcs)

	workers := 50
	if v := os.Getenv("CAIMANDB_LOAD_WORKERS"); v != "" {
		fmt.Sscanf(v, "%d", &workers)
	}
	duration := 8 * time.Second
	if v := os.Getenv("CAIMANDB_LOAD_DURATION"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			duration = d
		}
	}

	type config struct {
		name    string
		lineDat bool
		turbo   bool
	}
	configs := []config{
		{"LineDat=ON  Turbo=ON  (default config, matches the original report)", true, true},
		{"LineDat=ON  Turbo=OFF (control: if this matches the row above, Turbo is not on this path)", true, false},
		{"LineDat=OFF Turbo=ON  (Turbo actually isolated: the only fast path left)", false, true},
		{"LineDat=OFF Turbo=OFF (fully synchronous InsertBatch fallback)", false, false},
	}

	for _, c := range configs {
		t.Run(c.name, func(t *testing.T) {
			runInsertOnlyLoad(t, c.lineDat, c.turbo, workers, duration)
		})
	}
}

func runInsertOnlyLoad(t *testing.T, lineDatOn, turboOn bool, workers int, duration time.Duration) {
	cfg := DefaultConfig()
	cfg.DataRoot = t.TempDir()
	cfg.AutoCluster = false
	cfg.CacheMB = 128
	cfg.L2CacheMB = 256
	cfg.RateLimit = 1 << 30
	cfg.LineDatEnabled = lineDatOn
	cfg.TurboEnabled = turboOn

	eng := NewEngine(cfg)
	defer eng.Shutdown()
	sess := &Session{authUser: "admin", authRole: "admin", authDatabase: "loaddb", currentDB: "loaddb"}

	if out := parseAndExec(eng, sess, "CREATE DB loaddb"); wantsError(out) {
		t.Fatalf("CREATE DB: %s", out)
	}
	if out := parseAndExec(eng, sess, "USE loaddb"); wantsError(out) {
		t.Fatalf("USE: %s", out)
	}
	if out := parseAndExec(eng, sess, "CREATE BLOCK loaddb (items)"); wantsError(out) {
		t.Fatalf("CREATE BLOCK: %s", out)
	}

	t.Logf("GOMAXPROCS=%d workers=%d duration=%s LineDatEnabled=%v TurboEnabled=%v",
		runtime.GOMAXPROCS(0), workers, duration, lineDatOn, turboOn)
	if lineDatOn {
		t.Logf("LineDat drain_workers (auto) = %d", eng.lineDat.drainWorkers)
	}

	var count, errs int64
	var latMu sync.Mutex
	var lat []time.Duration

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			workerSess := &Session{authUser: "admin", authRole: "admin", authDatabase: "loaddb", currentDB: "loaddb"}
			i := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				i++
				newID := fmt.Sprintf("load_w%d_%d", workerID, i)
				start := time.Now()
				out := parseAndExec(eng, workerSess, fmt.Sprintf(`INSERT items %s {"n": %d, "status": "new"}`, newID, i))
				d := time.Since(start)
				isErr := wantsError(out)

				if isErr {
					atomic.AddInt64(&errs, 1)
				}
				atomic.AddInt64(&count, 1)
				latMu.Lock()
				lat = append(lat, d)
				latMu.Unlock()
			}
		}(w)
	}

	time.Sleep(duration)
	close(stop)
	wg.Wait()

	latMu.Lock()
	latCopy := append([]time.Duration(nil), lat...)
	latMu.Unlock()

	p50, p95, p99 := percentiles(latCopy)
	t.Logf("insert: %7d ops, %5d errs, p50=%-10s p95=%-10s p99=%-10s, %.0f ops/sec",
		count, errs, p50, p95, p99, float64(count)/duration.Seconds())

	if lineDatOn {
		stats := eng.lineDat.Stats()
		t.Logf("LineDat stats: pending=%v committed=%v dropped=%v throttled_batches=%v",
			stats["pending"], stats["committed"], stats["dropped"], stats["throttled_batches"])
	}
}
