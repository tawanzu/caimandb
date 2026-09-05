package caimandb

// Regression test for the isInCooldown bug found while investigating
// "autoscaling de shards interfiriendo durante carga activa" (shard count
// cascading 16 -> 8 -> 4 under sustained INSERT load): isInCooldown always
// compared elapsed time against thresholds.ScaleUpCooldown (60s), even for
// action == "scale_down", so a scale-down's own, much longer
// ScaleDownCooldown (300s) was never actually enforced.

import (
	"testing"
	"time"
)

// TestShardManager_ScaleDown_UsesItsOwnCooldown locks in that a scale_down
// cooldown is measured against ScaleDownCooldown, not ScaleUpCooldown.
// Before the fix, this test fails: with the bug, a scale_down recorded
// less than ScaleDownCooldown (but more than ScaleUpCooldown) ago is
// wrongly reported as no longer in cooldown.
func TestShardManager_ScaleDown_UsesItsOwnCooldown(t *testing.T) {
	cfg := DefaultConfig()
	sm := NewShardManager("test-node", cfg, nil)
	defer sm.Close()

	// thresholds.ScaleUpCooldown = 60s, ScaleDownCooldown = 300s (see
	// NewAutoScaleManager). Simulate a scale_down that happened 90s ago:
	// past ScaleUpCooldown, still well inside ScaleDownCooldown.
	sm.scaleManager.mu.Lock()
	sm.scaleManager.cooldowns["scale_down"] = time.Now().Add(-90 * time.Second)
	sm.scaleManager.mu.Unlock()

	if !sm.isInCooldown("scale_down") {
		t.Error(`isInCooldown("scale_down") = false after only 90s; ` +
			`want true (ScaleDownCooldown is 300s) -- scale_down must not ` +
			`be measured against ScaleUpCooldown's shorter 60s window`)
	}

	// A scale_up recorded 90s ago, by contrast, correctly should have
	// cleared its own (60s) cooldown by now.
	sm.scaleManager.mu.Lock()
	sm.scaleManager.cooldowns["scale_up"] = time.Now().Add(-90 * time.Second)
	sm.scaleManager.mu.Unlock()

	if sm.isInCooldown("scale_up") {
		t.Error(`isInCooldown("scale_up") = true after 90s; want false (ScaleUpCooldown is 60s)`)
	}
}

// TestShardManager_ScaleDown_CannotRepeatBeforeScaleDownCooldown drives
// scaleDown through the real entry point twice, ScaleUpCooldown-but-not-
// ScaleDownCooldown apart, and checks the second call is a no-op. This is
// the end-to-end shape of the bug as it actually manifested: repeated
// checkAndScale ticks (every 10s) calling scaleDown again once only the
// shorter cooldown had elapsed.
func TestShardManager_ScaleDown_CannotRepeatBeforeScaleDownCooldown(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ShardCount = 16
	sm := NewShardManager("test-node", cfg, nil)
	defer sm.Close()

	sm.scaleDown(8)
	if got := sm.shardCountAtomic.Load(); got != 8 {
		t.Fatalf("after first scaleDown: shardCount = %d, want 8", got)
	}

	// Back-date the cooldown to just past ScaleUpCooldown (60s) but well
	// short of ScaleDownCooldown (300s), then try to scale down again.
	sm.scaleManager.mu.Lock()
	sm.scaleManager.cooldowns["scale_down"] = time.Now().Add(-70 * time.Second)
	sm.scaleManager.mu.Unlock()

	sm.scaleDown(4)
	if got := sm.shardCountAtomic.Load(); got != 8 {
		t.Errorf("after second scaleDown at 70s: shardCount = %d, want 8 "+
			"(scale_down should still be in its 300s cooldown)", got)
	}
}
