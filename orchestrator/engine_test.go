package orchestrator_test

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/htianlabs/aegis-task-orchestrator/orchestrator"
)

type manualClock struct {
	mu  sync.Mutex
	now time.Time
}

func newManualClock() *manualClock {
	return &manualClock{now: time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)}
}

func (c *manualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestZombieWorkerFencingPreventsSplitBrain(t *testing.T) {
	clk := newManualClock()
	cfg := orchestrator.DefaultConfig()
	cfg.Clock = clk.Now
	cfg.BaseRetryBackoff = 1 * time.Millisecond
	cfg.MaxRetryBackoff = 2 * time.Millisecond

	eng := orchestrator.NewEngine(cfg)
	eng.SetTenantPolicy("tenant-video", orchestrator.TenantPolicy{MaxConcurrent: 1})

	submitted, coalesced, err := eng.Submit(orchestrator.SubmitRequest{
		TenantID:       "tenant-video",
		IdempotencyKey: "render-req-001",
		TaskType:       "video.transcode.4k",
		Payload:        []byte(`{"clip":"s3://in/raw.mp4"}`),
		MaxAttempts:    3,
	})
	if err != nil || coalesced {
		t.Fatalf("unexpected submit result: coalesced=%v err=%v", coalesced, err)
	}

	// Duplicate submission with same IdempotencyKey must coalesce onto the exact same Job ID.
	dup, coalesced, err := eng.Submit(orchestrator.SubmitRequest{
		TenantID:       "tenant-video",
		IdempotencyKey: "render-req-001",
		TaskType:       "video.transcode.4k",
	})
	if err != nil || !coalesced || dup.ID != submitted.ID {
		t.Fatalf("expected idempotent coalescing onto %s, got %s (coalesced=%v)", submitted.ID, dup.ID, coalesced)
	}

	// Worker-A claims lease #1 (fencing token 1), consuming the tenant's sole concurrency slot (1/1).
	leaseA, ok := eng.ClaimNext("worker-A", 10*time.Second)
	if !ok {
		t.Fatal("expected worker-A to claim job")
	}

	// While Worker-A holds 1/1 tenant concurrency, a second job for the same tenant must wait.
	_, _, _ = eng.Submit(orchestrator.SubmitRequest{
		TenantID: "tenant-video",
		TaskType: "video.transcode.1080p",
	})
	if _, ok := eng.ClaimNext("worker-B", 10*time.Second); ok {
		t.Fatal("tenant MaxConcurrent=1 violated while worker-A lease is active")
	}

	// Simulate Worker-A stalling past its 10s lease TTL -> Reaper reclaims & frees quota!
	clk.Advance(11 * time.Second)
	if reaped := eng.ReapExpiredLeases(); reaped != 1 {
		t.Fatalf("expected 1 expired lease reaped, got %d", reaped)
	}
	clk.Advance(5 * time.Millisecond)

	// Worker-B claims the retried job with strictly higher FencingToken.
	leaseB, ok := eng.ClaimNext("worker-B", 10*time.Second)
	if !ok || leaseB.ID != submitted.ID {
		t.Fatalf("expected worker-B to claim retried job %s", submitted.ID)
	}
	if leaseB.FencingToken <= leaseA.FencingToken {
		t.Fatalf("fencing token must strictly increase: A=%d B=%d", leaseA.FencingToken, leaseB.FencingToken)
	}

	// Stalled zombie Worker-A wakes up and attempts to overwrite result using stale token -> MUST BE FENCED!
	err = eng.Complete(leaseA.ID, leaseA.FencingToken, []byte(`{"corrupt_zombie":true}`))
	if !errors.Is(err, orchestrator.ErrStaleFencingToken) {
		t.Fatalf("expected ErrStaleFencingToken for zombie worker-A, got %v", err)
	}

	// Legitimate Worker-B completes cleanly with current fencing token.
	if err := eng.Complete(leaseB.ID, leaseB.FencingToken, []byte(`{"url":"s3://out/clean.mp4"}`)); err != nil {
		t.Fatalf("worker-B complete failed: %v", err)
	}

	finalJob, err := eng.GetJob(submitted.ID)
	if err != nil || finalJob.Status != orchestrator.StatusSucceeded {
		t.Fatalf("expected SUCCEEDED, got %v (err=%v)", finalJob.Status, err)
	}
	if string(finalJob.Result) != `{"url":"s3://out/clean.mp4"}` {
		t.Fatalf("unexpected final result: %s", string(finalJob.Result))
	}
}

func TestChaosMultiWorkerRaceAndQuotaConvergence(t *testing.T) {
	cfg := orchestrator.DefaultConfig()
	cfg.DefaultLeaseTTL = 12 * time.Millisecond
	cfg.BaseRetryBackoff = 1 * time.Millisecond
	cfg.MaxRetryBackoff = 4 * time.Millisecond
	cfg.DefaultMaxAttempts = 3

	eng := orchestrator.NewEngine(cfg)
	tenants := []string{"ten-alpha", "ten-beta", "ten-gamma"}
	for _, ten := range tenants {
		eng.SetTenantPolicy(ten, orchestrator.TenantPolicy{MaxConcurrent: 3})
	}

	const totalJobs = 240
	jobIDs := make([]string, totalJobs)

	var prodWG sync.WaitGroup
	for p := 0; p < 6; p++ {
		prodWG.Add(1)
		go func(pid int) {
			defer prodWG.Done()
			for i := 0; i < totalJobs/6; i++ {
				idx := pid*(totalJobs/6) + i
				ten := tenants[idx%len(tenants)]
				j, _, err := eng.Submit(orchestrator.SubmitRequest{
					TenantID:    ten,
					TaskType:    "aigc.image.flux",
					Payload:     []byte(fmt.Sprintf("prompt-%d", idx)),
					MaxAttempts: 3,
				})
				if err != nil {
					t.Errorf("submit failed: %v", err)
					return
				}
				jobIDs[idx] = j.ID
			}
		}(p)
	}
	prodWG.Wait()

	var stopFlag atomic.Bool
	var workerWG sync.WaitGroup

	// Background lease reaper running every 3ms
	workerWG.Add(1)
	go func() {
		defer workerWG.Done()
		for !stopFlag.Load() {
			eng.ReapExpiredLeases()
			time.Sleep(3 * time.Millisecond)
		}
	}()

	// 12 concurrent workers injecting simulated stalls (zombie timeouts) and transient errors
	for w := 0; w < 12; w++ {
		workerWG.Add(1)
		go func(wid int) {
			defer workerWG.Done()
			workerName := fmt.Sprintf("worker-%02d", wid)
			var step uint64
			for !stopFlag.Load() {
				job, ok := eng.ClaimNext(workerName, 12*time.Millisecond)
				if !ok {
					time.Sleep(1 * time.Millisecond)
					continue
				}
				step++
				switch step % 5 {
				case 0:
					// Simulate stalled zombie worker sleeping past lease expiry, then attempting stale write
					time.Sleep(18 * time.Millisecond)
					_ = eng.Complete(job.ID, job.FencingToken, []byte("late-zombie"))
				case 1:
					// Simulate transient upstream model timeout
					_ = eng.Fail(job.ID, job.FencingToken, "upstream 503 model overloaded")
				default:
					// Healthy execution with heartbeat renewal
					_ = eng.RenewLease(job.ID, job.FencingToken, 15*time.Millisecond)
					_ = eng.Complete(job.ID, job.FencingToken, []byte("ok"))
				}
			}
		}(w)
	}

	// Wait until all 240 jobs reach terminal state (SUCCEEDED or DEAD_LETTER)
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		snap := eng.SnapshotMetrics()
		if snap.SucceededTotal+snap.DeadLetterTotal == totalJobs {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	stopFlag.Store(true)
	workerWG.Wait()

	snap := eng.SnapshotMetrics()
	if snap.SucceededTotal+snap.DeadLetterTotal != totalJobs {
		t.Fatalf("jobs did not converge: succeeded=%d dlq=%d total=%d",
			snap.SucceededTotal, snap.DeadLetterTotal, totalJobs)
	}
	if len(snap.ActiveInFlightByTen) != 0 {
		t.Fatalf("leaked tenant concurrency quota detected: %+v", snap.ActiveInFlightByTen)
	}
	if snap.FencedRejectsTotal == 0 || snap.ExpiredLeasesReaped == 0 {
		t.Fatalf("chaos suite must exercise lease reaping (%d) and zombie fencing (%d)",
			snap.ExpiredLeasesReaped, snap.FencedRejectsTotal)
	}
}
