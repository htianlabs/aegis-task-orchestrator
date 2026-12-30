package main

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luck-tian/aegis-task-orchestrator/orchestrator"
)

func main() {
	cfg := orchestrator.DefaultConfig()
	cfg.DefaultLeaseTTL = 15 * time.Millisecond
	cfg.BaseRetryBackoff = 1 * time.Millisecond
	cfg.MaxRetryBackoff = 5 * time.Millisecond
	cfg.DefaultMaxAttempts = 4

	eng := orchestrator.NewEngine(cfg)
	tenants := []string{"studio-enterprise", "indie-saas", "media-agency", "devtools-org"}
	for _, ten := range tenants {
		eng.SetTenantPolicy(ten, orchestrator.TenantPolicy{MaxConcurrent: 8})
	}

	const totalJobs = 2000
	t0 := time.Now()

	for i := 0; i < totalJobs; i++ {
		_, _, err := eng.Submit(orchestrator.SubmitRequest{
			TenantID:    tenants[i%len(tenants)],
			TaskType:    "aigc.video.gen",
			Payload:     []byte(`{"seconds":5,"fps":24}`),
			MaxAttempts: 4,
		})
		if err != nil {
			panic(err)
		}
	}

	var stop atomic.Bool
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			eng.ReapExpiredLeases()
			time.Sleep(3 * time.Millisecond)
		}
	}()

	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			name := fmt.Sprintf("gpu-worker-%02d", id)
			var n uint64
			for !stop.Load() {
				job, ok := eng.ClaimNext(name, 15*time.Millisecond)
				if !ok {
					time.Sleep(500 * time.Microsecond)
					continue
				}
				n++
				if n%20 == 0 {
					// 5% simulated zombie stall -> fenced rejection
					time.Sleep(20 * time.Millisecond)
					_ = eng.Complete(job.ID, job.FencingToken, []byte("zombie"))
				} else if n%10 == 0 {
					_ = eng.Fail(job.ID, job.FencingToken, "transient GPU OOM")
				} else {
					_ = eng.Complete(job.ID, job.FencingToken, []byte("asset://ok.mp4"))
				}
			}
		}(w)
	}

	for {
		s := eng.SnapshotMetrics()
		if s.SucceededTotal+s.DeadLetterTotal == totalJobs {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	stop.Store(true)
	wg.Wait()

	elapsed := time.Since(t0)
	fmt.Println("================================================================")
	fmt.Println(" aegis-task-orchestrator :: Distributed Lease-Fenced Chaos Sim")
	fmt.Println("================================================================")
	fmt.Printf("Jobs Converged   : %d multi-tenant async tasks in %v\n", totalJobs, elapsed.Round(time.Millisecond))
	fmt.Println("Prometheus Metrics Exposition:")
	fmt.Print(eng.PrometheusMetrics())
	fmt.Println("================================================================")
}
