// Package orchestrator implements a fault-tolerant, lease-fenced async job scheduler
// with per-tenant concurrency quotas, token-bucket rate limiting, idempotency coalescing,
// and automatic quota recovery on worker timeouts—designed for long-running AIGC media
// and distributed backend pipelines.
package orchestrator

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"strings"
	"sync"
	"time"
)

var (
	ErrJobNotFound        = errors.New("aegis: job not found")
	ErrStaleFencingToken  = errors.New("aegis: stale fencing token rejected (zombie worker fenced)")
	ErrTenantQuotaReached = errors.New("aegis: tenant rate limit exceeded")
	ErrInvalidSubmission  = errors.New("aegis: tenant_id and task_type are required")
)

type JobStatus string

const (
	StatusQueued     JobStatus = "QUEUED"
	StatusLeased     JobStatus = "LEASED"
	StatusSucceeded  JobStatus = "SUCCEEDED"
	StatusDeadLetter JobStatus = "DEAD_LETTER"
)

type SubmitRequest struct {
	TenantID       string
	IdempotencyKey string
	TaskType       string
	Payload        []byte
	MaxAttempts    int
}

type Job struct {
	ID             string
	TenantID       string
	IdempotencyKey string
	TaskType       string
	Payload        []byte

	Status       JobStatus
	Attempt      int
	MaxAttempts  int
	FencingToken uint64
	LeaseOwner   string
	LeaseExpiry  time.Time
	NextReadyAt  time.Time

	Result    []byte
	LastError string
	CreatedAt time.Time
	UpdatedAt time.Time
}

func (j *Job) clone() Job {
	cp := *j
	if j.Payload != nil {
		cp.Payload = append([]byte(nil), j.Payload...)
	}
	if j.Result != nil {
		cp.Result = append([]byte(nil), j.Result...)
	}
	return cp
}

type TenantPolicy struct {
	MaxConcurrent int     // Maximum simultaneous LEASED jobs per tenant
	RatePerSecond float64 // Token-bucket sustained submission rate (0 = unlimited)
	Burst         int     // Token-bucket burst capacity
}

type tokenBucket struct {
	tokens   float64
	capacity float64
	rate     float64
	lastRef  time.Time
}

func (b *tokenBucket) allow(now time.Time) bool {
	if b.rate <= 0 {
		return true
	}
	elapsed := now.Sub(b.lastRef).Seconds()
	if elapsed > 0 {
		b.tokens = math.Min(b.capacity, b.tokens+elapsed*b.rate)
		b.lastRef = now
	}
	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}

type Config struct {
	DefaultLeaseTTL    time.Duration
	DefaultMaxAttempts int
	BaseRetryBackoff   time.Duration
	MaxRetryBackoff    time.Duration
	DefaultPolicy      TenantPolicy
	Clock              func() time.Time
}

func DefaultConfig() Config {
	return Config{
		DefaultLeaseTTL:    15 * time.Second,
		DefaultMaxAttempts: 3,
		BaseRetryBackoff:   50 * time.Millisecond,
		MaxRetryBackoff:    2 * time.Second,
		DefaultPolicy: TenantPolicy{
			MaxConcurrent: 4,
			RatePerSecond: 0,
			Burst:         0,
		},
		Clock: time.Now,
	}
}

type MetricsSnapshot struct {
	SubmittedTotal      uint64
	IdempotentHitsTotal uint64
	LeasedTotal         uint64
	SucceededTotal      uint64
	RetriedTotal        uint64
	DeadLetterTotal     uint64
	ExpiredLeasesReaped uint64
	FencedRejectsTotal  uint64
	ActiveInFlightByTen map[string]int
}

type Engine struct {
	mu       sync.Mutex
	cfg      Config
	seqGen   uint64
	fenceGen uint64

	jobs        map[string]*Job
	order       []string
	idemIndex   map[string]string // "tenant_id\x00idempotency_key" -> job_id
	policies    map[string]TenantPolicy
	buckets     map[string]*tokenBucket
	inFlight    map[string]int
	rrTenantIdx int

	metrics MetricsSnapshot
}

func NewEngine(cfg Config) *Engine {
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.DefaultLeaseTTL <= 0 {
		cfg.DefaultLeaseTTL = 15 * time.Second
	}
	if cfg.DefaultMaxAttempts <= 0 {
		cfg.DefaultMaxAttempts = 3
	}
	if cfg.BaseRetryBackoff <= 0 {
		cfg.BaseRetryBackoff = 50 * time.Millisecond
	}
	if cfg.MaxRetryBackoff < cfg.BaseRetryBackoff {
		cfg.MaxRetryBackoff = cfg.BaseRetryBackoff * 10
	}
	if cfg.DefaultPolicy.MaxConcurrent <= 0 {
		cfg.DefaultPolicy.MaxConcurrent = 4
	}
	return &Engine{
		cfg:       cfg,
		jobs:      make(map[string]*Job),
		idemIndex: make(map[string]string),
		policies:  make(map[string]TenantPolicy),
		buckets:   make(map[string]*tokenBucket),
		inFlight:  make(map[string]int),
	}
}

func (e *Engine) SetTenantPolicy(tenantID string, policy TenantPolicy) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if policy.MaxConcurrent <= 0 {
		policy.MaxConcurrent = e.cfg.DefaultPolicy.MaxConcurrent
	}
	e.policies[tenantID] = policy
	if policy.RatePerSecond > 0 {
		burst := float64(policy.Burst)
		if burst < 1 {
			burst = math.Max(1, policy.RatePerSecond)
		}
		e.buckets[tenantID] = &tokenBucket{
			tokens:   burst,
			capacity: burst,
			rate:     policy.RatePerSecond,
			lastRef:  e.cfg.Clock(),
		}
	} else {
		delete(e.buckets, tenantID)
	}
}

func (e *Engine) policyForLocked(tenantID string) TenantPolicy {
	if p, ok := e.policies[tenantID]; ok {
		return p
	}
	return e.cfg.DefaultPolicy
}

// Submit enqueues a new async job or coalesces onto an existing ticket if IdempotencyKey matches.
func (e *Engine) Submit(req SubmitRequest) (Job, bool, error) {
	if strings.TrimSpace(req.TenantID) == "" || strings.TrimSpace(req.TaskType) == "" {
		return Job{}, false, ErrInvalidSubmission
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	now := e.cfg.Clock()
	if req.IdempotencyKey != "" {
		idemKey := req.TenantID + "\x00" + req.IdempotencyKey
		if existingID, ok := e.idemIndex[idemKey]; ok {
			if existing, exists := e.jobs[existingID]; exists {
				e.metrics.IdempotentHitsTotal++
				return existing.clone(), true, nil
			}
		}
	}

	if bucket, ok := e.buckets[req.TenantID]; ok {
		if !bucket.allow(now) {
			return Job{}, false, ErrTenantQuotaReached
		}
	}

	e.seqGen++
	jobID := fmt.Sprintf("job-%06d", e.seqGen)
	maxAtt := req.MaxAttempts
	if maxAtt <= 0 {
		maxAtt = e.cfg.DefaultMaxAttempts
	}

	job := &Job{
		ID:             jobID,
		TenantID:       req.TenantID,
		IdempotencyKey: req.IdempotencyKey,
		TaskType:       req.TaskType,
		Payload:        append([]byte(nil), req.Payload...),
		Status:         StatusQueued,
		MaxAttempts:    maxAtt,
		NextReadyAt:    now,
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	e.jobs[jobID] = job
	e.order = append(e.order, jobID)
	if req.IdempotencyKey != "" {
		e.idemIndex[req.TenantID+"\x00"+req.IdempotencyKey] = jobID
	}
	e.metrics.SubmittedTotal++
	return job.clone(), false, nil
}

// ClaimNext atomically claims the next ready job whose tenant has available concurrency quota,
// issuing a strictly monotonic FencingToken that fences off any previously stalled worker.
func (e *Engine) ClaimNext(workerID string, leaseTTL time.Duration) (Job, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()

	now := e.cfg.Clock()
	if leaseTTL <= 0 {
		leaseTTL = e.cfg.DefaultLeaseTTL
	}

	n := len(e.order)
	if n == 0 {
		return Job{}, false
	}

	start := e.rrTenantIdx % n
	for offset := 0; offset < n; offset++ {
		idx := (start + offset) % n
		j := e.jobs[e.order[idx]]
		if j.Status != StatusQueued || now.Before(j.NextReadyAt) {
			continue
		}
		pol := e.policyForLocked(j.TenantID)
		if e.inFlight[j.TenantID] >= pol.MaxConcurrent {
			continue
		}

		e.fenceGen++
		j.Status = StatusLeased
		j.Attempt++
		j.FencingToken = e.fenceGen
		j.LeaseOwner = workerID
		j.LeaseExpiry = now.Add(leaseTTL)
		j.UpdatedAt = now

		e.inFlight[j.TenantID]++
		e.rrTenantIdx = (idx + 1) % n
		e.metrics.LeasedTotal++
		return j.clone(), true
	}

	return Job{}, false
}

// RenewLease extends an active lease only if fencingToken still matches the latest claim.
func (e *Engine) RenewLease(jobID string, fencingToken uint64, extendBy time.Duration) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	j, ok := e.jobs[jobID]
	if !ok {
		return ErrJobNotFound
	}
	if j.Status != StatusLeased || j.FencingToken != fencingToken {
		e.metrics.FencedRejectsTotal++
		return ErrStaleFencingToken
	}
	if extendBy <= 0 {
		extendBy = e.cfg.DefaultLeaseTTL
	}
	now := e.cfg.Clock()
	j.LeaseExpiry = now.Add(extendBy)
	j.UpdatedAt = now
	return nil
}

// Complete commits a job's output and releases its tenant concurrency slot, rejecting stale fencing tokens.
func (e *Engine) Complete(jobID string, fencingToken uint64, result []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	j, ok := e.jobs[jobID]
	if !ok {
		return ErrJobNotFound
	}
	if j.Status != StatusLeased || j.FencingToken != fencingToken {
		e.metrics.FencedRejectsTotal++
		return ErrStaleFencingToken
	}

	now := e.cfg.Clock()
	j.Status = StatusSucceeded
	j.Result = append([]byte(nil), result...)
	j.LeaseOwner = ""
	j.UpdatedAt = now

	e.releaseQuotaLocked(j.TenantID)
	e.metrics.SucceededTotal++
	return nil
}

// Fail records an execution failure, releases the active concurrency quota immediately,
// and either schedules an exponential-jitter retry or converges the job to DEAD_LETTER.
func (e *Engine) Fail(jobID string, fencingToken uint64, reason string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	j, ok := e.jobs[jobID]
	if !ok {
		return ErrJobNotFound
	}
	if j.Status != StatusLeased || j.FencingToken != fencingToken {
		e.metrics.FencedRejectsTotal++
		return ErrStaleFencingToken
	}

	now := e.cfg.Clock()
	j.LastError = reason
	j.LeaseOwner = ""
	j.UpdatedAt = now
	e.releaseQuotaLocked(j.TenantID)

	e.rescheduleOrDeadLetterLocked(j, now)
	return nil
}

// ReapExpiredLeases scans active leases past their LeaseExpiry, releases leaked tenant concurrency
// quotas, invalidates the stalled worker's fencing token, and re-queues or dead-letters the job.
func (e *Engine) ReapExpiredLeases() int {
	e.mu.Lock()
	defer e.mu.Unlock()

	now := e.cfg.Clock()
	reaped := 0
	for _, id := range e.order {
		j := e.jobs[id]
		if j.Status == StatusLeased && !now.Before(j.LeaseExpiry) {
			j.LastError = "worker lease expired before completion"
			j.LeaseOwner = ""
			j.UpdatedAt = now
			// Bump fenceGen so the stalled worker's old token can never match again.
			e.fenceGen++
			j.FencingToken = e.fenceGen
			e.releaseQuotaLocked(j.TenantID)
			e.metrics.ExpiredLeasesReaped++
			e.rescheduleOrDeadLetterLocked(j, now)
			reaped++
		}
	}
	return reaped
}

func (e *Engine) rescheduleOrDeadLetterLocked(j *Job, now time.Time) {
	if j.Attempt >= j.MaxAttempts {
		j.Status = StatusDeadLetter
		e.metrics.DeadLetterTotal++
		return
	}
	j.Status = StatusQueued
	j.NextReadyAt = now.Add(e.fullJitterBackoff(j.Attempt))
	e.metrics.RetriedTotal++
}

func (e *Engine) fullJitterBackoff(attempt int) time.Duration {
	shift := attempt - 1
	if shift > 10 {
		shift = 10
	}
	ceil := e.cfg.BaseRetryBackoff * time.Duration(1<<shift)
	if ceil > e.cfg.MaxRetryBackoff {
		ceil = e.cfg.MaxRetryBackoff
	}
	if ceil <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(ceil) + 1))
}

func (e *Engine) releaseQuotaLocked(tenantID string) {
	cur := e.inFlight[tenantID]
	if cur <= 1 {
		delete(e.inFlight, tenantID)
	} else {
		e.inFlight[tenantID] = cur - 1
	}
}

func (e *Engine) GetJob(jobID string) (Job, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	j, ok := e.jobs[jobID]
	if !ok {
		return Job{}, ErrJobNotFound
	}
	return j.clone(), nil
}

func (e *Engine) SnapshotMetrics() MetricsSnapshot {
	e.mu.Lock()
	defer e.mu.Unlock()
	cp := e.metrics
	cp.ActiveInFlightByTen = make(map[string]int, len(e.inFlight))
	for k, v := range e.inFlight {
		cp.ActiveInFlightByTen[k] = v
	}
	return cp
}

// PrometheusMetrics renders operational counters in standard Prometheus text exposition format.
func (e *Engine) PrometheusMetrics() string {
	snap := e.SnapshotMetrics()
	var b strings.Builder
	fmt.Fprintf(&b, "aegis_jobs_submitted_total %d\n", snap.SubmittedTotal)
	fmt.Fprintf(&b, "aegis_jobs_idempotent_hits_total %d\n", snap.IdempotentHitsTotal)
	fmt.Fprintf(&b, "aegis_jobs_leased_total %d\n", snap.LeasedTotal)
	fmt.Fprintf(&b, "aegis_jobs_succeeded_total %d\n", snap.SucceededTotal)
	fmt.Fprintf(&b, "aegis_jobs_retried_total %d\n", snap.RetriedTotal)
	fmt.Fprintf(&b, "aegis_jobs_dead_letter_total %d\n", snap.DeadLetterTotal)
	fmt.Fprintf(&b, "aegis_leases_expired_reaped_total %d\n", snap.ExpiredLeasesReaped)
	fmt.Fprintf(&b, "aegis_fencing_rejects_total %d\n", snap.FencedRejectsTotal)

	tenants := make([]string, 0, len(snap.ActiveInFlightByTen))
	for t := range snap.ActiveInFlightByTen {
		tenants = append(tenants, t)
	}
	sort.Strings(tenants)
	for _, t := range tenants {
		fmt.Fprintf(&b, "aegis_tenant_inflight_jobs{tenant=%q} %d\n", t, snap.ActiveInFlightByTen[t])
	}
	return b.String()
}
