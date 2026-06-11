package main

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Simulated Prometheus-style metrics
var (
	readBlockedCount      int64
	readSuccessCount      int64
	readBlockedDurationMs int64
	readQueueTimeMs       int64
	snapshotApplyCount    int64
	snapshotDurationMs     int64
)

type PeerState int32

const (
	StateNormal PeerState = iota
	StateApplyingSnapshot
)

type Peer struct {
	mu          sync.RWMutex
	state       PeerState
	regionID    uint64
	// pendingRead represents the RaftBatchSystem queue
	pendingRead chan chan error
}

func NewPeer(regionID uint64) *Peer {
	return &Peer{
		regionID:    regionID,
		state:       StateNormal,
		pendingRead: make(chan chan error, 100),
	}
}

// ApplySnapshot simulates asynchronous snapshot ingestion (Acceptance Criteria: Asynchronous Snapshot Ingestion)
func (p *Peer) ApplySnapshot() {
	p.mu.Lock()
	if p.state == StateApplyingSnapshot {
		p.mu.Unlock()
		return
	}
	p.state = StateApplyingSnapshot
	p.mu.Unlock()

	atomic.AddInt64(&snapshotApplyCount, 1)
	fmt.Println("[Peer] Started applying snapshot asynchronously...")
	
	// The heavy I/O operations (downloading, writing SSTs, ingestion) are run in a background task
	// to prevent blocking the main ApplyFsm thread loop (Acceptance Criteria: Asynchronous Snapshot Ingestion)
	go func() {
		start := time.Now()
		
		// Simulate heavy I/O and RocksDB ingestion (e.g. downloading and ingesting SSTs)
		time.Sleep(200 * time.Millisecond)
		
		p.mu.Lock()
		p.state = StateNormal
		p.mu.Unlock()
		
		duration := time.Since(start).Milliseconds()
		atomic.AddInt64(&snapshotDurationMs, duration)
		fmt.Printf("[Peer] Snapshot applied successfully in %dms\n", duration)
	}()
}

// ProcessReadIndex handles ReadIndex requests with fail-fast mechanism (Acceptance Criteria: Non-blocking & Fail-Fast)
func (p *Peer) ProcessReadIndex() error {
	start := time.Now()

	// Use RLock to check state quickly without blocking other readers
	p.mu.RLock()
	currentState := p.state
	p.mu.RUnlock()

	// Fail-Fast: If snapshot is being applied, return RegionNotReady immediately (Acceptance Criteria: Fail-Fast or Redirect)
	// This ensures ReadIndex requests do not block in the RaftBatchSystem queue (Acceptance Criteria: Non-blocking ReadIndex)
	if currentState == StateApplyingSnapshot {
		atomic.AddInt64(&readBlockedCount, 1)
		atomic.AddInt64(&readBlockedDurationMs, time.Since(start).Milliseconds())
		return errors.New("RegionNotReady: snapshot is being applied")
	}

	// Simulate normal ReadIndex processing (e.g., quorum check)
	time.Sleep(10 * time.Millisecond)
	
	atomic.AddInt64(&readSuccessCount, 1)
	queueTime := time.Since(start).Milliseconds()
	atomic.AddInt64(&readQueueTimeMs, queueTime)
	
	return nil
}

func main() {
	fmt.Println("Starting TiKV Snapshot Read-Block Mitigation Simulation...")
	
	peer := NewPeer(1)
	
	// 1. Start snapshot application (Asynchronous)
	peer.ApplySnapshot()
	
	// 2. Concurrently send ReadIndex requests during snapshot application
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			err := peer.ProcessReadIndex()
			if err != nil {
				fmt.Printf("[ReadIndex %d] Failed (Fail-Fast): %v\n", id, err)
			} else {
				fmt.Printf("[ReadIndex %d] Succeeded\n", id)
			}
		}(i)
	}
	
	// Wait for snapshot to finish applying
	time.Sleep(300 * time.Millisecond)
	
	// 3. Send ReadIndex request after snapshot is applied
	err := peer.ProcessReadIndex()
	if err != nil {
		fmt.Printf("[ReadIndex Post-Snap] Failed: %v\n", err)
	} else {
		fmt.Println("[ReadIndex Post-Snap] Succeeded")
	}
	
	wg.Wait()
	
	// 4. Metrics report (Acceptance Criteria: Metrics)
	fmt.Println("\n--- Prometheus Metrics ---")
	fmt.Printf("tikv_read_blocked_total: %d\n", atomic.LoadInt64(&readBlockedCount))
	fmt.Printf("tikv_read_success_total: %d\n", atomic.LoadInt64(&readSuccessCount))
	fmt.Printf("tikv_read_blocked_duration_ms: %dms\n", atomic.LoadInt64(&readBlockedDurationMs))
	fmt.Printf("tikv_read_queue_time_ms: %dms\n", atomic.LoadInt64(&readQueueTimeMs))
	fmt.Printf("tikv_snapshot_apply_total: %d\n", atomic.LoadInt64(&snapshotApplyCount))
	fmt.Printf("tikv_snapshot_duration_ms: %dms\n", atomic.LoadInt64(&snapshotDurationMs))
}
