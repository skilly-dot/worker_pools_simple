

// here i am focusing on memory leaks and panic and blocking tasks
//adding timeouts adding oflfoaading tasks etc

// THE PROBLEM TRACE:

// 1. Submit 1000 jobs
// for i := 0; i < 1000; i++ {
//     pool.Submit(func(ctx context.Context) error {
//         // Each job captures i and maybe large data
//         hugeData := make([]byte, 10*1024*1024) // 10MB each!
//         processHugeData(hugeData)
//         return nil
//     })
// }

// 2. Worker 1 picks up job #5, but it blocks forever
// 3. Worker 2 picks up job #6, it panics and dies
// 4. Remaining jobs (900+) are sitting in memory as closures
// 5. Each closure holds references to hugeData or other data
// 6. GC can't collect them because they're still referenced

// RESULT:
// - Memory usage skyrockets: 1000 * 10MB = 10GB!
// - GC overhead goes through the roof
// - Eventually OOM (Out of Memory)
package main

import (
    "context"
    "fmt"
    "log"
    "runtime"
    "sync"
    "sync/atomic"
    "time"
)

type SafeWorkerPool struct {
    workers      int
    queue        chan func(context.Context) error
    errCh        chan error
    wg           sync.WaitGroup
    ctx          context.Context
    cancel       context.CancelFunc
    
    // Safety features
    taskTimeout  time.Duration
    maxQueueSize int
    logger       *log.Logger
    
    // Metrics
    metrics struct {
        submitted   int64
        completed   int64
        failed      int64
        panics      int64
        timeouts    int64
        stuckJobs   int64
        memoryBytes int64
        workersDead int64
    }
    
    // Memory management
    memoryLimit  int64 // bytes
    gcThreshold  int64 // bytes
    mu           sync.Mutex
}

type SafePoolConfig struct {
    Workers      int
    QueueSize    int
    TaskTimeout  time.Duration
    MemoryLimit  int64 // bytes, 0 = no limit
    Logger       *log.Logger
}

func NewSafeWorkerPool(config SafePoolConfig) *SafeWorkerPool {
    if config.Workers == 0 {
        config.Workers = runtime.NumCPU()
    }
    if config.QueueSize == 0 {
        config.QueueSize = config.Workers * 10
    }
    if config.TaskTimeout == 0 {
        config.TaskTimeout = time.Minute * 5
    }
    if config.Logger == nil {
        config.Logger = log.New(log.Writer(), "[SAFE-POOL] ", log.LstdFlags)
    }
    
    ctx, cancel := context.WithCancel(context.Background())
    
    pool := &SafeWorkerPool{
        workers:      config.Workers,
        queue:        make(chan func(context.Context) error, config.QueueSize),
        errCh:        make(chan error, config.QueueSize),
        ctx:          ctx,
        cancel:       cancel,
        taskTimeout:  config.TaskTimeout,
        maxQueueSize: config.QueueSize,
        logger:       config.Logger,
        memoryLimit:  config.MemoryLimit,
        gcThreshold:  int64(float64(config.MemoryLimit) * 0.7),
    }
    
    return pool
}

func (p *SafeWorkerPool) Start() {
    p.logger.Printf("Starting pool with %d workers, queue size %d", 
        p.workers, p.maxQueueSize)
    
    // Start workers
    for i := 0; i < p.workers; i++ {
        p.wg.Add(1)
        go p.safeWorker(i)
    }
    
    // Start memory monitor
    go p.memoryMonitor()
    
    // Start queue monitor
    go p.queueMonitor()
}

func (p *SafeWorkerPool) safeWorker(id int) {
    defer p.wg.Done()
    
    // Each worker gets its own timeout context
    workerCtx, workerCancel := context.WithCancel(p.ctx)
    defer workerCancel()
    
    for {
        select {
        case job, ok := <-p.queue:
            if !ok {
                return
            }
            
            // Process job with full safety
            p.processJob(id, job)
            
        case <-workerCtx.Done():
            return
        }
    }
}

func (p *SafeWorkerPool) processJob(workerID int, job func(context.Context) error) {
    // Track job start
    start := time.Now()
    jobID := atomic.AddInt64(&p.metrics.submitted, 1)
    
    // Memory tracking
    if p.memoryLimit > 0 {
        // Estimate memory usage (simplified)
        atomic.AddInt64(&p.metrics.memoryBytes, 1024*1024) // 1MB estimate meer estimation ??NOTE
        defer atomic.AddInt64(&p.metrics.memoryBytes, -1024*1024)
    }
    
    // Panic recovery for the worker
    defer func() {
        if r := recover(); r != nil {
            atomic.AddInt64(&p.metrics.panics, 1)
            atomic.AddInt64(&p.metrics.workersDead, 1)
            p.logger.Printf("Worker %d panicked: %v", workerID, r)
            
            // Restart worker
            go p.restartWorker(workerID)
        }
    }()
    
    // Job-specific timeout
    jobCtx, jobCancel := context.WithTimeout(p.ctx, p.taskTimeout)
    defer jobCancel()
    
    // Run job with timeout
    done := make(chan error, 1)
    go func() {
        defer func() {
            if r := recover(); r != nil {
                done <- fmt.Errorf("job panicked: %v", r)
            }
        }()
        done <- job(jobCtx)
    }()
    
    select {
    case err := <-done:
        elapsed := time.Since(start)
        if err != nil {
            atomic.AddInt64(&p.metrics.failed, 1)
            p.logger.Printf("Job %d failed after %v: %v", jobID, elapsed, err)
            p.errCh <- fmt.Errorf("job %d: %w", jobID, err)
        } else {
            atomic.AddInt64(&p.metrics.completed, 1)
            p.logger.Printf("Job %d completed in %v", jobID, elapsed)
        }
        
    case <-jobCtx.Done():
        // Job timed out or context cancelled
        atomic.AddInt64(&p.metrics.timeouts, 1)
        atomic.AddInt64(&p.metrics.stuckJobs, 1)
        p.logger.Printf("Job %d timed out after %v", jobID, p.taskTimeout)
        p.errCh <- fmt.Errorf("job %d: timeout after %v", jobID, p.taskTimeout)
        
        // Force cleanup of stuck job
        if p.ctx.Err() == nil {
            // Only log, don't cancel the whole pool for one stuck job
            p.logger.Printf("Warning: Job %d is stuck, but pool continues", jobID)
        }
    }
}

func (p *SafeWorkerPool) restartWorker(id int) {
    // Exponential backoff for restarts
    backoff := time.Second
    //maxBackoff := time.Minute
    
    for {
        select {
        case <-p.ctx.Done():
            return
        default:
            p.logger.Printf("Restarting worker %d (backoff: %v)", id, backoff)
            time.Sleep(backoff)
            
            p.wg.Add(1)
            go p.safeWorker(id)
            
            // Reset backoff on success
            atomic.AddInt64(&p.metrics.workersDead, -1)
            return
        }
    }
}

func (p *SafeWorkerPool) memoryMonitor() {
    if p.memoryLimit == 0 {
        return // No memory limit configured
    }
    
    ticker := time.NewTicker(time.Second * 10)
    defer ticker.Stop()
    
    for {
        select {
        case <-ticker.C:
            var m runtime.MemStats
            runtime.ReadMemStats(&m)
            
            currentMem := int64(m.HeapAlloc)
            usagePercent := float64(currentMem) / float64(p.memoryLimit) * 100
            
            if currentMem > p.gcThreshold {
                p.logger.Printf("Memory: %.2f MB (%.1f%% of limit), forcing GC", 
                    float64(currentMem)/1024/1024, usagePercent)
                runtime.GC()
                
                // If still too high, cancel some jobs
                if currentMem > p.memoryLimit {
                    p.logger.Printf("CRITICAL: Memory exceeded limit! Cancelling jobs...")
                    p.cancel()
                    return
                }
            }
            
        case <-p.ctx.Done():
            return
        }
    }
}

func (p *SafeWorkerPool) queueMonitor() {
    ticker := time.NewTicker(time.Second * 5)
    defer ticker.Stop()
    
    for {
        select {
        case <-ticker.C:
            queueLen := len(p.queue)
            if queueLen > p.maxQueueSize/2 {
                p.logger.Printf("Queue: %d/%d (%.1f%%)", 
                    queueLen, p.maxQueueSize, 
                    float64(queueLen)/float64(p.maxQueueSize)*100)
            }
            
            // Emergency: if queue is full and workers are stuck
            if queueLen == p.maxQueueSize {
                if atomic.LoadInt64(&p.metrics.stuckJobs) > int64(p.workers) {
                    p.logger.Printf("EMERGENCY: Queue full and workers stuck!")
                    // Force restart of all workers
                    p.cancel()
                    return
                }
            }
            
        case <-p.ctx.Done():
            return
        }
    }
}

func (p *SafeWorkerPool) Submit(job func(context.Context) error) error {
    select {
    case p.queue <- job:
        return nil
    case <-p.ctx.Done():
        return fmt.Errorf("pool is shutting down")
    default:
        // Queue is full - implement backpressure
        p.logger.Printf("Queue full, waiting for space...")
        select {
        case p.queue <- job:
            return nil
        case <-p.ctx.Done():
            return fmt.Errorf("pool is shutting down")
        }
    }
}

func (p *SafeWorkerPool) Errors() <-chan error {
    return p.errCh
}

func (p *SafeWorkerPool) Stop() {
    p.logger.Printf("Stopping pool...")
    p.cancel()
    close(p.queue)
    p.wg.Wait()
    close(p.errCh)
    
    // Final metrics
    p.logger.Printf("Pool stopped. Metrics:")
    p.logger.Printf("  Submitted: %d", atomic.LoadInt64(&p.metrics.submitted))
    p.logger.Printf("  Completed: %d", atomic.LoadInt64(&p.metrics.completed))
    p.logger.Printf("  Failed:    %d", atomic.LoadInt64(&p.metrics.failed))
    p.logger.Printf("  Panics:    %d", atomic.LoadInt64(&p.metrics.panics))
    p.logger.Printf("  Timeouts:  %d", atomic.LoadInt64(&p.metrics.timeouts))
    p.logger.Printf("  Stuck:     %d", atomic.LoadInt64(&p.metrics.stuckJobs))
}

func main() {
    // Create safe pool with limits
    pool := NewSafeWorkerPool(SafePoolConfig{
        Workers:     4,
        QueueSize:   100,
        TaskTimeout: 5 * time.Second, // Each task max 5 seconds
        MemoryLimit: 500 * 1024 * 1024, // 500MB limit
        Logger:      log.Default(),
    })
    
    pool.Start()
    defer pool.Stop()
    
    // Submit 1000 jobs with various danger scenarios
    for i := 0; i < 1000; i++ {
        i := i
        err := pool.Submit(func(ctx context.Context) error {
            // SIMULATE VARIOUS THREATS:
            
            if i%10 == 0 {
                // Threat 1: Panic
                panic("simulated panic")
            }
            
            if i%15 == 0 {
                // Threat 2: Deadlock
                select {} // Blocks forever
                return nil  //it is unreachble due to the simulated blocking task above
            }
            
            if i%20 == 0 {
                // Threat 3: Memory leak
                huge := make([]byte, 10*1024*1024) // 10MB
                // Forget to free it!
                _ = huge
                time.Sleep(100 * time.Millisecond)
                return nil
            }
            
            // Normal task
            time.Sleep(time.Millisecond * 100)
            return nil
        })
        
        if err != nil {
            log.Printf("Failed to submit job %d: %v", i, err)
            break
        }
    }
    
    // Monitor errors
    go func() {
        for err := range pool.Errors() {
            log.Printf("Job error: %v", err)
        }
    }()
    
    // Wait for completion or emergency stop
    select {
    case <-time.After(time.Minute):
        log.Println("Timeout waiting for jobs")
    case <-pool.ctx.Done():
        log.Println("Pool stopped due to emergency")
    }
}

// My Setup:
// - 4 workers processing
// - Queue size: 100
// - 1000 jobs submitted in a tight loop

// The "Queue Full" messages mean:
// - Workers are busy (4 jobs running)
// - Queue has 100 jobs waiting (FULL)
// - Main loop tries to submit job #105, but queue is full
// - So it BLOCKS until a worker finishes and frees a slot

// This is BACKPRESSURE in action! this helps monitor queues and memory well