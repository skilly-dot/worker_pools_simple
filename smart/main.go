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

// ============================================
// 1. TASK DEFINITIONS WITH METADATA
// ============================================

type TaskType int

const (
    TaskTypeRealtime TaskType = iota // Must process ASAP
    TaskTypeHigh                      // High priority
    TaskTypeNormal                    // Standard priority
    TaskTypeLow                       // Low priority
    TaskTypeBatch                     // Background, can wait
)

type TaskPriority int

const (
    PriorityRealtime TaskPriority = 100 // Highest
    PriorityHigh     TaskPriority = 75
    PriorityNormal   TaskPriority = 50
    PriorityLow      TaskPriority = 25
    PriorityBatch    TaskPriority = 0  // Lowest
)

type Task struct {
    ID          int
    Type        TaskType
    Priority    TaskPriority
    Data        interface{}
    CreatedAt   time.Time
    Deadline    *time.Time // Optional deadline
    EstimatedMs int        // Estimated duration in ms
    RetryCount  int
    MaxRetries  int
    Function    func(context.Context, interface{}) (interface{}, error)
    
    // For tracking
    SubmittedAt  time.Time
    StartedAt    time.Time
    CompletedAt  time.Time
    WaitTime     time.Duration
    ExecuteTime  time.Duration
}

// ============================================
// 2. TASK ANALYZER - Predicts and Classifies
// ============================================

type TaskAnalyzer struct {
    // Historical data for predictions
    history      map[string]*TaskHistory
    mu           sync.RWMutex
    modelVersion int
}

type TaskHistory struct {
    Type         TaskType
    MinDuration  time.Duration
    MaxDuration  time.Duration
    AvgDuration  time.Duration
    SampleCount  int
    LastExecuted time.Time
    FailureRate  float64
}

func NewTaskAnalyzer() *TaskAnalyzer {
    return &TaskAnalyzer{
        history: make(map[string]*TaskHistory),
    }
}

func (ta *TaskAnalyzer) Analyze(task Task) TaskAnalysis {
    ta.mu.RLock()
    defer ta.mu.RUnlock()
    
    analysis := TaskAnalysis{
        TaskID:      task.ID,
        EstimatedMs: task.EstimatedMs,
        Priority:    task.Priority,
        Type:        task.Type,
    }
    
    // 1. Check if we have history for this task type
    key := fmt.Sprintf("%T", task.Data) // Use data type as key
    if hist, exists := ta.history[key]; exists {
        // Predict based on historical data
        analysis.EstimatedMs = int(hist.AvgDuration.Milliseconds())
        analysis.Confidence = 0.8
        
        // Adjust priority based on historical performance
        if hist.FailureRate > 0.2 {
            analysis.Priority += 10 // Boost priority if failure-prone
        }
    }
    
    // 2. Check deadline urgency
    if task.Deadline != nil {
        urgency := time.Until(*task.Deadline)
        if urgency < time.Millisecond*100 {
            analysis.Priority = PriorityRealtime
            analysis.Urgent = true
        } else if urgency < time.Second {
            analysis.Priority = PriorityHigh
            analysis.Urgent = true
        }
    }
    
    // 3. Dynamic priority adjustment based on queue length
    analysis.AdjustedPriority = analysis.Priority
    
    return analysis
}

func (ta *TaskAnalyzer) RecordCompletion(task Task, duration time.Duration, err error) {
    ta.mu.Lock()
    defer ta.mu.Unlock()
    
    key := fmt.Sprintf("%T", task.Data)
    hist, exists := ta.history[key]
    if !exists {
        hist = &TaskHistory{
            Type: task.Type,
        }
        ta.history[key] = hist
    }
    
    // Update stats
    hist.SampleCount++
    hist.LastExecuted = time.Now()
    hist.MinDuration = minDuration(hist.MinDuration, duration)
    hist.MaxDuration = maxDuration(hist.MaxDuration, duration)
    
    // Exponential moving average
    if hist.AvgDuration == 0 {
        hist.AvgDuration = duration
    } else {
        hist.AvgDuration = time.Duration(
            float64(hist.AvgDuration)*0.7 + float64(duration)*0.3,
        )
    }
    
    if err != nil {
        hist.FailureRate = hist.FailureRate*0.8 + 0.2
    } else {
        hist.FailureRate = hist.FailureRate * 0.9
    }
}

type TaskAnalysis struct {
    TaskID            int
    EstimatedMs       int
    Priority          TaskPriority
    AdjustedPriority  TaskPriority
    Type              TaskType
    Confidence        float64
    Urgent            bool
    RecommendedQueue  string
}

// ============================================
// 3. SMART WORKER POOL WITH MULTI-QUEUE
// ============================================

type SmartWorkerPool struct {
    // Multiple priority queues
    realtimeQueue chan Task // Highest priority
    highQueue     chan Task
    normalQueue   chan Task
    lowQueue      chan Task
    batchQueue    chan Task
    
    // Workers
    workers       int
    wg            sync.WaitGroup
    ctx           context.Context
    cancel        context.CancelFunc
    
    // Smart components
    analyzer      *TaskAnalyzer
    scheduler     *TaskScheduler
    metrics       *PoolMetrics
    logger        *log.Logger
    
    // Load balancer
    loadBalancer  *LoadBalancer
    
    // Dynamic worker allocation
    realtimeWorkers int32
    highWorkers     int32
    normalWorkers   int32
    lowWorkers      int32
    batchWorkers    int32
    workerAllocMu   sync.RWMutex
}

type PoolConfig struct {
    Workers          int
    QueueSizes       map[TaskType]int
    Analyzer         *TaskAnalyzer
    Logger           *log.Logger
    EnableDynamicAllocation bool
}

func NewSmartWorkerPool(config PoolConfig) *SmartWorkerPool {
    if config.Workers == 0 {
        config.Workers = runtime.NumCPU() * 2
    }
    if config.QueueSizes == nil {
        config.QueueSizes = map[TaskType]int{
            TaskTypeRealtime: 10,  // Small, fast processing
            TaskTypeHigh:     50,
            TaskTypeNormal:   200,
            TaskTypeLow:      500,
            TaskTypeBatch:    1000,
        }
    }
    if config.Analyzer == nil {
        config.Analyzer = NewTaskAnalyzer()
    }
    if config.Logger == nil {
        config.Logger = log.Default()
    }
    
    ctx, cancel := context.WithCancel(context.Background())
    
    pool := &SmartWorkerPool{
        realtimeQueue: make(chan Task, config.QueueSizes[TaskTypeRealtime]),
        highQueue:     make(chan Task, config.QueueSizes[TaskTypeHigh]),
        normalQueue:   make(chan Task, config.QueueSizes[TaskTypeNormal]),
        lowQueue:      make(chan Task, config.QueueSizes[TaskTypeLow]),
        batchQueue:    make(chan Task, config.QueueSizes[TaskTypeBatch]),
        workers:       config.Workers,
        ctx:           ctx,
        cancel:        cancel,
        analyzer:      config.Analyzer,
        logger:        config.Logger,
        metrics:       NewPoolMetrics(),
        scheduler:     NewTaskScheduler(),
        loadBalancer:  NewLoadBalancer(),
    }
    
    // Initialize worker allocation
    pool.rebalanceWorkers()
    
    return pool
}

func (p *SmartWorkerPool) Start() {
    p.logger.Printf("Starting SmartWorkerPool with %d workers", p.workers)
    
    // Start workers for each queue type
    for i := 0; i < int(atomic.LoadInt32(&p.realtimeWorkers)); i++ {
        p.wg.Add(1)
        go p.realtimeWorker(i)
    }
    
    for i := 0; i < int(atomic.LoadInt32(&p.highWorkers)); i++ {
        p.wg.Add(1)
        go p.highPriorityWorker(i)
    }
    
    for i := 0; i < int(atomic.LoadInt32(&p.normalWorkers)); i++ {
        p.wg.Add(1)
        go p.normalWorker(i)
    }
    
    for i := 0; i < int(atomic.LoadInt32(&p.lowWorkers)); i++ {
        p.wg.Add(1)
        go p.lowPriorityWorker(i)
    }
    
    for i := 0; i < int(atomic.LoadInt32(&p.batchWorkers)); i++ {
        p.wg.Add(1)
        go p.batchWorker(i)
    }
    
    // Start scheduler and load balancer
    go p.scheduler.Run(p)
    go p.loadBalancer.Monitor(p)
    
    // Start metrics collector
    go p.metrics.Collect(p)
}

// ============================================
// 4. SPECIALIZED WORKERS FOR EACH QUEUE
// ============================================

func (p *SmartWorkerPool) realtimeWorker(id int) {
    defer p.wg.Done()
    p.logger.Printf("Realtime worker %d started", id)
    
    for {
        select {
        case task, ok := <-p.realtimeQueue:
            if !ok {
                return
            }
            p.executeTask(task, "realtime", id)
            
        case <-p.ctx.Done():
            return
        }
    }
}

func (p *SmartWorkerPool) highPriorityWorker(id int) {
    defer p.wg.Done()
    
    for {
        select {
        case task, ok := <-p.highQueue:
            if !ok {
                return
            }
            p.executeTask(task, "high", id)
            
        case <-p.ctx.Done():
            return
        }
    }
}

func (p *SmartWorkerPool) normalWorker(id int) {
    defer p.wg.Done()
    
    for {
        select {
        case task, ok := <-p.normalQueue:
            if !ok {
                return
            }
            p.executeTask(task, "normal", id)
            
        case <-p.ctx.Done():
            return
        }
    }
}

func (p *SmartWorkerPool) lowPriorityWorker(id int) {
    defer p.wg.Done()
    
    for {
        select {
        case task, ok := <-p.lowQueue:
            if !ok {
                return
            }
            p.executeTask(task, "low", id)
            
        case <-p.ctx.Done():
            return
        }
    }
}

func (p *SmartWorkerPool) batchWorker(id int) {
    defer p.wg.Done()
    
    for {
        select {
        case task, ok := <-p.batchQueue:
            if !ok {
                return
            }
            p.executeTask(task, "batch", id)
            
        case <-p.ctx.Done():
            return
        }
    }
}

// ============================================
// 5. TASK EXECUTION WITH INTELLIGENT HANDLING
// ============================================

func (p *SmartWorkerPool) executeTask(task Task, queueType string, workerID int) {
    start := time.Now()
    task.StartedAt = start
    
    // Record metrics
    p.metrics.RecordStart(task, queueType)
    
    // Execute with timeout and panic recovery
    _, err := p.safeExecute(task)
    
    duration := time.Since(start)
    task.CompletedAt = time.Now()
    task.ExecuteTime = duration
    task.WaitTime = task.StartedAt.Sub(task.SubmittedAt)
    
    // Record completion
    p.analyzer.RecordCompletion(task, duration, err)
    p.metrics.RecordCompletion(task, queueType, duration, err)
    
    // Log slow tasks
    if duration > time.Millisecond*100 && task.Type != TaskTypeBatch {
        p.logger.Printf("WARNING: Slow task %d took %v on %s worker %d", 
            task.ID, duration, queueType, workerID)
    }
    
    // Log if we missed deadline
    if task.Deadline != nil && time.Now().After(*task.Deadline) {
        p.logger.Printf("WARNING: Task %d missed deadline by %v", 
            task.ID, time.Since(*task.Deadline))
        p.metrics.RecordDeadlineMiss(task)
    }
}

func (p *SmartWorkerPool) safeExecute(task Task) (interface{}, error) {
    // Create a channel for result
    resultCh := make(chan struct {
        result interface{}
        err    error
    }, 1)
    
    // Execute in goroutine with panic recovery
    go func() {
        defer func() {
            if r := recover(); r != nil {
                resultCh <- struct {
                    result interface{}
                    err    error
                }{nil, fmt.Errorf("panic: %v", r)}
            }
        }()
        
        result, err := task.Function(p.ctx, task.Data)
        resultCh <- struct {
            result interface{}
            err    error
        }{result, err}
    }()
    
    // Set timeout based on task type
    timeout := p.getTimeoutForTask(task)
    
    select {
    case res := <-resultCh:
        return res.result, res.err
    case <-time.After(timeout):
        return nil, fmt.Errorf("task %d timed out after %v", task.ID, timeout)
    case <-p.ctx.Done():
        return nil, fmt.Errorf("pool shutting down")
    }
}

func (p *SmartWorkerPool) getTimeoutForTask(task Task) time.Duration {
    switch task.Type {
    case TaskTypeRealtime:
        return time.Millisecond * 100
    case TaskTypeHigh:
        return time.Millisecond * 500
    case TaskTypeNormal:
        return time.Second * 2
    case TaskTypeLow:
        return time.Second * 10
    case TaskTypeBatch:
        return time.Minute * 5
    default:
        return time.Second
    }
}

// ============================================
// 6. INTELLIGENT TASK SUBMISSION
// ============================================

func (p *SmartWorkerPool) Submit(task Task) error {
    task.SubmittedAt = time.Now()
    task.ID = int(atomic.AddInt64(&p.metrics.totalSubmitted, 1))
    
    // Analyze the task
    analysis := p.analyzer.Analyze(task)
    
    // Apply dynamic priority adjustments
    if analysis.Urgent {
        task.Priority = PriorityRealtime
        task.Type = TaskTypeRealtime
    }
    
    // Route to appropriate queue
    switch {
    case task.Priority >= PriorityRealtime || task.Type == TaskTypeRealtime:
        return p.submitToQueue(p.realtimeQueue, task, "realtime")
    case task.Priority >= PriorityHigh || task.Type == TaskTypeHigh:
        return p.submitToQueue(p.highQueue, task, "high")
    case task.Priority >= PriorityNormal || task.Type == TaskTypeNormal:
        return p.submitToQueue(p.normalQueue, task, "normal")
    case task.Priority >= PriorityLow || task.Type == TaskTypeLow:
        return p.submitToQueue(p.lowQueue, task, "low")
    default:
        return p.submitToQueue(p.batchQueue, task, "batch")
    }
}

func (p *SmartWorkerPool) submitToQueue(queue chan Task, task Task, queueName string) error {
    select {
    case queue <- task:
        p.logger.Printf("Task %d submitted to %s queue", task.ID, queueName)
        return nil
    case <-p.ctx.Done():
        return fmt.Errorf("pool shutting down")
    default:
        // Queue full - try to escalate or apply backpressure
        return p.handleQueueFull(task, queueName)
    }
}

func (p *SmartWorkerPool) handleQueueFull(task Task, queueName string) error {
    // If realtime queue is full, escalate priority
    if queueName == "realtime" {
        p.logger.Printf("CRITICAL: Realtime queue full! Escalating task %d", task.ID)
        // Block until space available
        select {
        case p.realtimeQueue <- task:
            return nil
        case <-p.ctx.Done():
            return fmt.Errorf("pool shutting down")
        }
    }
    
    // For other queues, try to escalate
    if task.Type != TaskTypeBatch {
        p.logger.Printf("Queue %s full, escalating task %d", queueName, task.ID)
        task.Priority += 10
        return p.Submit(task) // Recursive with higher priority
    }
    
    return fmt.Errorf("queue %s full, task %d rejected", queueName, task.ID)
}

// ============================================
// 7. DYNAMIC WORKER ALLOCATION
// ============================================

func (p *SmartWorkerPool) rebalanceWorkers() {
    p.workerAllocMu.Lock()
    defer p.workerAllocMu.Unlock()
    
    // Get queue lengths
    realtimeLen := len(p.realtimeQueue)
    highLen := len(p.highQueue)
    normalLen := len(p.normalQueue)
    lowLen := len(p.lowQueue)
    batchLen := len(p.batchQueue)
    totalLen := realtimeLen + highLen + normalLen + lowLen + batchLen
    
    if totalLen == 0 {
        // Equal distribution
        perQueue := p.workers / 5
        atomic.StoreInt32(&p.realtimeWorkers, int32(max(perQueue, 1)))
        atomic.StoreInt32(&p.highWorkers, int32(max(perQueue, 1)))
        atomic.StoreInt32(&p.normalWorkers, int32(max(perQueue, 1)))
        atomic.StoreInt32(&p.lowWorkers, int32(max(perQueue, 1)))
        atomic.StoreInt32(&p.batchWorkers, int32(max(perQueue, 1)))
        return
    }
    
    // Allocate based on queue lengths
    allocate := func(queueLen int) int {
        if totalLen == 0 {
            return 1
        }
        count := (queueLen * p.workers) / totalLen
        return max(count, 1)
    }
    
    atomic.StoreInt32(&p.realtimeWorkers, int32(allocate(realtimeLen)*2)) // Realtime gets extra
    atomic.StoreInt32(&p.highWorkers, int32(allocate(highLen)))
    atomic.StoreInt32(&p.normalWorkers, int32(allocate(normalLen)))
    atomic.StoreInt32(&p.lowWorkers, int32(allocate(lowLen)))
    atomic.StoreInt32(&p.batchWorkers, int32(allocate(batchLen)))
}

// ============================================
// 8. LOAD BALANCER
// ============================================

type LoadBalancer struct {
    decisions map[int]string
    mu        sync.RWMutex
}

func NewLoadBalancer() *LoadBalancer {
    return &LoadBalancer{
        decisions: make(map[int]string),
    }
}

func (lb *LoadBalancer) Monitor(p *SmartWorkerPool) {
    ticker := time.NewTicker(time.Second * 5)
    defer ticker.Stop()
    
    for {
        select {
        case <-ticker.C:
            // Check queue health
            realtimeLen := len(p.realtimeQueue)
            highLen := len(p.highQueue)
            normalLen := len(p.normalQueue)
            lowLen := len(p.lowQueue)
            batchLen := len(p.batchQueue)
            
            p.logger.Printf("Queue Status: R=%d, H=%d, N=%d, L=%d, B=%d",
                realtimeLen, highLen, normalLen, lowLen, batchLen)
            
            // If realtime queue is growing, allocate more workers
            if realtimeLen > 5 {
                p.logger.Printf("Realtime queue growing (%d), rebalancing", realtimeLen)
                p.rebalanceWorkers()
            }
            
            // If batch queue is huge, but others are small, allocate more to batch
            if batchLen > 500 && normalLen < 10 && lowLen < 10 {
                p.logger.Printf("Batch queue large (%d), allocating more workers", batchLen)
                p.rebalanceWorkers()
            }
            
        case <-p.ctx.Done():
            return
        }
    }
}

// ============================================
// 9. TASK SCHEDULER WITH PRIORITY ELEVATION
// ============================================

type TaskScheduler struct {
    pendingTasks []Task
    mu           sync.Mutex
}

func NewTaskScheduler() *TaskScheduler {
    return &TaskScheduler{
        pendingTasks: make([]Task, 0),
    }
}

func (s *TaskScheduler) Run(p *SmartWorkerPool) {
    ticker := time.NewTicker(time.Millisecond * 100)
    defer ticker.Stop()
    
    for {
        select {
        case <-ticker.C:
            s.rebalanceQueues(p)
        case <-p.ctx.Done():
            return
        }
    }
}

func (s *TaskScheduler) rebalanceQueues(p *SmartWorkerPool) {
    // If realtime queue is empty, help with other queues
    if len(p.realtimeQueue) == 0 {
        // Steal from high priority queue
        if len(p.highQueue) > 0 {
            select {
            case task := <-p.highQueue:
                // Move to realtime
                p.realtimeQueue <- task
                p.logger.Printf("Scheduler: Moved task %d from high to realtime", task.ID)
            default:
            }
        }
    }
    
    // If high queue is empty, help normal
    if len(p.highQueue) == 0 && len(p.realtimeQueue) < 5 {
        if len(p.normalQueue) > 0 {
            select {
            case task := <-p.normalQueue:
                p.highQueue <- task
                p.logger.Printf("Scheduler: Moved task %d from normal to high", task.ID)
            default:
            }
        }
    }
}

// ============================================
// 10. METRICS COLLECTION
// ============================================

type PoolMetrics struct {
    totalSubmitted    int64
    totalCompleted    int64
    totalFailed       int64
    totalPanics       int64
    totalDeadlineMiss int64
    
    queueMetrics map[string]*QueueMetrics
    mu           sync.RWMutex
}

type QueueMetrics struct {
    Processed    int64
    AvgWaitTime  time.Duration
    AvgExecTime  time.Duration
    MaxWaitTime  time.Duration
    MaxExecTime  time.Duration
    FailureRate  float64
    Throughput   float64 // tasks per second
    LastMeasure  time.Time
}

func NewPoolMetrics() *PoolMetrics {
    return &PoolMetrics{
        queueMetrics: make(map[string]*QueueMetrics),
    }
}

func (pm *PoolMetrics) RecordStart(task Task, queue string) {
    pm.mu.Lock()
    defer pm.mu.Unlock()
    
    if _, exists := pm.queueMetrics[queue]; !exists {
        pm.queueMetrics[queue] = &QueueMetrics{}
    }
}

func (pm *PoolMetrics) RecordCompletion(task Task, queue string, duration time.Duration, err error) {
    atomic.AddInt64(&pm.totalCompleted, 1)
    if err != nil {
        atomic.AddInt64(&pm.totalFailed, 1)
    }
    
    pm.mu.Lock()
    defer pm.mu.Unlock()
    
    qm := pm.queueMetrics[queue]
    if qm == nil {
        qm = &QueueMetrics{}
        pm.queueMetrics[queue] = qm
    }
    
    qm.Processed++
    qm.AvgWaitTime = time.Duration(
        (float64(qm.AvgWaitTime)*0.9 + float64(task.WaitTime)*0.1),
    )
    qm.AvgExecTime = time.Duration(
        (float64(qm.AvgExecTime)*0.9 + float64(duration)*0.1),
    )
    
    if task.WaitTime > qm.MaxWaitTime {
        qm.MaxWaitTime = task.WaitTime
    }
    if duration > qm.MaxExecTime {
        qm.MaxExecTime = duration
    }
    
    // Update throughput
    if qm.LastMeasure.IsZero() {
        qm.LastMeasure = time.Now()
    } else {
        elapsed := time.Since(qm.LastMeasure)
        if elapsed > time.Second {
            qm.Throughput = float64(qm.Processed) / elapsed.Seconds()
            qm.LastMeasure = time.Now()
            qm.Processed = 0
        }
    }
}

func (pm *PoolMetrics) RecordDeadlineMiss(task Task) {
    atomic.AddInt64(&pm.totalDeadlineMiss, 1)
}

func (pm *PoolMetrics) Collect(p *SmartWorkerPool) {
    ticker := time.NewTicker(time.Second * 10)
    defer ticker.Stop()
    
    for {
        select {
        case <-ticker.C:
            pm.mu.RLock()
            totalSubmitted := atomic.LoadInt64(&pm.totalSubmitted)
            totalCompleted := atomic.LoadInt64(&pm.totalCompleted)
            totalFailed := atomic.LoadInt64(&pm.totalFailed)
            
            p.logger.Printf("=== METRICS ===")
            p.logger.Printf("Submitted: %d, Completed: %d, Failed: %d, Deadline Miss: %d",
                totalSubmitted, totalCompleted, totalFailed, 
                atomic.LoadInt64(&pm.totalDeadlineMiss))
            
            for queue, metrics := range pm.queueMetrics {
                p.logger.Printf("  %s: Throughput=%.1f/s, AvgWait=%v, AvgExec=%v, MaxWait=%v",
                    queue, metrics.Throughput, metrics.AvgWaitTime, 
                    metrics.AvgExecTime, metrics.MaxWaitTime)
            }
            pm.mu.RUnlock()
            
        case <-p.ctx.Done():
            return
        }
    }
}

// ============================================
// 11. HELPER FUNCTIONS
// ============================================

func max(a, b int) int {
    if a > b {
        return a
    }
    return b
}

func minDuration(a, b time.Duration) time.Duration {
    if a == 0 || b < a {
        return b
    }
    return a
}

func maxDuration(a, b time.Duration) time.Duration {
    if a == 0 || b > a {
        return b
    }
    return a
}

// ============================================
// 12. USAGE EXAMPLE
// ============================================

func main() {
    // Create the smart pool
    pool := NewSmartWorkerPool(PoolConfig{
        Workers: 10,
        QueueSizes: map[TaskType]int{
            TaskTypeRealtime: 20,
            TaskTypeHigh:     100,
            TaskTypeNormal:   200,
            TaskTypeLow:      500,
            TaskTypeBatch:    1000,
        },
        EnableDynamicAllocation: true,
    })
    
    pool.Start()
    defer pool.cancel()
    
    // Simulate different task types
    var wg sync.WaitGroup
    
    // 1. Real-time tasks (sensor data, UI updates)
    for i := 0; i < 50; i++ {
        wg.Add(1)
        i := i
        deadline := time.Now().Add(time.Millisecond * 50)
        
        go func() {
            defer wg.Done()
            task := Task{
                Type:      TaskTypeRealtime,
                Priority:  PriorityRealtime,
                Data:      fmt.Sprintf("sensor-%d", i),
                Deadline:  &deadline,
                Function: func(ctx context.Context, data interface{}) (interface{}, error) {
                    // Critical real-time processing
                    time.Sleep(time.Millisecond * 10)
                    return fmt.Sprintf("realtime-%d", i), nil
                },
            }
            
            if err := pool.Submit(task); err != nil {
                log.Printf("Failed to submit realtime task: %v", err)
            }
        }()
    }
    
    // 2. High priority tasks (critical simulation paths)
    for i := 0; i < 200; i++ {
        wg.Add(1)
        i := i
        
        go func() {
            defer wg.Done()
            task := Task{
                Type:     TaskTypeHigh,
                Priority: PriorityHigh,
                Data:     fmt.Sprintf("critical-sim-%d", i),
                Function: func(ctx context.Context, data interface{}) (interface{}, error) {
                    time.Sleep(time.Millisecond * 50)
                    return fmt.Sprintf("high-%d", i), nil
                },
            }
            
            pool.Submit(task)
        }()
    }
    
    // 3. Normal tasks
    for i := 0; i < 500; i++ {
        wg.Add(1)
        i := i
        
        go func() {
            defer wg.Done()
            task := Task{
                Type:     TaskTypeNormal,
                Priority: PriorityNormal,
                Data:     fmt.Sprintf("normal-%d", i),
                Function: func(ctx context.Context, data interface{}) (interface{}, error) {
                    time.Sleep(time.Millisecond * 100)
                    return fmt.Sprintf("normal-%d", i), nil
                },
            }
            
            pool.Submit(task)
        }()
    }
    
    // 4. Low priority tasks
    for i := 0; i < 1000; i++ {
        wg.Add(1)
        i := i
        
        go func() {
            defer wg.Done()
            task := Task{
                Type:     TaskTypeLow,
                Priority: PriorityLow,
                Data:     fmt.Sprintf("low-%d", i),
                Function: func(ctx context.Context, data interface{}) (interface{}, error) {
                    time.Sleep(time.Millisecond * 500)
                    return fmt.Sprintf("low-%d", i), nil
                },
            }
            
            pool.Submit(task)
        }()
    }
    
    // 5. Batch tasks (overnight processing)
    for i := 0; i < 100; i++ {
        wg.Add(1)
        i := i
        
        go func() {
            defer wg.Done()
            task := Task{
                Type:     TaskTypeBatch,
                Priority: PriorityBatch,
                Data:     fmt.Sprintf("batch-%d", i),
                Function: func(ctx context.Context, data interface{}) (interface{}, error) {
                    time.Sleep(time.Second * 2)
                    return fmt.Sprintf("batch-%d", i), nil
                },
            }
            
            pool.Submit(task)
        }()
    }
    
    // Wait for all tasks
    wg.Wait()
    time.Sleep(time.Second) // Let metrics finalize
    
    log.Println("All tasks completed!")
}