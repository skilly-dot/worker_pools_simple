// My go-to worker pool template (70 lines)
package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

type WorkerPool struct {
    workers int
    queue   chan func(ctx context.Context) error
    wg      sync.WaitGroup
    ctx     context.Context
    cancel  context.CancelFunc
    errCh   chan error
}

func NewWorkerPool(workers int, queueSize int) *WorkerPool {
    ctx, cancel := context.WithCancel(context.Background()) //initialize context background withcancel
    return &WorkerPool{
        workers: workers,
		//size of channel is the queuue size..
        queue:   make(chan func(ctx context.Context) error, queueSize),
        ctx:     ctx,
        cancel:  cancel,
        errCh:   make(chan error, workers),
    }
}

//NOTE.... a job is a function that takes in context and its int the queue channel

func (p *WorkerPool) Start() {
    for i := 0; i < p.workers; i++ {
        p.wg.Add(1)
        go p.worker()
		//for each work in workers run a worker
    }
}

func (p *WorkerPool) worker() {
    defer p.wg.Done()
	//incase of panic defer makes sure the wg is deducted -1 by done()
    for { //blocking as it listens to channels
        select {
        case job, ok := <-p.queue: //read from queue channel see if there is a job
            if !ok {
                return //exit out of loop if no jobs
            }
            if err := job(p.ctx); err != nil {
                p.errCh <- err //if error excecuting job.. send error to error channel///
            }
        case <-p.ctx.Done():
            return //if context is donee rorr cancelled exit out the loop
        }
    }
}

// var job1 = func (ctx context.Context) error {
// 	time.Sleep(1 * time.Second) 
// 	return nil //simulatea  task that runs for one second

// }

func (p *WorkerPool) Submit(job func(ctx context.Context) error) {
    p.queue <- job  //pass the function to the channel
}

// If queue size was 1000 (match job count):
//jobs := make(chan Job, 1000) // Memory: 1000 * sizeof(Job)
// This is 10x more memory than needed

// With queue size 100:
// Memory: 100 * sizeof(Job) + overhead
// The other 900 jobs exist as function closures in memory anyway

func (p *WorkerPool) Stop() {
    p.cancel()
    close(p.queue)
    p.wg.Wait()
    close(p.errCh)
}

func (p *WorkerPool) Errors() <-chan error { //returns a read only channel with error value
    return p.errCh
}

// Usage
func main() {
    pool := NewWorkerPool(4, 100) //each time four go routines each for 100 tasks
    pool.Start()
    defer pool.Stop()
    
    var wg sync.WaitGroup
    for i := 0; i < 1000; i++ {
        wg.Add(1)
     
        pool.Submit(func(ctx context.Context) error {
            defer wg.Done()
            // Do work with context
            // if ctx.Err() != nil { return ctx.Err() }
			fmt.Printf(" \nperfoming a task: task number : %d \n",i)
			time.Sleep(time.Second * 1)
            return nil
        })
    }

// The queue size acts as a pressure valve
// If workers can't keep up, the queue fills up
// If queue is full, Submit() blocks, slowing down the producer
// This prevents the system from being overwhelmed
    
    // Wait for all jobs to complete
    wg.Wait()
    pool.Stop()
    
    // Check errors
    for err := range pool.Errors() {
        println("Error:", err.Error())
    }
}

// If queue is full, Submit() blocks
// This is GOOD: it prevents runaway memory growth

// If queue is too small, Submit() blocks frequently
// This creates unnecessary contention

// If queue is too large, you waste memory
// And you might hide problems until it's too late