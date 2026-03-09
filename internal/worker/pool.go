package worker

import (
	"context"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

// TaskHandler - universal task handler function for any type of tasks
type TaskHandler[T any] func(task T)

// Pool - universal worker pool for any type of tasks
type Pool[T any] struct {
	tasksChan     chan T
	taskHandler   TaskHandler[T]
	logger        *log.Logger
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	workerCount   int32 // Current number of workers
	minWorkers    int
	maxWorkers    int
	workerTimeout time.Duration // Timeout for worker self-termination
}

// NewPool creates a new universal worker pool
func NewPool[T any](minWorkers, maxWorkers int, staleTimeout time.Duration, taskHandler TaskHandler[T], logger *log.Logger) *Pool[T] {
	ctx, cancel := context.WithCancel(context.Background())
	bufferSize := maxWorkers * 2 // Buffer for 2 tasks per worker, can be tuned based on expected load and processing time

	return &Pool[T]{
		tasksChan:     make(chan T, bufferSize),
		taskHandler:   taskHandler,
		logger:        logger,
		ctx:           ctx,
		cancel:        cancel,
		minWorkers:    minWorkers,
		maxWorkers:    maxWorkers,
		workerTimeout: staleTimeout, // Workers self-terminate after staleTimeout without tasks
	}
}

// Start launches the pool with minimum workers and autoscaling
func (p *Pool[T]) Start() {
	p.startWorkers(p.minWorkers)
	go p.autoScaler()
}

// Stop gracefully stops the worker pool
func (p *Pool[T]) Stop() {
	p.cancel()
	close(p.tasksChan)
	p.wg.Wait()
}

// Submit sends a task to the pool for processing
func (p *Pool[T]) Submit(task T) {
	select {
	case p.tasksChan <- task:
		p.logger.Printf("Task submitted to pool (queue size: %d)", len(p.tasksChan))
	case <-p.ctx.Done():
	}
}

// GetTaskChannel returns a channel for direct task submission
func (p *Pool[T]) GetTaskChannel() chan<- T {
	return p.tasksChan
}

// GetStats returns pool statistics
func (p *Pool[T]) GetStats() (queueSize int, workerCount int) {
	return len(p.tasksChan), int(atomic.LoadInt32(&p.workerCount))
}

// startWorkers - starts specified number of workers
func (p *Pool[T]) startWorkers(count int) {
	for i := 0; i < count; i++ {
		p.startWorker()
	}
}

// startWorker - starts one worker
func (p *Pool[T]) startWorker() {
	atomic.AddInt32(&p.workerCount, 1)

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		defer atomic.AddInt32(&p.workerCount, -1)

		for {
			select {
			case <-p.ctx.Done():
				return
			case task, ok := <-p.tasksChan:
				if !ok {
					return
				}
				p.taskHandler(task)
			case <-time.After(p.workerTimeout):
				if int(atomic.LoadInt32(&p.workerCount)) > p.minWorkers {
					p.logger.Printf("Worker self-terminating (current worker count: %d)", atomic.LoadInt32(&p.workerCount))
					return // Self-termination
				}
			}
		}
	}()
}

// autoScaler - monitoring and automatic scaling (scale-up only, scale-down via timer)
func (p *Pool[T]) autoScaler() {
	ticker := time.NewTicker(3 * time.Second) // Check every 3 seconds
	defer ticker.Stop()

	for {
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
			p.checkAndScale()
		}
	}
}

// checkAndScale - checks load and adds workers when needed
func (p *Pool[T]) checkAndScale() {
	queueSize := len(p.tasksChan)
	currentWorkers := int(atomic.LoadInt32(&p.workerCount))

	if queueSize > currentWorkers && currentWorkers < p.maxWorkers {
		workersToStart := max((queueSize-currentWorkers+1)/2, 1) // Start 1 worker for every 2 tasks in queue, at least 1
		if currentWorkers+workersToStart > p.maxWorkers {
			workersToStart = p.maxWorkers - currentWorkers
		}
		p.startWorkers(workersToStart)
		p.logger.Printf("Worker count: %d", atomic.LoadInt32(&p.workerCount))
	}
}
