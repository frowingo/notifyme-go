package queue

import (
	"sync"

	"notifyme-go/internal/queue/types"
)

// Interface: dışarıya minimum yüzey
type Interface interface {
	Enqueue(job types.NotificationJob) bool
	Dequeue() (types.NotificationJob, bool)
	Close()
}

// Basit slice tabanlı kuyruk + condition variable
type memoryQueue struct {
	mu     sync.Mutex
	cond   *sync.Cond
	items  []types.NotificationJob
	closed bool
	cap    int
}

func NewMemoryQueue(capacity int) Interface {
	mq := &memoryQueue{cap: capacity}
	mq.cond = sync.NewCond(&mq.mu)
	return mq
}

func (q *memoryQueue) Enqueue(job types.NotificationJob) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return false
	}
	if len(q.items) >= q.cap {
		return false
	}
	q.items = append(q.items, job)
	q.cond.Signal()
	return true
}

func (q *memoryQueue) Dequeue() (types.NotificationJob, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for !q.closed && len(q.items) == 0 {
		q.cond.Wait()
	}
	if len(q.items) == 0 {
		// closed veya boş -> devam edecek iş yok
		return types.NotificationJob{}, false
	}
	job := q.items[0]
	q.items = q.items[1:]
	return job, true
}

func (q *memoryQueue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	q.cond.Broadcast() // bekleyenleri uyandır
}
