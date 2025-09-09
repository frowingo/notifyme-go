package worker

import (
	"context"
	"sync"
	"time"
)

type Job interface {
	Handle(ctx context.Context) error
}

// Fonksiyonu Job'a çevirmek için yardımcı tip
type FuncJob func(ctx context.Context) error

func (f FuncJob) Handle(ctx context.Context) error { return f(ctx) }

type Pool struct {
	sem chan struct{}
	wg  sync.WaitGroup
	// retry ayarları (istersen dışarıdan parametrize edilebilir)
	maxRetries  int
	baseBackoff time.Duration
}

func NewPool(concurrency int) *Pool {
	if concurrency <= 0 {
		concurrency = 1
	}
	return &Pool{
		sem:         make(chan struct{}, concurrency),
		maxRetries:  5,
		baseBackoff: time.Second,
	}
}

func (p *Pool) Submit(ctx context.Context, j Job) {
	p.sem <- struct{}{}
	p.wg.Add(1)

	go func() {
		defer func() { <-p.sem; p.wg.Done() }()

		backoff := p.baseBackoff
		for attempt := 0; attempt <= p.maxRetries; attempt++ {
			// iptal istenmişse bırak
			select {
			case <-ctx.Done():
				return
			default:
			}

			if err := j.Handle(ctx); err == nil {
				return
			}

			// son deneme değilse bekle (exponential backoff)
			if attempt < p.maxRetries {
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
					backoff *= 2
				}
			}
		}
	}()
}

// Tüm görevlerin bitmesini bekler (shutdown için)
func (p *Pool) Stop() {
	p.wg.Wait()
}
