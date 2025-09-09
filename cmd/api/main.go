package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"notifyme-go/internal/queue"
	qtypes "notifyme-go/internal/queue/types"
	"notifyme-go/internal/worker"
)

type createNotificationRequest struct {
	Channel string `json:"channel" binding:"required,oneof=email sms push"`
	To      string `json:"to"      binding:"required"`
	Subject string `json:"subject"`
	Body    string `json:"body"    binding:"required"`
}

// ---- Idempotency (in-memory) ----
// Basit bir bellek içi Idempotency-Key deposu (TTL'li)
type idemEntry struct {
	jobID   string
	expires time.Time
}

var (
	idemMu  sync.Mutex
	idemMap = make(map[string]idemEntry)
	idemTTL = 10 * time.Minute
)

// Periodik temizlik (expired anahtarları siler)
func startIdemJanitor(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				idemMu.Lock()
				now := time.Now()
				for k, v := range idemMap {
					if now.After(v.expires) {
						delete(idemMap, k)
					}
				}
				idemMu.Unlock()
			}
		}
	}()
}

// ---- Prometheus metrics ----
var (
	jobsQueued = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "notifyme_jobs_queued_total",
		Help: "Total number of jobs accepted into the queue",
	})

	jobsProcessed = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "notifyme_jobs_processed_total",
		Help: "Total number of jobs processed by status",
	}, []string{"status"})

	jobDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "notifyme_job_duration_seconds",
		Help:    "Job processing duration in seconds",
		Buckets: prometheus.DefBuckets,
	})
)

func main() {
	r := gin.Default()
	prometheus.MustRegister(jobsQueued, jobsProcessed, jobDuration)
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	// --- Bağımlılıklar: kuyruk & worker pool
	q := queue.NewMemoryQueue(1024) // kapasiteli in-memory kuyruk
	wp := worker.NewPool(4)         // 4 eşzamanlı worker
	var jobSeq uint64               // basit ID üretimi için sayaç

	// --- Sağlık kontrolü
	r.GET("/v1/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	// --- Job oluşturma endpoint'i
	r.POST("/v1/notifications", func(c *gin.Context) {
		var req createNotificationRequest

		// Idempotency-Key kontrolü (isteğe bağlı)
		idemKey := c.GetHeader("Idempotency-Key")
		if idemKey != "" {
			idemMu.Lock()
			if ent, ok := idemMap[idemKey]; ok && time.Now().Before(ent.expires) {
				idemMu.Unlock()
				c.JSON(http.StatusOK, gin.H{
					"status": "duplicate",
					"id":     ent.jobID,
				})
				return
			}
			idemMu.Unlock()
		}

		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		id := atomic.AddUint64(&jobSeq, 1)
		job := qtypes.NotificationJob{
			ID:        formatID(id),
			Channel:   qtypes.Channel(req.Channel),
			To:        req.To,
			Subject:   req.Subject,
			Body:      req.Body,
			Status:    "queued",
			CreatedAt: time.Now(),
			UpdatedAt: time.Now(),
		}

		if ok := q.Enqueue(job); !ok {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "queue full or closed"})
			return
		}

		// Idempotency-Key varsa kaydet (TTL ile)
		if idemKey != "" {
			idemMu.Lock()
			idemMap[idemKey] = idemEntry{jobID: job.ID, expires: time.Now().Add(idemTTL)}
			idemMu.Unlock()
		}

		// metrics
		jobsQueued.Inc()

		c.JSON(http.StatusAccepted, gin.H{
			"status": "queued",
			"id":     job.ID,
		})
	})

	// --- HTTP sunucu
	srv := &http.Server{
		Addr:    ":8080",
		Handler: r,
	}

	// --- Dispatcher: Kuyruktan al, worker'lara ver
	ctx, cancel := context.WithCancel(context.Background())
	startIdemJanitor(ctx)
	go func() {
		for {
			job, ok := q.Dequeue()
			if !ok {
				// kuyruk kapandı ve boş: çık
				return
			}
			j := job
			// İş mantığı: şimdilik dummy; e-posta/sms entegrasyonları sonra
			wp.Submit(ctx, worker.FuncJob(func(c context.Context) error {
				start := time.Now()
				log.Printf("processing job=%s channel=%s to=%s", j.ID, j.Channel, j.To)
				// Simülasyon: işleme süresi
				time.Sleep(300 * time.Millisecond)
				// metrics
				jobDuration.Observe(time.Since(start).Seconds())
				jobsProcessed.WithLabelValues("ok").Inc()
				log.Printf("done job=%s took=%s", j.ID, time.Since(start))
				return nil
			}))
		}
	}()

	// --- Sunucuyu başlat
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			panic(err)
		}
	}()

	// --- Graceful shutdown
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	// Sırayla: yeni istek alma -> dispatcher iptal -> kuyruk kapat -> aktif job'ları bekle
	shCtx, shCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shCancel()

	_ = srv.Shutdown(shCtx) // HTTP'yi nazikçe kapat
	cancel()                // worker'lara iptal işareti
	q.Close()               // Dequeue bekleyenleri uyandır ve bitir
	wp.Stop()               // Aktif işlerin bitmesini bekle
}

func formatID(n uint64) string {
	// basit okunabilir ID (örn. "job-0000012")
	return "job-" + leftPadInt(n, 7)
}

func leftPadInt(n uint64, width int) string {
	s := []byte{}
	for n > 0 {
		s = append([]byte{byte('0' + n%10)}, s...)
		n /= 10
	}
	if len(s) == 0 {
		s = []byte("0")
	}
	for len(s) < width {
		s = append([]byte{'0'}, s...)
	}
	return string(s)
}
