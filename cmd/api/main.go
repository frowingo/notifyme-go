package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/redis/go-redis/v9"

	"notifyme-go/internal/queue"
	qtypes "notifyme-go/internal/queue/types"
	"notifyme-go/internal/worker"
)

// ---- Redis Lua script: PENDING -> JOBID promotion (compare-and-set) ----
var idemPromoteScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("SET", KEYS[1], ARGV[2], "EX", ARGV[3])
else
  return nil
end
`)

type createNotificationRequest struct {
	Channel string `json:"channel" binding:"required,oneof=email sms push"`
	To      string `json:"to"      binding:"required,email"`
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

	jobsInFlight = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "notifyme_jobs_inflight",
		Help: "Number of jobs currently being processed",
	})

	jobsAttempts = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "notifyme_jobs_attempts_total",
		Help: "Total number of job handling attempts by result",
	}, []string{"result"})
)

func main() {
	r := gin.Default()
	prometheus.MustRegister(jobsQueued, jobsProcessed, jobDuration, jobsInFlight, jobsAttempts)
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	// --- Redis (idempotency için)
	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		log.Printf("redis disabled (ping failed): %v", err)
		rdb = nil
	} else {
		log.Printf("redis connected: %s", redisAddr)
	}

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

		// Idempotency-Key kontrolü (Redis öncelikli; yoksa in-memory)
		idemKey := c.GetHeader("Idempotency-Key")
		var reserveToken string
		if idemKey != "" {
			if rdb != nil {
				key := "idem:" + idemKey
				// 1) Var mı?
				if val, err := rdb.Get(c.Request.Context(), key).Result(); err == nil {
					if strings.HasPrefix(val, "job-") {
						c.JSON(http.StatusOK, gin.H{"status": "duplicate", "id": val})
						return
					}
					// PENDING ise in-progress kabul edelim
					c.JSON(http.StatusConflict, gin.H{"status": "in_progress"})
					return
				}
				// 2) Yoksa: PENDING rezervasyonu yap
				reserveToken = uuid.NewString()
				ok, _ := rdb.SetNX(c.Request.Context(), key, "PENDING:"+reserveToken, idemTTL).Result()
				if !ok {
					// Yarış oldu; tekrar kontrol et
					if val, err := rdb.Get(c.Request.Context(), key).Result(); err == nil && strings.HasPrefix(val, "job-") {
						c.JSON(http.StatusOK, gin.H{"status": "duplicate", "id": val})
						return
					}
					c.JSON(http.StatusConflict, gin.H{"status": "in_progress"})
					return
				}
			} else {
				// In-memory fallback
				idemMu.Lock()
				if ent, ok := idemMap[idemKey]; ok && time.Now().Before(ent.expires) {
					idemMu.Unlock()
					c.JSON(http.StatusOK, gin.H{"status": "duplicate", "id": ent.jobID})
					return
				}
				// Rezervasyon: özel token tutmuyoruz, sadece boş kayıt açmayacağız; enqueue sonrası yazacağız
				idemMu.Unlock()
			}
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

		// Idempotency-Key varsa kaydet (TTL ile) — Redis öncelikli
		if idemKey != "" {
			if rdb != nil {
				key := "idem:" + idemKey
				// PENDING -> JOBID atomik terfi (yalnızca doğru token ise)
				ttlSec := strconv.Itoa(int(idemTTL / time.Second))
				_, _ = idemPromoteScript.Run(c.Request.Context(), rdb, []string{key}, "PENDING:"+reserveToken, job.ID, ttlSec).Result()
			} else {
				idemMu.Lock()
				idemMap[idemKey] = idemEntry{jobID: job.ID, expires: time.Now().Add(idemTTL)}
				idemMu.Unlock()
			}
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
				jobsInFlight.Inc()
				log.Printf("processing job=%s channel=%s to=%s", j.ID, j.Channel, j.To)
				// Simülasyon: işleme süresi
				time.Sleep(300 * time.Millisecond)

				// Failure injection: body == "__fail__" ise hata döndür (retry tetikler)
				if j.Body == "__fail__" {
					jobsAttempts.WithLabelValues("error").Inc()
					jobsInFlight.Dec()
					return fmt.Errorf("simulated failure")
				}

				// success path
				jobDuration.Observe(time.Since(start).Seconds())
				jobsAttempts.WithLabelValues("ok").Inc()
				jobsProcessed.WithLabelValues("ok").Inc()
				log.Printf("done job=%s took=%s", j.ID, time.Since(start))
				jobsInFlight.Dec()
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
