package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand"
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

	"github.com/jackc/pgx/v5/pgxpool"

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

	sendAttempts = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "notifyme_send_attempts_total",
		Help: "Total number of send attempts by channel and result",
	}, []string{"channel", "result"})
)

// ---- Provider config (PostgreSQL) ----
// Table: provider_configs(channel TEXT, provider TEXT, is_active BOOL, config JSONB, updated_at TIMESTAMPTZ)
// Example config JSON per provider:
//  smtp: {"host":"smtp.example.com","port":587,"user":"u","pass":"p","from":"no-reply@example.com","use_tls":true}
//  twilio: {"account_sid":"...","auth_token":"...","from":"+100000000"}
//  fcm: {"server_key":"..."}

type ProviderConfig struct {
	Channel  string          `json:"channel"`
	Provider string          `json:"provider"`
	Config   json.RawMessage `json:"config"`
}

type SMTPConfig struct {
	Host   string `json:"host"`
	Port   int    `json:"port"`
	User   string `json:"user"`
	Pass   string `json:"pass"`
	From   string `json:"from"`
	UseTLS bool   `json:"use_tls"`
}

type TwilioConfig struct {
	AccountSID string `json:"account_sid"`
	AuthToken  string `json:"auth_token"`
	From       string `json:"from"`
}

type FCMConfig struct {
	ServerKey string `json:"server_key"`
}

var (
	pgPool             *pgxpool.Pool
	cfgMu              sync.RWMutex
	cfgByCh            = map[qtypes.Channel]ProviderConfig{}
	providerConfigPath = "provider_configs.json"
)

func loadProviderConfigsFromFile(path string) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var arr []ProviderConfig
	if err := json.Unmarshal(b, &arr); err != nil {
		return err
	}
	tmp := map[qtypes.Channel]ProviderConfig{}
	for _, pc := range arr {
		tmp[qtypes.Channel(pc.Channel)] = pc
	}
	cfgMu.Lock()
	cfgByCh = tmp
	cfgMu.Unlock()
	return nil
}

func loadProviderConfigs(ctx context.Context, pool *pgxpool.Pool) error {
	rows, err := pool.Query(ctx, `SELECT channel, provider, config FROM provider_configs WHERE is_active = true`)
	if err != nil {
		return err
	}
	defer rows.Close()

	tmp := map[qtypes.Channel]ProviderConfig{}
	for rows.Next() {
		var ch, prov string
		var raw []byte
		if err := rows.Scan(&ch, &prov, &raw); err != nil {
			return err
		}
		tmp[qtypes.Channel(ch)] = ProviderConfig{Channel: ch, Provider: prov, Config: json.RawMessage(raw)}
	}
	if rows.Err() != nil {
		return rows.Err()
	}

	cfgMu.Lock()
	cfgByCh = tmp
	cfgMu.Unlock()
	return nil
}

// ---- DB migrations ----
func runMigrations(ctx context.Context, pool *pgxpool.Pool) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS provider_configs (
			id          bigserial PRIMARY KEY,
			channel     text NOT NULL CHECK (channel IN ('email','sms','push')),
			provider    text NOT NULL,
			is_active   boolean NOT NULL DEFAULT true,
			config      jsonb NOT NULL,
			updated_at  timestamptz NOT NULL DEFAULT now()
		);`,
		// Her kanal için aynı anda yalnızca bir aktif konfig olsun (iş mantığı basitleşir)
		`CREATE UNIQUE INDEX IF NOT EXISTS provider_configs_one_active_per_channel
		 ON provider_configs(channel) WHERE is_active;`,
	}

	for _, s := range stmts {
		if _, err := pool.Exec(ctx, s); err != nil {
			return err
		}
	}
	return nil
}

// ---- Sender interface & Mock Email sender ----
type Sender interface {
	Send(ctx context.Context, job qtypes.NotificationJob) error
}

type MockEmailSender struct {
	// 0.0 - 1.0 arası failure oranı
	failRate float64
}

func NewMockEmailSender(failRate float64) *MockEmailSender {
	if failRate < 0 {
		failRate = 0
	}
	if failRate > 1 {
		failRate = 1
	}
	return &MockEmailSender{failRate: failRate}
}

func (m *MockEmailSender) Send(ctx context.Context, job qtypes.NotificationJob) error {
	// Body özel tetikleyici: "__fail_send__" ise kesin hata
	if job.Body == "__fail_send__" {
		return fmt.Errorf("mock send failure (trigger)")
	}
	// Rasgele hata: failRate olasılıkla
	if m.failRate > 0 {
		if rand.Float64() < m.failRate {
			return fmt.Errorf("mock send failure (random)")
		}
	}
	// Gönderim gecikmesini taklit et (50-150ms)
	delay := 50 + rand.Intn(100)
	timer := time.NewTimer(time.Duration(delay) * time.Millisecond)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
	}
	return nil
}

// ---- Stub SMS & Push senders ----
// Mock SMS sender
type MockSMSSender struct{ failRate float64 }

func NewMockSMSSender(failRate float64) *MockSMSSender {
	if failRate < 0 {
		failRate = 0
	}
	if failRate > 1 {
		failRate = 1
	}
	return &MockSMSSender{failRate: failRate}
}
func (m *MockSMSSender) Send(ctx context.Context, job qtypes.NotificationJob) error {
	if job.Body == "__fail_send__" {
		return fmt.Errorf("mock sms failure (trigger)")
	}
	if m.failRate > 0 && rand.Float64() < m.failRate {
		return fmt.Errorf("mock sms failure (random)")
	}
	delay := 40 + rand.Intn(120)
	t := time.NewTimer(time.Duration(delay) * time.Millisecond)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
	}
	return nil
}

// Mock Push sender
type MockPushSender struct{ failRate float64 }

func NewMockPushSender(failRate float64) *MockPushSender {
	if failRate < 0 {
		failRate = 0
	}
	if failRate > 1 {
		failRate = 1
	}
	return &MockPushSender{failRate: failRate}
}
func (m *MockPushSender) Send(ctx context.Context, job qtypes.NotificationJob) error {
	if job.Body == "__fail_send__" {
		return fmt.Errorf("mock push failure (trigger)")
	}
	if m.failRate > 0 && rand.Float64() < m.failRate {
		return fmt.Errorf("mock push failure (random)")
	}
	delay := 30 + rand.Intn(100)
	t := time.NewTimer(time.Duration(delay) * time.Millisecond)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
	}
	return nil
}

func main() {
	r := gin.Default()
	appCtx, appCancel := context.WithCancel(context.Background())
	prometheus.MustRegister(jobsQueued, jobsProcessed, jobDuration, jobsInFlight, jobsAttempts)
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	queueKey := "notify:q"

	prometheus.MustRegister(sendAttempts)

	// Mock sender factory (kanal bazlı fail rate)
	// Removed old factory block here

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

	// --- Provider configs (from JSON file in project root)
	if err := loadProviderConfigsFromFile(providerConfigPath); err != nil {
		log.Printf("provider configs load error: %v", err)
	} else {
		log.Printf("provider configs loaded from %s", providerConfigPath)
	}

	// Sender factory (DB > env > mock)
	getSender := func(ch qtypes.Channel) Sender {
		// 1) PostgreSQL'ü dene
		cfgMu.RLock()
		pc, ok := cfgByCh[ch]
		cfgMu.RUnlock()
		if ok {
			switch strings.ToLower(pc.Provider) {
			case "smtp":
				// TODO: gerçek SMTP sender (şimdilik mock’a düş)
				var sc SMTPConfig
				_ = json.Unmarshal(pc.Config, &sc)
				// Geçici: mock ama 0 hata oranıyla
				return NewMockEmailSender(0.0)
			case "twilio":
				var tc TwilioConfig
				_ = json.Unmarshal(pc.Config, &tc)
				return NewMockSMSSender(0.0)
			case "fcm":
				var fc FCMConfig
				_ = json.Unmarshal(pc.Config, &fc)
				return NewMockPushSender(0.0)
			}
		}

		// 2) ENV fail rate ile mock’a düş
		emailFR := 0.0
		if v := os.Getenv("EMAIL_FAIL_RATE"); v != "" {
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				emailFR = f
			}
		}
		smsFR := 0.0
		if v := os.Getenv("SMS_FAIL_RATE"); v != "" {
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				smsFR = f
			}
		}
		pushFR := 0.0
		if v := os.Getenv("PUSH_FAIL_RATE"); v != "" {
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				pushFR = f
			}
		}

		switch ch {
		case qtypes.Email:
			return NewMockEmailSender(emailFR)
		case qtypes.SMS:
			return NewMockSMSSender(smsFR)
		case qtypes.Push:
			return NewMockPushSender(pushFR)
		default:
			return nil
		}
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

		// Enqueue: Redis LIST (LPUSH) öncelikli, yoksa in-memory kuyruğa düş
		if rdb != nil {
			b, err := json.Marshal(job)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "marshal failed"})
				return
			}
			if err := rdb.LPush(c.Request.Context(), queueKey, b).Err(); err != nil {
				c.JSON(http.StatusServiceUnavailable, gin.H{"error": "redis enqueue failed"})
				return
			}
		} else {
			if ok := q.Enqueue(job); !ok {
				c.JSON(http.StatusServiceUnavailable, gin.H{"error": "queue full or closed"})
				return
			}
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
	ctx := appCtx
	startIdemJanitor(ctx)
	go func() {
		for {
			if rdb != nil {
				// Redis BRPOP ile bloklu tüketim (5s timeout, context iptali ile çıkış)
				res, err := rdb.BRPop(ctx, 5*time.Second, queueKey).Result()
				if err == redis.Nil {
					continue
				}
				if err != nil {
					if errors.Is(err, context.Canceled) || ctx.Err() != nil {
						return
					}
					log.Printf("redis BRPOP error: %v", err)
					continue
				}
				// BRPOP dönüşü: [key, value]
				if len(res) != 2 {
					continue
				}
				var job qtypes.NotificationJob
				if err := json.Unmarshal([]byte(res[1]), &job); err != nil {
					log.Printf("unmarshal job error: %v", err)
					jobsAttempts.WithLabelValues("error").Inc()
					continue
				}
				j := job
				wp.Submit(ctx, worker.FuncJob(func(c context.Context) error {
					start := time.Now()
					jobsInFlight.Inc()
					log.Printf("processing job=%s channel=%s to=%s", j.ID, j.Channel, j.To)
					// Gönderim
					s := getSender(j.Channel)
					if s == nil {
						jobsAttempts.WithLabelValues("error").Inc()
						jobsInFlight.Dec()
						return fmt.Errorf("no sender for channel: %s", j.Channel)
					}
					if err := s.Send(c, j); err != nil {
						sendAttempts.WithLabelValues(string(j.Channel), "error").Inc()
						jobsAttempts.WithLabelValues("error").Inc()
						jobsInFlight.Dec()
						return err
					}

					// success path
					jobDuration.Observe(time.Since(start).Seconds())
					sendAttempts.WithLabelValues(string(j.Channel), "ok").Inc()
					jobsAttempts.WithLabelValues("ok").Inc()
					jobsProcessed.WithLabelValues("ok").Inc()
					log.Printf("done job=%s took=%s", j.ID, time.Since(start))
					jobsInFlight.Dec()
					return nil
				}))
			} else {
				// In-memory fallback tüketim
				job, ok := q.Dequeue()
				if !ok {
					return
				}
				j := job
				wp.Submit(ctx, worker.FuncJob(func(c context.Context) error {
					start := time.Now()
					jobsInFlight.Inc()
					log.Printf("processing job=%s channel=%s to=%s", j.ID, j.Channel, j.To)
					// Gönderim
					s := getSender(j.Channel)
					if s == nil {
						jobsAttempts.WithLabelValues("error").Inc()
						jobsInFlight.Dec()
						return fmt.Errorf("no sender for channel: %s", j.Channel)
					}
					if err := s.Send(c, j); err != nil {
						sendAttempts.WithLabelValues(string(j.Channel), "error").Inc()
						jobsAttempts.WithLabelValues("error").Inc()
						jobsInFlight.Dec()
						return err
					}

					// success path
					jobDuration.Observe(time.Since(start).Seconds())
					sendAttempts.WithLabelValues(string(j.Channel), "ok").Inc()
					jobsAttempts.WithLabelValues("ok").Inc()
					jobsProcessed.WithLabelValues("ok").Inc()
					log.Printf("done job=%s took=%s", j.ID, time.Since(start))
					jobsInFlight.Dec()
					return nil
				}))
			}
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
	appCancel()             // worker'lara iptal işareti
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
