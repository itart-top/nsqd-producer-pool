package producerpool

import (
	"errors"
	"fmt"
	"log"
	"math/rand"
	"runtime/debug"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

var ErrNoHealthyProducer = errors.New("no healthy producer available")
var ErrPoolStopped = errors.New("producer pool stopped")

type Options struct {
	RetryCount         int
	RetryBackoff       time.Duration
	HealthInterval     time.Duration
	ReconnectTimeout   time.Duration
	MaxConcurrentConns int // 限制并发重连数，0 表示按 producer 数量
	Logger             *log.Logger
}

const (
	defaultRetryCount       = 50
	defaultRetryBackoff     = time.Second
	defaultHealthInterval   = 5 * time.Second
	defaultReconnectTimeout = 3 * time.Second
	maxBackoff              = 60 * time.Second
	minReconnectInterval    = 500 * time.Millisecond // reconnect 限频
)

// ProducerPool 管理多个 producer
type ProducerPool struct {
	producers  []*ProducerWrapper
	activeProd atomic.Pointer[ProducerWrapper]
	opts       Options
	stopCh     chan struct{}
	stopped    atomic.Bool
	wg         sync.WaitGroup
	factory    ProducerFactory

	reconnectSem chan struct{}
}

func (p *ProducerPool) logInfo(format string, v ...interface{}) {
	if p.opts.Logger != nil {
		p.opts.Logger.Printf("[INFO] "+format, v...)
	}
}

func (p *ProducerPool) logWarn(format string, v ...interface{}) {
	if p.opts.Logger != nil {
		p.opts.Logger.Printf("[WARN] "+format, v...)
	}
}

func (p *ProducerPool) logError(format string, v ...interface{}) {
	if p.opts.Logger != nil {
		p.opts.Logger.Printf("[ERROR] "+format, v...)
	}
}

// recoverPanic 统一 panic 恢复
func (p *ProducerPool) recoverPanic(context string) {
	if r := recover(); r != nil {
		p.logError("panic recovered [%s]: %v\n%s", context, r, string(debug.Stack()))
	}
}

// NewProducerPool 初始化 producer pool
func NewProducerPool(configs []ProducerConfig, opts Options, factory ProducerFactory) (*ProducerPool, error) {
	if len(configs) == 0 {
		return nil, errors.New("no producer configs provided")
	}

	if opts.RetryCount <= 0 {
		opts.RetryCount = defaultRetryCount
	}
	if opts.RetryBackoff <= 0 {
		opts.RetryBackoff = defaultRetryBackoff
	}
	if opts.HealthInterval <= 0 {
		opts.HealthInterval = defaultHealthInterval
	}
	if opts.ReconnectTimeout <= 0 {
		opts.ReconnectTimeout = defaultReconnectTimeout
	}
	if opts.Logger == nil {
		opts.Logger = log.Default()
	}
	if opts.MaxConcurrentConns <= 0 {
		opts.MaxConcurrentConns = len(configs)
		if opts.MaxConcurrentConns <= 0 {
			opts.MaxConcurrentConns = 1
		}
	}

	sort.Slice(configs, func(i, j int) bool {
		return configs[i].Priority > configs[j].Priority
	})

	pool := &ProducerPool{
		producers:    make([]*ProducerWrapper, 0, len(configs)),
		opts:         opts,
		stopCh:       make(chan struct{}),
		factory:      factory,
		reconnectSem: make(chan struct{}, opts.MaxConcurrentConns),
	}

	hasHealthy := false
	for _, conf := range configs {
		pw, err := NewProducerWrapper(conf, factory)
		if err != nil {
			opts.Logger.Printf("[WARN] failed to create producer %s: %v", conf.Addr, err)
			placeholder := &ProducerWrapper{config: conf}
			pool.producers = append(pool.producers, placeholder)
		} else {
			hasHealthy = true
			pool.producers = append(pool.producers, pw)
		}
	}

	if hasHealthy {
		pool.switchActiveProducer()
	} else {
		opts.Logger.Printf("[WARN] all producers are unhealthy on initialization")
	}

	pool.wg.Add(1)
	go func() {
		defer pool.recoverPanic("healthLoop")
		pool.healthLoop()
	}()

	return pool, nil
}

// healthLoop 定期检查健康状态
func (p *ProducerPool) healthLoop() {
	defer p.wg.Done()
	ticker := time.NewTicker(p.opts.HealthInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if p.stopped.Load() {
				return
			}
			p.checkHealth()
		case <-p.stopCh:
			return
		}
	}
}

func (p *ProducerPool) checkHealth() {
	var wg sync.WaitGroup
	now := time.Now()
	for _, pw := range p.producers {
		if pw == nil || pw.healthy.Load() {
			continue
		}
		if lastAttempt := pw.getLastReconnectAttempt(); !lastAttempt.IsZero() && now.Sub(lastAttempt) < minReconnectInterval {
			continue
		}
		select {
		case <-p.stopCh:
			return
		default:
			p.reconnectSem <- struct{}{}
			wg.Add(1)
			go func(pw *ProducerWrapper) {
				defer func() {
					<-p.reconnectSem
					wg.Done()
				}()
				defer p.recoverPanic("reconnect worker")
				pw.setLastReconnectAttempt(time.Now())
				p.newReconnect(pw)
			}(pw)
		}
	}
	wg.Wait()
}

func (p *ProducerPool) newReconnect(pw *ProducerWrapper) {
	p.logWarn("reconnecting unhealthy producer: %s", pw.config.Addr)

	done := make(chan struct{}, 1)
	var prod Producer
	var err error

	go func() {
		defer func() {
			p.recoverPanic("factory call")
			done <- struct{}{}
		}()
		prod, err = p.factory(pw.config.Addr)
	}()

	select {
	case <-done:
	case <-time.After(p.opts.ReconnectTimeout):
		err = errors.New("reconnect timeout")
	case <-p.stopCh:
		return
	}

	if err != nil {
		pw.setLastErr(err)
		p.logWarn("reconnect factory error: %s, err=%v", pw.config.Addr, err)
		return
	}

	if err := prod.Ping(); err != nil {
		prod.Stop()
		pw.setLastErr(err)
		p.logWarn("reconnect ping failed: %s, err=%v", pw.config.Addr, err)
		return
	}

	oldPtr := pw.producer.Swap(&prod)
	if oldPtr != nil && *oldPtr != nil {
		old := *oldPtr
		go func(oldRef Producer) {
			defer p.recoverPanic("delayed stop")
			time.Sleep(500 * time.Millisecond)
			oldRef.Stop()
		}(old)
	}

	pw.healthy.Store(true)
	pw.setLastErr(nil)

	time.AfterFunc(100*time.Millisecond, func() {
		select {
		case <-p.stopCh:
			return
		default:
			p.switchActiveProducer()
		}
	})

	p.logInfo("producer reconnected: %s", pw.config.Addr)
}

func (p *ProducerPool) switchActiveProducer() {
	var best *ProducerWrapper
	for _, pw := range p.producers {
		if pw != nil && pw.healthy.Load() {
			best = pw
			break
		}
	}
	if best != nil {
		old := p.activeProd.Swap(best)
		if old != best {
			p.logInfo("switched active producer: %s (priority=%d)", best.config.Addr, best.config.Priority)
		}
	}
}

func (p *ProducerPool) backoffWithJitter(attempt int) time.Duration {
	backoff := p.opts.RetryBackoff * time.Duration(1<<attempt)
	if backoff > maxBackoff {
		backoff = maxBackoff
	}
	local := rand.New(rand.NewSource(time.Now().UnixNano()))
	jitter := time.Duration(local.Int63n(int64(backoff / 2)))
	return backoff/2 + jitter
}

func (p *ProducerPool) DeferredPublish(topic string, delay time.Duration, body []byte) error {
	return p.do(func(prod Producer) error {
		err := prod.DeferredPublish(topic, delay, body)
		if err != nil {
			return fmt.Errorf("%w: deferred publish topic=%s", err, topic)
		}
		return nil
	})
}

func (p *ProducerPool) Publish(topic string, body []byte) error {
	return p.do(func(prod Producer) error {
		err := prod.Publish(topic, body)
		if err != nil {
			return fmt.Errorf("%w: publish topic=%s", err, topic)
		}
		return nil
	})
}

func (p *ProducerPool) do(call func(Producer) error) error {
	if p.stopped.Load() {
		p.logWarn("publish on stopped pool")
		return ErrPoolStopped
	}

	var lastErr error
	for attempt := 0; attempt <= p.opts.RetryCount; attempt++ {
		active := p.activeProd.Load()
		if active != nil && active.healthy.Load() {
			if prodPtr := active.producer.Load(); prodPtr != nil && *prodPtr != nil {
				if err := call(*prodPtr); err == nil {
					return nil
				} else {
					active.healthy.Store(false)
					active.setLastErr(err)
					lastErr = err
					p.logWarn("active producer publish failed: %s, attempt=%d, err=%v", active.config.Addr, attempt, err)
				}
			}
		}

		for _, pw := range p.producers {
			if pw == nil || pw == active || !pw.healthy.Load() {
				continue
			}
			if prodPtr := pw.producer.Load(); prodPtr != nil && *prodPtr != nil {
				if err := call(*prodPtr); err == nil {
					p.activeProd.Store(pw)
					p.logInfo("fallback to healthy producer: %s", pw.config.Addr)
					return nil
				} else {
					pw.healthy.Store(false)
					pw.setLastErr(err)
					lastErr = err
					p.logWarn("fallback producer publish failed: %s, attempt=%d, err=%v", pw.config.Addr, attempt, err)
				}
			}
		}

		if attempt < p.opts.RetryCount {
			sleep := p.backoffWithJitter(attempt)
			time.Sleep(sleep)
		}
	}

	if lastErr == nil {
		p.logError("no healthy producer available on publish")
		return ErrNoHealthyProducer
	}
	return fmt.Errorf("publish failed after %d retries: %w", p.opts.RetryCount, lastErr)
}

func (p *ProducerPool) Stop() {
	if p.stopped.CompareAndSwap(false, true) {
		close(p.stopCh)
		p.wg.Wait()
		for _, pw := range p.producers {
			if pw == nil {
				continue
			}
			if prodPtr := pw.producer.Load(); prodPtr != nil && *prodPtr != nil {
				(*prodPtr).Stop()
			}
		}
		p.logInfo("producer pool stopped")
	}
}

func (p *ProducerPool) GetHealthyProducers() []ProducerConfig {
	var healthy []ProducerConfig
	for _, pw := range p.producers {
		if pw != nil && pw.healthy.Load() {
			healthy = append(healthy, pw.config)
		}
	}
	return healthy
}

func (p *ProducerPool) GetActiveProducer() *ProducerConfig {
	if active := p.activeProd.Load(); active != nil {
		return &active.config
	}
	return nil
}
