package producerpool

import (
	"sync/atomic"
	"time"
)

type ProducerConfig struct {
	Addr     string
	Priority int
}

type Producer interface {
	Publish(topic string, body []byte) error
	DeferredPublish(topic string, delay time.Duration, body []byte) error
	Ping() error
	Stop()
}

// ProducerWrapper 封装单个 producer 与一些监控元数据
type ProducerWrapper struct {
	config ProducerConfig

	// atomic fields
	producer atomic.Pointer[Producer]
	healthy  atomic.Bool
	lastErr  atomic.Value // error
	// metadata
	lastReconnectAttempt atomic.Value // time.Time
}

type atomicError struct {
	Err error
}

func (pw *ProducerWrapper) setLastErr(err error) {
	pw.lastErr.Store(&atomicError{Err: err})
}

func (pw *ProducerWrapper) GetLastErr() error {
	v := pw.lastErr.Load()
	if v == nil {
		return nil
	}
	return v.(*atomicError).Err
}

func (pw *ProducerWrapper) setLastReconnectAttempt(t time.Time) {
	pw.lastReconnectAttempt.Store(t)
}

func (pw *ProducerWrapper) getLastReconnectAttempt() time.Time {
	if v := pw.lastReconnectAttempt.Load(); v != nil {
		if t, ok := v.(time.Time); ok {
			return t
		}
	}
	return time.Time{}
}

type ProducerFactory func(addr string) (Producer, error)

// NewProducerWrapper 创建单个 producer 封装
func NewProducerWrapper(conf ProducerConfig, factory ProducerFactory) (*ProducerWrapper, error) {
	pw := &ProducerWrapper{config: conf}
	pw.healthy.Store(false)
	pw.setLastReconnectAttempt(time.Time{})

	prod, err := factory(conf.Addr)
	if err != nil {
		pw.setLastErr(err)
		return pw, err
	}
	if err := prod.Ping(); err != nil {
		prod.Stop()
		pw.setLastErr(err)
		return pw, err
	}
	pw.producer.Store(&prod)
	pw.healthy.Store(true)
	pw.setLastErr(nil)
	return pw, nil
}
