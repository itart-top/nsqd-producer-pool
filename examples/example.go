package main

import (
	"fmt"
	"log"
	"time"

	"github.com/itart-top/nsqd-producer-pool/producerpool"
)

// 示例实现：可以直接替换成nsq的Producer
type NSQProducer struct {
	addr string
}

func (p *NSQProducer) Publish(topic string, body []byte) error {
	log.Printf("[mock] publish to %s: %s", p.addr, string(body))
	return nil
}

func (p *NSQProducer) DeferredPublish(topic string, delay time.Duration, body []byte) error {
	log.Printf("[mock] deferred publish to %s (delay=%v): %s", p.addr, delay, string(body))
	return nil
}

func (p *NSQProducer) Ping() error { return nil }
func (p *NSQProducer) Stop()       {}

func main() {
	configs := []producerpool.ProducerConfig{
		{Addr: "127.0.0.1:4150", Priority: 10}, // 主节点
		{Addr: "127.0.0.2:4150", Priority: 5},  // 备节点
	}

	opts := producerpool.Options{
		RetryCount:       5,
		HealthInterval:   3 * time.Second,
		ReconnectTimeout: 2 * time.Second,
		Logger:           log.Default(),
	}

	pool, err := producerpool.NewProducerPool(configs, opts, func(addr string) (producerpool.Producer, error) {
		return &NSQProducer{addr: addr}, nil
	})
	if err != nil {
		log.Fatalf("init pool error: %v", err)
	}

	defer pool.Stop()

	for i := 0; i < 10; i++ {
		err := pool.Publish("demo-topic", []byte(fmt.Sprintf("msg-%d", i)))
		if err != nil {
			log.Printf("publish failed: %v", err)
		}
		time.Sleep(1 * time.Second)
	}
}
