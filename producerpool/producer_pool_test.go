package producerpool

import (
	"errors"
	"fmt"
	"io"
	"log"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// MockProducer 实现 Producer 接口用于测试
type MockProducer struct {
	stopped      atomic.Bool
	publishErr   error
	pingErr      error
	publishCalls int
	pingCalls    int
	stopCalls    int
	mu           sync.Mutex
}

func NewMockProducer() *MockProducer {
	return &MockProducer{}
}

func (m *MockProducer) Publish(topic string, body []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.publishCalls++
	return m.publishErr
}

func (m *MockProducer) DeferredPublish(topic string, delay time.Duration, body []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.publishCalls++
	return m.publishErr
}

func (m *MockProducer) Ping() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pingCalls++
	return m.pingErr
}

func (m *MockProducer) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stopped.Store(true)
	m.stopCalls++
}

func (m *MockProducer) IsStopped() bool {
	return m.stopped.Load()
}

func (m *MockProducer) GetCalls() (publish, ping, stop int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.publishCalls, m.pingCalls, m.stopCalls
}

func (m *MockProducer) SetPublishErr(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.publishErr = err
}

func (m *MockProducer) SetPingErr(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pingErr = err
}

// 测试辅助函数
func assertEqual(t *testing.T, expected, actual interface{}) {
	t.Helper()
	if expected != actual {
		t.Errorf("expected %v, got %v", expected, actual)
	}
}

func assertNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

func assertError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Errorf("expected error but got nil")
	}
}

func assertTrue(t *testing.T, condition bool) {
	t.Helper()
	if !condition {
		t.Errorf("condition is false")
	}
}

func assertFalse(t *testing.T, condition bool) {
	t.Helper()
	if condition {
		t.Errorf("condition is true")
	}
}

func assertNotNil(t *testing.T, value interface{}) {
	t.Helper()
	if isNil(value) {
		t.Errorf("value is nil")
	}
}

func assertNil(t testing.TB, obj interface{}) {
	t.Helper()
	if !isNil(obj) {
		t.Fatalf("expected nil, got %#v", obj)
	}
}

func isNil(obj interface{}) bool {
	if obj == nil {
		return true
	}
	v := reflect.ValueOf(obj)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Ptr, reflect.Slice, reflect.Interface:
		return v.IsNil()
	}
	return false
}

func assertContains(t *testing.T, str, substr string) {
	t.Helper()
	if len(substr) == 0 {
		return
	}
	for i := 0; i <= len(str)-len(substr); i++ {
		if str[i:i+len(substr)] == substr {
			return
		}
	}
	t.Errorf("string '%s' does not contain '%s'", str, substr)
}

func TestNewProducerWrapper(t *testing.T) {
	t.Run("成功创建", func(t *testing.T) {
		mockProd := NewMockProducer()
		// Ping成功 - 默认不设置错误

		factory := func(addr string) (Producer, error) {
			return mockProd, nil
		}

		config := ProducerConfig{Addr: "localhost:4150", Priority: 1}
		wrapper, err := NewProducerWrapper(config, factory)

		assertNoError(t, err)
		assertTrue(t, wrapper.healthy.Load())
		assertEqual(t, config.Addr, wrapper.config.Addr)
		assertEqual(t, config.Priority, wrapper.config.Priority)

		// 验证Ping被调用了
		_, pingCalls, _ := mockProd.GetCalls()
		assertEqual(t, 1, pingCalls)
	})

	t.Run("创建失败", func(t *testing.T) {
		factory := func(addr string) (Producer, error) {
			return nil, errors.New("connection failed")
		}

		config := ProducerConfig{Addr: "localhost:4150", Priority: 1}
		wrapper, err := NewProducerWrapper(config, factory)

		assertError(t, err)
		assertFalse(t, wrapper.healthy.Load())
		assertNotNil(t, wrapper.GetLastErr())
	})

	t.Run("Ping失败", func(t *testing.T) {
		mockProd := NewMockProducer()
		mockProd.SetPingErr(errors.New("ping failed"))

		factory := func(addr string) (Producer, error) {
			return mockProd, nil
		}

		config := ProducerConfig{Addr: "localhost:4150", Priority: 1}
		wrapper, err := NewProducerWrapper(config, factory)

		assertError(t, err)
		assertFalse(t, wrapper.healthy.Load())
		assertNotNil(t, wrapper.GetLastErr())
		assertTrue(t, mockProd.IsStopped())
	})
}

func TestProducerPool_NewProducerPool(t *testing.T) {
	logger := log.New(io.Discard, "", log.LstdFlags)

	// 创建工厂函数
	createFactory := func(producers map[string]*MockProducer) ProducerFactory {
		return func(addr string) (Producer, error) {
			if prod, ok := producers[addr]; ok {
				return prod, nil
			}
			return nil, errors.New("mock producer not found")
		}
	}

	t.Run("成功创建连接池", func(t *testing.T) {
		mockProd1 := NewMockProducer()
		mockProd2 := NewMockProducer()

		producers := map[string]*MockProducer{
			"localhost:4150": mockProd1,
			"localhost:4151": mockProd2,
		}

		configs := []ProducerConfig{
			{Addr: "localhost:4150", Priority: 1},
			{Addr: "localhost:4151", Priority: 2},
		}

		opts := Options{
			RetryCount:     2,
			RetryBackoff:   100 * time.Millisecond,
			HealthInterval: 1 * time.Second,
			Logger:         logger,
		}

		pool, err := NewProducerPool(configs, opts, createFactory(producers))
		assertNoError(t, err)
		assertNotNil(t, pool)

		// 验证优先级排序 - 高优先级应该是活跃的
		activeConfig := pool.GetActiveProducer()
		assertNotNil(t, activeConfig)
		assertEqual(t, "localhost:4151", activeConfig.Addr) // 优先级2 > 1

		pool.Stop()
	})

	t.Run("空配置", func(t *testing.T) {
		opts := Options{Logger: logger}
		_, err := NewProducerPool([]ProducerConfig{}, opts, nil)
		assertError(t, err)
		assertContains(t, err.Error(), "no producer configs provided")
	})

	t.Run("所有Producer都不健康", func(t *testing.T) {
		producers := map[string]*MockProducer{}

		configs := []ProducerConfig{
			{Addr: "localhost:4150", Priority: 1},
		}

		opts := Options{Logger: logger}

		pool, err := NewProducerPool(configs, opts, createFactory(producers))
		assertNoError(t, err) // 应该成功创建，但没有健康的producer

		activeConfig := pool.GetActiveProducer()
		fmt.Println(activeConfig == nil)

		assertNil(t, activeConfig)

		pool.Stop()
	})
}

func TestProducerPool_Publish(t *testing.T) {
	logger := log.New(io.Discard, "", log.LstdFlags)

	// 创建工厂函数
	createFactory := func(producers map[string]*MockProducer) ProducerFactory {
		return func(addr string) (Producer, error) {
			if prod, ok := producers[addr]; ok {
				return prod, nil
			}
			return nil, errors.New("mock producer not found")
		}
	}

	t.Run("成功发布消息", func(t *testing.T) {
		mockProd := NewMockProducer()
		// Publish和Ping默认成功

		producers := map[string]*MockProducer{
			"localhost:4150": mockProd,
		}

		configs := []ProducerConfig{
			{Addr: "localhost:4150", Priority: 1},
		}

		opts := Options{
			RetryCount:   1,
			RetryBackoff: 10 * time.Millisecond,
			Logger:       logger,
		}

		pool, err := NewProducerPool(configs, opts, createFactory(producers))
		assertNoError(t, err)

		err = pool.Publish("test-topic", []byte("test-message"))
		assertNoError(t, err)

		// 验证Publish被调用了
		publishCalls, _, _ := mockProd.GetCalls()
		assertEqual(t, 1, publishCalls)

		pool.Stop()
	})

	t.Run("主Producer失败，fallback成功", func(t *testing.T) {
		mockProd1 := NewMockProducer()
		mockProd2 := NewMockProducer()

		// 主producer发布失败
		mockProd1.SetPublishErr(errors.New("publish failed"))
		// fallback producer发布成功（默认成功）

		producers := map[string]*MockProducer{
			"localhost:4150": mockProd1, // 优先级高的
			"localhost:4151": mockProd2,
		}

		configs := []ProducerConfig{
			{Addr: "localhost:4150", Priority: 2}, // 高优先级
			{Addr: "localhost:4151", Priority: 1},
		}

		opts := Options{
			RetryCount:   1,
			RetryBackoff: 10 * time.Millisecond,
			Logger:       logger,
		}

		pool, err := NewProducerPool(configs, opts, createFactory(producers))
		assertNoError(t, err)

		// 验证初始活跃producer
		activeConfig := pool.GetActiveProducer()
		assertEqual(t, "localhost:4150", activeConfig.Addr)

		err = pool.Publish("test-topic", []byte("test-message"))
		assertNoError(t, err)

		// 验证两个producer都被调用了
		publishCalls1, _, _ := mockProd1.GetCalls()
		publishCalls2, _, _ := mockProd2.GetCalls()
		assertEqual(t, 1, publishCalls1) // 失败的调用
		assertEqual(t, 1, publishCalls2) // 成功的fallback调用

		pool.Stop()
	})

	t.Run("所有Producer都失败", func(t *testing.T) {
		mockProd := NewMockProducer()
		mockProd.SetPublishErr(errors.New("all failed"))

		producers := map[string]*MockProducer{
			"localhost:4150": mockProd,
		}

		configs := []ProducerConfig{
			{Addr: "localhost:4150", Priority: 1},
		}

		opts := Options{
			RetryCount:   1,
			RetryBackoff: 10 * time.Millisecond,
			Logger:       logger,
		}

		pool, err := NewProducerPool(configs, opts, createFactory(producers))
		assertNoError(t, err)

		err = pool.Publish("test-topic", []byte("test-message"))
		assertError(t, err)
		assertContains(t, err.Error(), "publish failed after")

		pool.Stop()
	})

	t.Run("没有健康的Producer", func(t *testing.T) {
		configs := []ProducerConfig{
			{Addr: "localhost:4150", Priority: 1},
		}

		opts := Options{
			RetryCount: 1,
			Logger:     logger,
		}

		// 空的producers map，导致工厂函数返回错误
		pool, err := NewProducerPool(configs, opts, func(addr string) (Producer, error) {
			return nil, errors.New("no producer")
		})
		assertNoError(t, err)

		err = pool.Publish("test-topic", []byte("test-message"))
		assertError(t, err)
		assertEqual(t, ErrNoHealthyProducer, err)

		pool.Stop()
	})
}

func TestProducerPool_HealthCheck(t *testing.T) {
	logger := log.New(io.Discard, "", log.LstdFlags)

	t.Run("健康检查恢复不健康的Producer", func(t *testing.T) {
		// 创建一个初始Ping失败，但后续能成功的场景
		callCount := 0
		factory := func(addr string) (Producer, error) {
			callCount++
			mockProd := NewMockProducer()
			if callCount == 1 {
				// 第一次调用（初始化时）- Ping失败
				mockProd.SetPingErr(errors.New("initial ping failed"))
			}
			// 后续调用（健康检查重连时）- Ping成功
			return mockProd, nil
		}

		configs := []ProducerConfig{
			{Addr: "localhost:4150", Priority: 1},
		}

		opts := Options{
			HealthInterval: 100 * time.Millisecond, // 快速健康检查
			Logger:         logger,
		}

		pool, err := NewProducerPool(configs, opts, factory)
		assertNoError(t, err)

		// 初始状态应该没有健康的producer
		assertNil(t, pool.GetActiveProducer())

		// 等待健康检查恢复
		time.Sleep(500 * time.Millisecond)

		// 现在应该有健康的producer了
		activeConfig := pool.GetActiveProducer()
		assertNotNil(t, activeConfig)
		assertEqual(t, "localhost:4150", activeConfig.Addr)

		pool.Stop()
	})
}

func TestProducerPool_ConcurrentPublish(t *testing.T) {
	logger := log.New(io.Discard, "", log.LstdFlags)

	mockProd := NewMockProducer()
	// Publish和Ping默认成功

	producers := map[string]*MockProducer{
		"localhost:4150": mockProd,
	}

	factory := func(addr string) (Producer, error) {
		if prod, ok := producers[addr]; ok {
			return prod, nil
		}
		return nil, errors.New("mock producer not found")
	}

	configs := []ProducerConfig{
		{Addr: "localhost:4150", Priority: 1},
	}

	opts := Options{
		RetryCount: 1,
		Logger:     logger,
	}

	pool, err := NewProducerPool(configs, opts, factory)
	assertNoError(t, err)

	// 并发发布消息
	const goroutines = 10
	const messagesPerGoroutine = 10 // 减少数量以避免测试时间过长

	var wg sync.WaitGroup
	errorChan := make(chan error, goroutines*messagesPerGoroutine)

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < messagesPerGoroutine; j++ {
				err := pool.Publish("test-topic", []byte("concurrent-message"))
				if err != nil {
					select {
					case errorChan <- err:
					default:
					}
				}
			}
		}()
	}

	wg.Wait()
	close(errorChan)

	// 检查是否有错误
	errorCount := 0
	for err := range errorChan {
		t.Logf("Concurrent publish error: %v", err)
		errorCount++
	}

	assertEqual(t, 0, errorCount)

	// 验证所有消息都被发布了
	publishCalls, _, _ := mockProd.GetCalls()
	assertEqual(t, goroutines*messagesPerGoroutine, publishCalls)

	pool.Stop()
}

func TestProducerPool_Stop(t *testing.T) {
	logger := log.New(io.Discard, "", log.LstdFlags)

	mockProd1 := NewMockProducer()
	mockProd2 := NewMockProducer()

	producers := map[string]*MockProducer{
		"localhost:4150": mockProd1,
		"localhost:4151": mockProd2,
	}

	factory := func(addr string) (Producer, error) {
		if prod, ok := producers[addr]; ok {
			return prod, nil
		}
		return nil, errors.New("mock producer not found")
	}

	configs := []ProducerConfig{
		{Addr: "localhost:4150", Priority: 1},
		{Addr: "localhost:4151", Priority: 2},
	}

	opts := Options{Logger: logger}

	pool, err := NewProducerPool(configs, opts, factory)
	assertNoError(t, err)

	// 多次调用Stop应该是安全的
	pool.Stop()
	pool.Stop()

	// 验证所有producer都被停止了
	assertTrue(t, mockProd1.IsStopped())
	assertTrue(t, mockProd2.IsStopped())
}

func TestProducerPool_GetMethods(t *testing.T) {
	logger := log.New(io.Discard, "", log.LstdFlags)

	mockProd1 := NewMockProducer()
	// mockProd2 不会被使用，因为连接会失败
	mockProd3 := NewMockProducer()

	// 让第二个producer不健康
	factory := func(addr string) (Producer, error) {
		switch addr {
		case "localhost:4150":
			return mockProd1, nil
		case "localhost:4151":
			return nil, errors.New("connection failed") // 不健康
		case "localhost:4152":
			return mockProd3, nil
		default:
			return nil, errors.New("unknown addr")
		}
	}

	configs := []ProducerConfig{
		{Addr: "localhost:4150", Priority: 1},
		{Addr: "localhost:4151", Priority: 3}, // 最高优先级但不健康
		{Addr: "localhost:4152", Priority: 2},
	}

	opts := Options{Logger: logger}

	pool, err := NewProducerPool(configs, opts, factory)
	assertNoError(t, err)

	// 测试GetHealthyProducers
	healthy := pool.GetHealthyProducers()
	assertEqual(t, 2, len(healthy))

	// 测试GetActiveProducer - 应该是健康的producer中优先级最高的
	activeConfig := pool.GetActiveProducer()
	assertNotNil(t, activeConfig)
	assertEqual(t, "localhost:4152", activeConfig.Addr) // 优先级2，但是健康的最高优先级

	pool.Stop()
}

func TestProducerWrapper_ErrorHandling(t *testing.T) {
	mockProd := NewMockProducer()

	factory := func(addr string) (Producer, error) {
		return mockProd, nil
	}

	config := ProducerConfig{Addr: "localhost:4150", Priority: 1}
	wrapper, err := NewProducerWrapper(config, factory)
	assertNoError(t, err)

	// 测试setLastErr和GetLastErr
	testErr := errors.New("test error")
	wrapper.setLastErr(testErr)

	lastErr := wrapper.GetLastErr()
	assertEqual(t, testErr, lastErr)

	// 测试setLastErr(nil)覆盖现有错误
	wrapper.setLastErr(nil)
	lastErr = wrapper.GetLastErr()
	assertNoError(t, lastErr)
}

// 基准测试
func BenchmarkProducerPool_Publish(b *testing.B) {
	logger := log.New(io.Discard, "", log.LstdFlags)

	mockProd := NewMockProducer()

	producers := map[string]*MockProducer{
		"localhost:4150": mockProd,
	}

	factory := func(addr string) (Producer, error) {
		if prod, ok := producers[addr]; ok {
			return prod, nil
		}
		return nil, errors.New("mock producer not found")
	}

	configs := []ProducerConfig{
		{Addr: "localhost:4150", Priority: 1},
	}

	opts := Options{Logger: logger}

	pool, err := NewProducerPool(configs, opts, factory)
	if err != nil {
		b.Fatal(err)
	}
	defer pool.Stop()

	message := []byte("benchmark message")

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = pool.Publish("test-topic", message)
		}
	})
}
func TestProducerWrapper_GetLastErr(t *testing.T) {
	mockProd := NewMockProducer()
	factory := func(addr string) (Producer, error) {
		return mockProd, nil
	}
	config := ProducerConfig{Addr: "localhost:4150", Priority: 1}
	wrapper, err := NewProducerWrapper(config, factory)
	assertNoError(t, err)

	// 初始应该为nil
	assertNil(t, wrapper.GetLastErr())

	// 设置错误后应该能获取
	testErr := errors.New("test error")
	wrapper.setLastErr(testErr)
	assertEqual(t, testErr, wrapper.GetLastErr())

	wrapper.setLastErr(nil)
	assertNil(t, wrapper.GetLastErr())
}
