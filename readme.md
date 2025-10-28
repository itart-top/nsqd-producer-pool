# nsqd-producer-pool

> 🌐 高可用 NSQ Producer 连接池 — 自动故障转移与健康检测

项目博客（设计与实现详解）：https://itart.cn/blogs/2025/practice/nsqd-producer-auto-failover.html

## 概述

`nsqd-producer-pool` 是一个用于封装多个 NSQ Producer 的轻量级连接池，目标是在单个 producer 不可用时实现自动故障转移（auto failover）和自动重连（auto reconnect）。

该实现关注点：高可用、并发安全、平滑切换与尽量减少消息丢失。

核心特性：

- 按优先级选择活动 producer（Priority）。
- 定期健康检查并自动重连故障 producer。
- 发布失败时自动 fallback 到其他健康 producer，并带有指数退避 + 抖动重试。
- 支持延迟发布（DeferredPublish）、普通发布（Publish）。
- 友好的日志接口（可注入 `*log.Logger`）。
- 并发重连限制以控制资源（`MaxConcurrentConns`）。

## 适用场景

- 多个 nsqd 节点部署，需要客户端自动在节点间切换。
- 生产环境需要提升 producer 可用性并降低单点故障风险。

## 快速开始

### 安装

```
# 替换为你的 module 路径
go get github.com/yourname/nsqd-producer-pool@latest
```

### 使用示例

```go
package main

import (
	"log"
	"time"

	"github.com/nsqio/go-nsq"
	"github.com/itart-top/nsqd-producer-pool/producerpool"
)

// NSQProducerFactory 用于创建 NSQProducer 实例
func NSQProducerFactory(addr string) (producerpool.Producer, error) {
	config := nsq.NewConfig()
	producer, err := nsq.NewProducer(addr, config)
	if err != nil {
		return nil, err
	}
	return producer, nil
}

func main() {
	configs := []producerpool.ProducerConfig{
		{Addr: "10.0.0.1:4150", Priority: 100},
		{Addr: "10.0.0.2:4150", Priority: 90},
	}

	opts := producerpool.Options{
		RetryCount:         10,
		RetryBackoff:       time.Second,
		HealthInterval:     5 * time.Second,
		ReconnectTimeout:   3 * time.Second,
		MaxConcurrentConns: 2,
		Logger:             log.Default(),
	}

	pool, err := producerpool.NewProducerPool(configs, opts, NSQProducerFactory)
	if err != nil {
		log.Fatalf("new pool failed: %v", err)
	}

	// 发布消息
	if err := pool.Publish("topic.test", []byte("hello world")); err != nil {
		log.Printf("publish failed: %v", err)
	}

	// 延迟发布
	if err := pool.DeferredPublish("topic.test", 10*time.Second, []byte("delayed")); err != nil {
		log.Printf("deferred publish failed: %v", err)
	}

	// 查询状态
	active := pool.GetActiveProducer()
	if active != nil {
		log.Printf("active producer: %v", *active)
	}

	// 结束时关闭
	pool.Stop()
}

```



## API（概要）

```go
// Producer 定义了 NSQ 消息生产者的基本操作接口
type Producer interface {
    // Publish 立即向指定 topic 发送消息
    Publish(topic string, body []byte) error

    // DeferredPublish 向指定 topic 发送延迟消息
    // delay 表示延迟时间
    DeferredPublish(topic string, delay time.Duration, body []byte) error

    // Ping 用于检测当前 Producer 是否健康可用
    Ping() error

    // Stop 停止 Producer 的运行，释放资源
    Stop()
}

// NewProducerPool 创建一个 ProducerPool
// configs: 生产者配置列表
// opts: 可选配置参数
// factory: 用于创建 Producer 的工厂方法
func NewProducerPool(configs []ProducerConfig, opts Options, factory ProducerFactory) (*ProducerPool, error)

// Publish 向 ProducerPool 中的健康生产者发送消息
func (p *ProducerPool) Publish(topic string, body []byte) error

// DeferredPublish 向 ProducerPool 中的健康生产者发送延迟消息
func (p *ProducerPool) DeferredPublish(topic string, delay time.Duration, body []byte) error

// Stop 停止 ProducerPool 中所有生产者，并释放资源
func (p *ProducerPool) Stop()

// GetHealthyProducers 返回当前健康可用的 Producer 配置列表
func (p *ProducerPool) GetHealthyProducers() []ProducerConfig

// GetActiveProducer 返回当前正在使用的活跃 Producer 配置
func (p *ProducerPool) GetActiveProducer() *ProducerConfig
```



### 主要配置项（`Options`）

- `RetryCount`：发布时的最大重试次数，默认 `50`。
- `RetryBackoff`：重试基准间隔（将用于指数退避），默认 `1s`。
- `HealthInterval`：健康检查周期，默认 `5s`。
- `ReconnectTimeout`：工厂重建连接超时，默认 `3s`。
- `MaxConcurrentConns`：并发重连的最大数量，默认等于 producer 数量。
- `Logger`：可选，自定义 `*log.Logger`。

## 设计要点与行为说明

### 优先级与活动选择

- `ProducerConfig.Priority` 越大，优先级越高。初始化时按优先级排序，`ProducerPool` 会优先选择最高优先级的健康节点作为 `active`。

### 健康检查与自动重连

- `ProducerPool` 启动一个后台的 `healthLoop`，按 `HealthInterval` 周期检查每个不可用 producer 是否需要重连。
- 重连由 `ProducerFactory` 创建新的 `Producer`，并在 `Ping()` 成功后替换掉旧实例。替换过程是无缝的：旧实例会在短延迟后被 `Stop()`。
- 为避免重连风暴，使用 `MaxConcurrentConns` 限制并发重连数；同时对同一节点的重连有最小间隔限制 `minReconnectInterval`。

### 发布失败处理

- 发布时优先使用 `active` producer，如果失败会把该 producer 标记为 `healthy=false` 并尝试使用其他健康 producer。
- 每次重试之间使用指数退避 + 随机抖动 (`backoffWithJitter`) 来降低雪崩风险。
- 如果最终没有任何健康 producer，会返回 `ErrNoHealthyProducer`。

### 并发与安全

- 内部使用 `atomic` 与 `sync` 包来保证并发安全，例如：`producer` 指针、`healthy` 标记、`activeProd` 的切换等。
- 对于 `Publish` 的并发调用，`active` producer 的读写操作是无阻塞的；当 `active` 发生切换时会尽量减少对正在进行发布的影响。

### 日志与监控

- 通过 `Options.Logger` 注入 `*log.Logger`，所有关键事件（切换、重连、失败等）都会产生日志，便于运维定位。

## 常见注意事项

- `ProducerFactory` 的实现必须保证在 `Ping()` 成功前，不应把不可用的连接当作可用返回。
- `Stop()` 会阻塞直到后台健康检查退出并关闭所有 producer；确保在程序退出前调用。
- 根据业务重要性，合理调节 `RetryCount` 与 `RetryBackoff`，避免长时间阻塞发布线程。

## 示例：实现一个简单的 `ProducerFactory`

> 下面为伪代码，仅用于说明如何把你的 NSQ 客户端接入 `ProducerPool`。

```go
// NSQProducerFactory 用于创建 NSQProducer 实例
func NSQProducerFactory(addr string) (producerpool.Producer, error) {
	config := nsq.NewConfig()
	producer, err := nsq.NewProducer(addr, config)
	if err != nil {
		return nil, err
	}
	return producer, nil
}
```



## 🧑‍💻 License

MIT License © 2025 [itart.cn](https://itart.cn/)