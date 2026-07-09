package event

import (
	"log"
	"sync"
	"time"
)

// Bus 事件总线接口
type Bus interface {
	// Publish 向指定 topic 发布事件
	Publish(topic string, event Event)

	// Subscribe 订阅 topic 并返回事件 channel
	Subscribe(topic string) <-chan Event

	// Unsubscribe 取消订阅
	Unsubscribe(topic string, ch <-chan Event)

	// Close 关闭事件总线
	Close()
}

// eventBus 内存事件总线实现
type eventBus struct {
	subscribers map[string][]chan Event
	mu          sync.RWMutex
	closed      bool
}

// NewEventBus 创建事件总线
func NewEventBus() Bus {
	return &eventBus{
		subscribers: make(map[string][]chan Event),
		closed:      false,
	}
}

// Publish 发布事件
func (eb *eventBus) Publish(topic string, event Event) {
	eb.mu.RLock()
	defer eb.mu.RUnlock()

	if eb.closed {
		log.Printf("[event-bus] 尝试向已关闭的总线发布: topic=%s status=%s",
			topic, event.Status)
		return
	}

	subscribers, exists := eb.subscribers[topic]
	if !exists || len(subscribers) == 0 {
		return
	}

	log.Printf("[event-bus] 发布事件: topic=%s status=%s subscribers=%d",
		topic, event.Status, len(subscribers))

	// 发送给所有订阅者（非阻塞）
	for _, ch := range subscribers {
		select {
		case ch <- event:
			// 发送成功
		case <-time.After(100 * time.Millisecond):
			// 订阅者太慢，跳过此消息以免阻塞
			log.Printf("[event-bus] 订阅者慢，跳过事件: topic=%s status=%s",
				topic, event.Status)
		}
	}
}

// Subscribe 订阅 topic
func (eb *eventBus) Subscribe(topic string) <-chan Event {
	eb.mu.Lock()
	defer eb.mu.Unlock()

	// 创建带缓冲的 channel，避免慢订阅者阻塞
	ch := make(chan Event, 100)

	if eb.subscribers[topic] == nil {
		eb.subscribers[topic] = make([]chan Event, 0)
	}
	eb.subscribers[topic] = append(eb.subscribers[topic], ch)

	log.Printf("[event-bus] 新订阅者: topic=%s total=%d",
		topic, len(eb.subscribers[topic]))

	return ch
}

// Unsubscribe 取消订阅
func (eb *eventBus) Unsubscribe(topic string, ch <-chan Event) {
	eb.mu.Lock()
	defer eb.mu.Unlock()

	subscribers, exists := eb.subscribers[topic]
	if !exists {
		return
	}

	// 查找并移除订阅者
	for i, subscriber := range subscribers {
		if subscriber == ch {
			close(subscriber)
			eb.subscribers[topic] = append(subscribers[:i], subscribers[i+1:]...)
			log.Printf("[event-bus] 订阅者移除: topic=%s remaining=%d",
				topic, len(eb.subscribers[topic]))
			break
		}
	}

	// 若已无订阅者，删除 topic
	if len(eb.subscribers[topic]) == 0 {
		delete(eb.subscribers, topic)
	}
}

// Close 关闭事件总线
func (eb *eventBus) Close() {
	eb.mu.Lock()
	defer eb.mu.Unlock()

	if eb.closed {
		return
	}

	eb.closed = true

	// 关闭所有订阅者 channel
	for topic, subscribers := range eb.subscribers {
		for _, ch := range subscribers {
			close(ch)
		}
		log.Printf("[event-bus] 关闭所有订阅者: topic=%s count=%d",
			topic, len(subscribers))
	}

	eb.subscribers = make(map[string][]chan Event)
}
