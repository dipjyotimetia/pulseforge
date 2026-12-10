package pubsub

import "sync"

// Broker is an in-memory topic log. Pull cursors are independent per group.
type Broker struct {
	mu      sync.Mutex
	topics  map[string][]string
	cursors map[string]int
}

// NewBroker returns an empty broker.
func NewBroker() *Broker {
	return &Broker{
		topics:  map[string][]string{},
		cursors: map[string]int{},
	}
}

// Publish appends body to topic.
func (b *Broker) Publish(topic, body string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.topics == nil {
		b.topics = map[string][]string{}
	}
	b.topics[topic] = append(b.topics[topic], body)
}

// Pull returns the next message for group on topic. Each group starts at
// offset zero and advances on its own.
func (b *Broker) Pull(topic, group string) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.cursors == nil {
		b.cursors = map[string]int{}
	}
	key := topic + "\x00" + group
	msgs := b.topics[topic]
	i := b.cursors[key]
	if i >= len(msgs) {
		return "", false
	}
	b.cursors[key] = i + 1
	return msgs[i], true
}
