package mockserver

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// pullWait is how long a pull waits for a message before answering with
// none, like the real service's pull without returnImmediately.
const pullWait = time.Second

type psMessage struct {
	Data        string `json:"data"`
	MessageID   string `json:"messageId"`
	PublishTime string `json:"publishTime"`
}

type subscription struct {
	topic string
	queue []psMessage
	// ready is closed and replaced whenever a message is queued.
	ready chan struct{}
}

// pubsubState is a Pub/Sub REST API in memory: topics, subscriptions
// bound to them, and at-most-once delivery (a pulled message is not
// redelivered).
type pubsubState struct {
	mu     sync.Mutex
	topics map[string]bool
	subs   map[string]*subscription
	outst  map[string]struct{}
	limit  int
	seq    uint64
}

func newPubSub(subs map[string]string, limit int) *pubsubState {
	p := &pubsubState{topics: map[string]bool{}, subs: map[string]*subscription{}, outst: map[string]struct{}{}, limit: limit}
	for sub, topic := range subs {
		p.topics[topic] = true
		p.subs[sub] = &subscription{topic: topic, ready: make(chan struct{})}
	}
	return p
}

func (p *pubsubState) publish(topic string, msgs []psMessage) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.topics[topic] = true
	ids := make([]string, len(msgs))
	now := time.Now().UTC().Format(time.RFC3339Nano)
	for i := range msgs {
		p.seq++
		msgs[i].MessageID = strconv.FormatUint(p.seq, 10)
		msgs[i].PublishTime = now
		ids[i] = msgs[i].MessageID
	}
	for _, s := range p.subs {
		if s.topic != topic {
			continue
		}
		s.queue = append(s.queue, msgs...)
		if over := len(s.queue) - p.limit; over > 0 {
			s.queue = append(s.queue[:0:0], s.queue[over:]...)
		}
		close(s.ready)
		s.ready = make(chan struct{})
	}
	return ids
}

// take removes up to n messages from sub; ok is false for an unknown
// subscription. ready is closed when more arrive.
func (p *pubsubState) take(sub string, n int) (msgs []psMessage, ackIDs []string, ready <-chan struct{}, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.subs[sub]
	if s == nil {
		return nil, nil, nil, false
	}
	if n > len(s.queue) {
		n = len(s.queue)
	}
	msgs = append([]psMessage(nil), s.queue[:n]...)
	s.queue = s.queue[n:]
	for _, m := range msgs {
		id := sub + ":" + m.MessageID
		ackIDs = append(ackIDs, id)
		if len(p.outst) < p.limit {
			p.outst[id] = struct{}{}
		}
	}
	return msgs, ackIDs, s.ready, true
}

func (s *Server) pubsubRoutes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("Ok\n")) })
	mux.HandleFunc("/v1/projects/{project}/topics/{topic}", s.handleTopic)
	mux.HandleFunc("/v1/projects/{project}/subscriptions/{sub}", s.handleSubscription)
	return mux
}

func psError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"error": map[string]any{"code": status, "message": msg}})
}

func splitAction(seg string) (name, action string) {
	name, action, _ = strings.Cut(seg, ":")
	return name, action
}

func (s *Server) handleTopic(w http.ResponseWriter, r *http.Request) {
	topic, action := splitAction(r.PathValue("topic"))
	switch {
	case r.Method == http.MethodPut && action == "":
		s.pubsub.mu.Lock()
		s.pubsub.topics[topic] = true
		s.pubsub.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]string{"name": "projects/" + r.PathValue("project") + "/topics/" + topic})
	case r.Method == http.MethodPost && action == "publish":
		raw, _ := readBody(r)
		start := time.Now()
		var req struct {
			Messages []psMessage `json:"messages"`
		}
		if json.Unmarshal(raw, &req) != nil || len(req.Messages) == 0 {
			s.stats.Record(EPPubSubPublish, time.Since(start), true, len(raw), 0)
			psError(w, http.StatusBadRequest, "publish needs messages")
			return
		}
		failed, err := s.work(r.Context(), EPPubSubPublish)
		if err != nil {
			return
		}
		if failed {
			s.stats.Record(EPPubSubPublish, time.Since(start), true, len(raw), 0)
			psError(w, s.beh.errorStatus(EPPubSubPublish), "scripted failure")
			return
		}
		ids := s.pubsub.publish(topic, req.Messages)
		out, _ := json.Marshal(map[string]any{"messageIds": ids})
		service := time.Since(start)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(out)
		s.stats.Record(EPPubSubPublish, service, false, len(raw), len(out))
	default:
		psError(w, http.StatusNotFound, "unsupported topic method")
	}
}

func (s *Server) handleSubscription(w http.ResponseWriter, r *http.Request) {
	sub, action := splitAction(r.PathValue("sub"))
	switch {
	case r.Method == http.MethodPut && action == "":
		raw, _ := readBody(r)
		var req struct {
			Topic string `json:"topic"`
		}
		_ = json.Unmarshal(raw, &req)
		topic := req.Topic[strings.LastIndexByte(req.Topic, '/')+1:]
		if topic == "" {
			psError(w, http.StatusBadRequest, "subscription needs a topic")
			return
		}
		s.pubsub.mu.Lock()
		if s.pubsub.subs[sub] == nil {
			s.pubsub.subs[sub] = &subscription{topic: topic, ready: make(chan struct{})}
		}
		s.pubsub.topics[topic] = true
		s.pubsub.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]string{"name": "projects/" + r.PathValue("project") + "/subscriptions/" + sub, "topic": req.Topic})
	case r.Method == http.MethodPost && action == "pull":
		s.handlePull(w, r, sub)
	case r.Method == http.MethodPost && action == "acknowledge":
		raw, _ := readBody(r)
		var req struct {
			AckIDs []string `json:"ackIds"`
		}
		_ = json.Unmarshal(raw, &req)
		s.pubsub.mu.Lock()
		for _, id := range req.AckIDs {
			delete(s.pubsub.outst, id)
		}
		s.pubsub.mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{})
	default:
		psError(w, http.StatusNotFound, "unsupported subscription method")
	}
}

func (s *Server) handlePull(w http.ResponseWriter, r *http.Request, sub string) {
	raw, _ := readBody(r)
	start := time.Now()
	var req struct {
		MaxMessages int `json:"maxMessages"`
	}
	_ = json.Unmarshal(raw, &req)
	if req.MaxMessages < 1 {
		req.MaxMessages = 1
	}
	failed, err := s.work(r.Context(), EPPubSubPull)
	if err != nil {
		return
	}
	if failed {
		s.stats.Record(EPPubSubPull, time.Since(start), true, len(raw), 0)
		psError(w, s.beh.errorStatus(EPPubSubPull), "scripted failure")
		return
	}
	deadline := time.NewTimer(pullWait)
	defer deadline.Stop()
	type received struct {
		AckID   string    `json:"ackId"`
		Message psMessage `json:"message"`
	}
	var got []received
	for {
		msgs, ids, ready, ok := s.pubsub.take(sub, req.MaxMessages)
		if !ok {
			s.stats.Record(EPPubSubPull, time.Since(start), true, len(raw), 0)
			psError(w, http.StatusNotFound, "Subscription does not exist: "+sub)
			return
		}
		for i, m := range msgs {
			got = append(got, received{AckID: ids[i], Message: m})
		}
		if len(got) > 0 {
			break
		}
		select {
		case <-ready:
			continue
		case <-deadline.C:
		case <-r.Context().Done():
			return
		}
		break
	}
	out, _ := json.Marshal(map[string]any{"receivedMessages": got})
	service := time.Since(start)
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(out)
	// An empty pull is not a server error: the client decides what nothing
	// to read means.
	s.stats.Record(EPPubSubPull, service, false, len(raw), len(out))
}
