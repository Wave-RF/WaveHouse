package mq

import (
	"strings"
	"sync"
	"time"

	"github.com/Wave-RF/WaveHouse/internal/observability"
)

const (
	// waitingRowsMax is how many rows waiting out a delay a process
	// remembers, to deliver them again ahead of it (RetryNow): about 130
	// bytes each, so 130 MB at the most. A row past it waits its delay out.
	waitingRowsMax = 1_000_000
	// retryNowChunk rows are asked for again every retryNowEvery, so that a
	// backlog asked for at once does not hold the shard's other tables' rows
	// up for as long as it takes to deliver all of it: a row delivered again
	// comes ahead of the rows not yet delivered.
	retryNowChunk = 1000
	retryNowEvery = 50 * time.Millisecond
)

// waitingKey is one row a unit delivered: its sequence in the unit's stream.
type waitingKey struct {
	part *consumerPart
	seq  uint64
}

// topicWaiting is one topic's rows waiting out a delay, each with the tail
// of its ack subject: waiting until RetryNow names the topic, asked for from
// then. A row handed back after that waits again.
type topicWaiting struct {
	waiting, asked map[waitingKey]string
}

// waitingRows is the rows this process handed back with a delay and has not
// received again, by topic, so that RetryNow can ask the server for them
// ahead of their delay: a plain nak on the row's ack subject, which the
// server takes for a row still awaiting its ack whatever delay it was given.
//
// The server does not tell an old delivery's nak from the current one's, so
// a nak for a row some process holds again has it delivered once more, and
// inserted twice. A row therefore leaves as soon as it is fetched again
// (delivered), before it waits its turn with the handler, and a unit's rows
// when the unit is no longer this process's (forget). What is left is a row
// whose delay runs out while its nak is on the way: the two cross on the
// wire, and the row is delivered twice, as any retry may deliver a row.
type waitingRows struct {
	mu sync.Mutex
	// n counts the rows held, at most waitingRowsMax.
	n       int
	byTopic map[string]*topicWaiting
	// queue is the topics with rows asked for and not yet sent, in the
	// order RetryNow named them; running is whether a sender is going.
	queue   []string
	running bool
}

// ackTail splits a row's ack subject after its stream and consumer, which
// are the unit's: what is left is the row's delivery. The subject has nine
// tokens, $JS.ACK.<stream>.<consumer> and five of the delivery, or eleven
// and more, with a domain and an account hash ahead of the stream and
// whatever a later server appends; one of any other length is not split.
func ackTail(reply string) (prefix, tail string, ok bool) {
	lead := 4
	switch n := strings.Count(reply, ".") + 1; {
	case n == 9:
	case n >= 11:
		lead = 6
	default:
		return "", "", false
	}
	i := 0
	for range lead {
		i += strings.IndexByte(reply[i:], '.') + 1
	}
	return reply[:i], reply[i:], true
}

// handedBack remembers a row part delivered and its handler handed back with
// a delay, if there is room.
func (w *waitingRows) handedBack(part *consumerPart, topicKey string, seq uint64, reply string) {
	prefix, tail, ok := ackTail(reply)
	if !ok {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.n >= waitingRowsMax {
		return
	}
	if part.ackPrefix == "" {
		part.ackPrefix = prefix
	}
	if part.ackPrefix != prefix || part.forgotten {
		return
	}
	t := w.byTopic[topicKey]
	if t == nil {
		if w.byTopic == nil {
			w.byTopic = map[string]*topicWaiting{}
		}
		t = &topicWaiting{}
		w.byTopic[topicKey] = t
	}
	if t.waiting == nil {
		t.waiting = map[waitingKey]string{}
	}
	k := waitingKey{part, seq}
	if _, ok := t.asked[k]; ok {
		delete(t.asked, k) // counted already
	} else if _, ok := t.waiting[k]; !ok {
		w.n++
	}
	t.waiting[k] = strings.Clone(tail) // not the whole subject it is a part of
}

// delivered forgets a row part has fetched again.
func (w *waitingRows) delivered(part *consumerPart, topicKey string, seq uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	t := w.byTopic[topicKey]
	if t == nil {
		return
	}
	k := waitingKey{part, seq}
	if _, ok := t.waiting[k]; ok {
		delete(t.waiting, k)
		w.n--
	} else if _, ok := t.asked[k]; ok {
		delete(t.asked, k)
		w.n--
	}
	w.dropIfEmpty(topicKey, t)
}

func (w *waitingRows) dropIfEmpty(topicKey string, t *topicWaiting) {
	if len(t.waiting) == 0 && len(t.asked) == 0 {
		delete(w.byTopic, topicKey)
	}
}

// forget drops part's rows: the unit is not this process's to ask for, for
// now (its pin went to another process) or, with ended, for good, and then
// no more of its rows are taken.
func (w *waitingRows) forget(part *consumerPart, ended bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	part.forgotten = part.forgotten || ended
	for topicKey, t := range w.byTopic {
		for _, m := range []map[waitingKey]string{t.waiting, t.asked} {
			for k := range m {
				if k.part == part {
					delete(m, k)
					w.n--
				}
			}
		}
		w.dropIfEmpty(topicKey, t)
	}
}

// ask moves the waiting rows of every topic match names to the rows asked
// for, and reports how many and whether a sender must be started.
func (w *waitingRows) ask(match func(Topic) bool) (rows int, start bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for topicKey, t := range w.byTopic {
		if len(t.waiting) == 0 || !match(parseTopicKey(topicKey)) {
			continue
		}
		rows += len(t.waiting)
		if len(t.asked) == 0 {
			t.asked = t.waiting
			w.queue = append(w.queue, topicKey)
		} else {
			for k, tail := range t.waiting {
				t.asked[k] = tail
			}
		}
		t.waiting = nil
	}
	if rows == 0 || w.running {
		return rows, false
	}
	w.running = true
	return rows, true
}

// next takes up to max of the rows asked for, as ack subjects, the oldest
// topic's first; none ends the sender.
func (w *waitingRows) next(limit int) []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var subjects []string
	for len(w.queue) > 0 && len(subjects) < limit {
		topicKey := w.queue[0]
		t := w.byTopic[topicKey]
		if t != nil {
			for k, tail := range t.asked {
				if len(subjects) == limit {
					break
				}
				subjects = append(subjects, k.part.ackPrefix+tail)
				delete(t.asked, k)
				w.n--
			}
		}
		if t == nil || len(t.asked) == 0 {
			w.queue = w.queue[1:]
			if t != nil {
				w.dropIfEmpty(topicKey, t)
			}
		}
	}
	if len(subjects) == 0 {
		w.running = false
	}
	return subjects
}

// RetryNow implements Retrier: a plain nak for each row waiting out a delay
// on a topic match names, retryNowChunk every retryNowEvery, from a goroutine
// of its own. A nak the server does not get leaves its row to its delay.
func (e *ExternalNATS) RetryNow(match func(Topic) bool) int {
	rows, start := e.waiting.ask(match)
	if start {
		go func() {
			defer observability.Crash("mq_external")
			for {
				subjects := e.waiting.next(retryNowChunk)
				if len(subjects) == 0 {
					return
				}
				if !e.closing.Load() {
					for _, s := range subjects {
						_ = e.nc.Publish(s, []byte("-NAK"))
					}
				}
				time.Sleep(retryNowEvery)
			}
		}()
	}
	return rows
}
