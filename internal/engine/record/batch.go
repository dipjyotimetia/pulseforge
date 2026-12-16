package record

// Tx applies several updates under one acquisition of the recorder's lock.
// It is only valid inside the Update callback that received it.
type Tx struct {
	r *Recorder
}

// Update runs fn with the recorder locked, so a journey's counters and
// samples cost one lock round trip instead of one per update. fn must not
// call other Recorder methods (they would deadlock) and should not block.
func (r *Recorder) Update(fn func(Tx)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fn(Tx{r: r})
}

// Add increments a run-total counter and the current interval counter.
func (t Tx) Add(name string, n uint64) {
	t.r.addLocked(name, n)
}

// Observe records a latency sample on the run and interval histograms.
func (t Tx) Observe(series string, nanos int64) {
	t.r.observeLocked(series, nanos)
}

// NoteSocketError records a transport failure in the same batch as the operation.
func (t Tx) NoteSocketError() { t.Add(counterSocketErrors, 1) }

// NoteLag records scheduler lag like Recorder.NoteLag.
func (t Tx) NoteLag(nanos int64) {
	t.r.observeLocked(seriesSchedulerLag, nanos)
	t.r.addLocked(counterLagSamples, 1)
}

// NoteMiss counts a missed arrival like Recorder.NoteMiss.
func (t Tx) NoteMiss(cause string) {
	t.r.addLocked(counterMissedArrival, 1)
	if cause != "" {
		t.r.addLocked(counterMissedArrival+"."+cause, 1)
	}
}

// OKPrefix starts the success-only copy of a latency series: an op that
// succeeded is observed on both "<series>" and "ok:<series>". Reports use
// it for APDEX, where a failed request must count as frustrated however
// fast it failed. Code that lists series skips it.
const OKPrefix = "ok:"
