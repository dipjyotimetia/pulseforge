package evidence

import "math/bits"

// Live latency buckets: the compact log-linear form in which fleet workers
// send live latency to the controller (worker.v0 LatencyBuckets). Values
// under 2*LiveSub nanoseconds have a bucket each; above, each power of two
// is split into LiveSub buckets, so a bucket is at most 1/LiveSub of its
// value wide. LiveBucketCount buckets cover every int64.
const (
	liveSubBits = 5
	// LiveSub is the number of buckets each power of two is split into.
	LiveSub = 1 << liveSubBits
	// LiveBucketCount is the number of buckets that cover every int64.
	LiveBucketCount = (64-liveSubBits-1)*LiveSub + 2*LiveSub
)

// LiveBucket is the bucket index of v nanoseconds; negative values go to
// bucket 0.
func LiveBucket(v int64) int {
	if v < 2*LiveSub {
		return int(max(v, 0))
	}
	e := bits.Len64(uint64(v)) - (liveSubBits + 1)
	m := int(uint64(v) >> uint(e))
	return (e+1)*LiveSub + (m - LiveSub)
}

// LiveBucketBounds is bucket i's lower bound and width.
func LiveBucketBounds(i int) (lo, width int64) {
	if i < 2*LiveSub {
		return int64(i), 1
	}
	e := i/LiveSub - 1
	m := int64(LiveSub + i%LiveSub)
	return m << uint(e), int64(1) << uint(e)
}
