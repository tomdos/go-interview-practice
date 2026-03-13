package main

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Core Rate Limiter Interface
type RateLimiter interface {
	Allow() bool
	AllowN(n int) bool
	Wait(ctx context.Context) error
	WaitN(ctx context.Context, n int) error
	Limit() int
	Burst() int
	Reset()
	GetMetrics() RateLimiterMetrics
}

// Rate Limiter Metrics
type RateLimiterMetrics struct {
	TotalRequests   int64
	AllowedRequests int64
	DeniedRequests  int64
	AverageWaitTime time.Duration
}

// Token Bucket Rate Limiter
type TokenBucketLimiter struct {
	mu         sync.Mutex
	rate       int       // tokens per second
	burst      int       // maximum burst capacity
	tokens     float64   // current token count
	lastRefill time.Time // last token refill time
	metrics    RateLimiterMetrics
	waitQueue  []chan struct{} // queue for waiting requests
}

// NewTokenBucketLimiter creates a new token bucket rate limiter
func NewTokenBucketLimiter(rate int, burst int) RateLimiter {
	// TODO: Implement token bucket rate limiter constructor
	// Initialize with proper rate, burst capacity, and current time
	// Set initial token count to burst capacity
	return &TokenBucketLimiter{
		rate:       rate,
		burst:      burst,
		tokens:     float64(burst),
		lastRefill: time.Now(),
		metrics:    RateLimiterMetrics{},
		waitQueue:  make([]chan struct{}, 0),
	}
}

func (tb *TokenBucketLimiter) tbRefill() {
	now := time.Now()
	elapsed := now.Sub(tb.lastRefill).Seconds()
	// fmt.Printf("- elapsed: %f, tokens: %f, new: %f\n", elapsed, tb.tokens, min(tb.tokens+elapsed*float64(tb.rate), float64(tb.burst)))
	tb.lastRefill = now
	tb.tokens = min(tb.tokens+elapsed*float64(tb.rate), float64(tb.burst))
}

func (tb *TokenBucketLimiter) Allow() bool {
	// TODO: Implement Allow method for token bucket
	// 1. Calculate time elapsed since last refill
	// 2. Add tokens based on elapsed time and rate
	// 3. Cap tokens at burst capacity
	// 4. If tokens >= 1, consume one token and return true
	// 5. Update metrics

	tb.mu.Lock()
	defer tb.mu.Unlock()

	tb.tbRefill()
	tb.metrics.TotalRequests++

	if tb.tokens < 1.0 {
		tb.metrics.DeniedRequests++
		return false
	}

	tb.metrics.AllowedRequests++
	tb.tokens--
	return true
}

func (tb *TokenBucketLimiter) AllowN(n int) bool {
	// TODO: Implement AllowN method for token bucket
	// Similar to Allow() but check for n tokens availability
	tb.mu.Lock()
	defer tb.mu.Unlock()

	tb.tbRefill()
	tb.metrics.TotalRequests++

	if tb.tokens < float64(n) {
		tb.metrics.DeniedRequests++
		return false
	}

	tb.metrics.AllowedRequests++
	tb.tokens -= float64(n)
	return true
}

func (tb *TokenBucketLimiter) Wait(ctx context.Context) error {
	// TODO: Implement blocking Wait method
	// 1. If Allow() returns true, return immediately
	// 2. Calculate wait time based on token deficit
	// 3. Use context timeout and cancellation
	// 4. Update average wait time metrics

	atomic.AddInt64(&tb.metrics.TotalRequests, 1)

	if tb.Allow() {
		atomic.AddInt64(&tb.metrics.AllowedRequests, 1)
		return nil
	}

	// validate how many what remains till 1 whole token and divide by rate - this should eventually give us
	// smaller value than rate / sec because there might be always a fraction of tokens left
	waitTime := time.Duration(max((1.0-tb.tokens), 0) / float64(tb.rate) * float64(time.Second))

	for {
		select {
		case <-ctx.Done():
			atomic.AddInt64(&tb.metrics.DeniedRequests, 1)
			return ctx.Err()
		case <-time.After(waitTime):
			if tb.Allow() {
				atomic.AddInt64(&tb.metrics.AllowedRequests, 1)
				return nil
			}
		}
	}
}

func (tb *TokenBucketLimiter) WaitN(ctx context.Context, n int) error {
	for cnt := 0; cnt < n; cnt++ {
		if err := tb.Wait(ctx); err != nil {
			return err
		}
	}

	return nil
}

func (tb *TokenBucketLimiter) Limit() int {
	return tb.rate
}

func (tb *TokenBucketLimiter) Burst() int {
	return tb.burst
}

func (tb *TokenBucketLimiter) Reset() {
	// TODO: Reset the rate limiter state
	// Set tokens to burst capacity, reset metrics, clear wait queue
	tb.mu.Lock()
	defer tb.mu.Unlock()
	tb.tokens = float64(tb.burst)
	tb.lastRefill = time.Now()
	tb.metrics = RateLimiterMetrics{}
	tb.waitQueue = make([]chan struct{}, 0)
}

func (tb *TokenBucketLimiter) GetMetrics() RateLimiterMetrics {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	return tb.metrics
}

// Sliding Window Rate Limiter
type SlidingWindowLimiter struct {
	mu         sync.Mutex
	rate       int
	windowSize time.Duration
	requests   []time.Time // timestamps of recent requests
	metrics    RateLimiterMetrics
}

// NewSlidingWindowLimiter creates a new sliding window rate limiter
func NewSlidingWindowLimiter(rate int, windowSize time.Duration) RateLimiter {
	// TODO: Implement sliding window rate limiter constructor
	return &SlidingWindowLimiter{
		rate:       rate,
		windowSize: windowSize,
		requests:   make([]time.Time, 0),
		metrics:    RateLimiterMetrics{},
	}
}

func (sw *SlidingWindowLimiter) swRefill() {
	// remove old timestamps
	oldestRequest := time.Now().Add(-sw.windowSize)
	lastIdx := -1
	for idx, val := range sw.requests {
		if val.After(oldestRequest) {
			lastIdx = idx
			break
		}
	}

	// if the lastIdx ==  -1 then all request are old
	if lastIdx == -1 {
		sw.requests = make([]time.Time, 0)
	} else {
		sw.requests = append([]time.Time{}, sw.requests[lastIdx:]...)
	}
}

func (sw *SlidingWindowLimiter) Allow() bool {
	return sw.AllowN(1)
}

func (sw *SlidingWindowLimiter) AllowN(n int) bool {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	sw.metrics.TotalRequests += int64(n)
	sw.swRefill()

	// count number of actual requests and decided whether a new request would be allowed
	if len(sw.requests)+n <= sw.rate {
		sw.metrics.AllowedRequests += int64(n)
		newRequests := make([]time.Time, 0)
		now := time.Now()
		for i := 0; i < n; i++ {
			newRequests = append(newRequests, now)
		}
		sw.requests = append(sw.requests, newRequests...)
		return true
	}

	sw.metrics.DeniedRequests += int64(n)
	return false
}

func (sw *SlidingWindowLimiter) Wait(ctx context.Context) error {
	return sw.WaitN(ctx, 1)
}

func (sw *SlidingWindowLimiter) WaitN(ctx context.Context, n int) error {
	atomic.AddInt64(&sw.metrics.TotalRequests, int64(n))

	if sw.AllowN(n) {
		atomic.AddInt64(&sw.metrics.AllowedRequests, int64(n))
		return nil
	}

	// calculate how long to wait until some of the requests are removed
	// there might be eventually 3 situations:
	// 1) requests is empty , waitTime = 0
	// 2) there are 'n' or more requests, hence use the n-th request for waitTime
	// 3) there are less than 'n' requests, use the last request to waitTime
	calculate_wait_time := func() time.Duration {
		sw.mu.Lock()
		waitTime := time.Duration(0)
		if len(sw.requests) >= n {
			waitTime = min(sw.windowSize-time.Since(sw.requests[n-1]), 0)
		} else if len(sw.requests) > 1 {
			waitTime = min(sw.windowSize-time.Since(sw.requests[len(sw.requests)-1]), 0)
		}
		sw.mu.Unlock()

		return waitTime
	}

	waitTime := calculate_wait_time()

	for {
		select {
		case <-ctx.Done():
			atomic.AddInt64(&sw.metrics.DeniedRequests, int64(n))
			return ctx.Err()
		case <-time.After(waitTime):
			if sw.AllowN(n) {
				atomic.AddInt64(&sw.metrics.AllowedRequests, int64(n))
				return nil
			} else {
				waitTime = calculate_wait_time()
			}
		}
	}
}

func (sw *SlidingWindowLimiter) Limit() int {
	return sw.rate
}

func (sw *SlidingWindowLimiter) Burst() int {
	return sw.rate // sliding window doesn't have burst concept
}

func (sw *SlidingWindowLimiter) Reset() {
	// TODO: Reset sliding window state
	sw.mu.Lock()
	defer sw.mu.Unlock()
	sw.requests = make([]time.Time, 0)
	sw.metrics = RateLimiterMetrics{}
}

func (sw *SlidingWindowLimiter) GetMetrics() RateLimiterMetrics {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	return sw.metrics
}

// Fixed Window Rate Limiter
type FixedWindowLimiter struct {
	mu           sync.Mutex
	rate         int
	windowSize   time.Duration
	windowStart  time.Time
	requestCount int
	metrics      RateLimiterMetrics
}

// NewFixedWindowLimiter creates a new fixed window rate limiter
func NewFixedWindowLimiter(rate int, windowSize time.Duration) RateLimiter {
	// TODO: Implement fixed window rate limiter constructor
	return &FixedWindowLimiter{
		rate:         rate,
		windowSize:   windowSize,
		windowStart:  time.Now(),
		requestCount: rate,
		metrics:      RateLimiterMetrics{},
	}
}

func (fw *FixedWindowLimiter) fwRefill() {
	elapsed := time.Since(fw.windowStart)
	if fw.windowSize <= elapsed {
		fw.windowStart = time.Now()
		fw.requestCount = fw.rate
	}
}

func (fw *FixedWindowLimiter) Allow() bool {
	// TODO: Implement Allow method for fixed window
	// 1. Check if current time is in a new window
	// 2. If new window, reset counter and window start time
	// 3. If request count < rate, increment and allow
	// 4. Update metrics

	fw.mu.Lock()
	defer fw.mu.Unlock()
	fw.metrics.TotalRequests++

	fw.fwRefill()

	if fw.requestCount <= 0 {
		fw.metrics.DeniedRequests++
		return false
	}

	fw.requestCount--
	fw.metrics.AllowedRequests++
	return true
}

func (fw *FixedWindowLimiter) AllowN(n int) bool {
	// TODO: Implement AllowN method for fixed window
	fw.mu.Lock()
	defer fw.mu.Unlock()
	fw.metrics.TotalRequests += int64(n)

	fw.fwRefill()

	if fw.requestCount < n {
		fw.metrics.DeniedRequests += int64(n)
		return false
	}

	fw.requestCount -= n
	fw.metrics.AllowedRequests += int64(n)
	return true
}

func (fw *FixedWindowLimiter) Wait(ctx context.Context) error {
	atomic.AddInt64(&fw.metrics.TotalRequests, 1)

	if fw.Allow() {
		atomic.AddInt64(&fw.metrics.AllowedRequests, 1)
		return nil
	}

	waitTime := fw.windowSize - min(fw.windowSize, time.Since(fw.windowStart))

	for {
		select {
		case <-ctx.Done():
			atomic.AddInt64(&fw.metrics.DeniedRequests, 1)
			return ctx.Err()
		case <-time.After(waitTime):
			if fw.Allow() {
				atomic.AddInt64(&fw.metrics.AllowedRequests, 1)
				return nil
			}
		}
	}
}

func (fw *FixedWindowLimiter) WaitN(ctx context.Context, n int) error {
	for cnt := 0; cnt < n; cnt++ {
		if err := fw.Wait(ctx); err != nil {
			return err
		}
	}

	return nil
}

func (fw *FixedWindowLimiter) Limit() int {
	return fw.rate
}

func (fw *FixedWindowLimiter) Burst() int {
	return fw.rate
}

func (fw *FixedWindowLimiter) Reset() {
	// TODO: Reset fixed window state
	fw.mu.Lock()
	defer fw.mu.Unlock()
	fw.windowStart = time.Now()
	fw.requestCount = fw.rate
	fw.metrics = RateLimiterMetrics{}
}

func (fw *FixedWindowLimiter) GetMetrics() RateLimiterMetrics {
	fw.mu.Lock()
	defer fw.mu.Unlock()
	return fw.metrics
}

// Rate Limiter Factory
type RateLimiterFactory struct{}

type RateLimiterConfig struct {
	Algorithm  string        // "token_bucket", "sliding_window", "fixed_window"
	Rate       int           // requests per second
	Burst      int           // maximum burst capacity (for token bucket)
	WindowSize time.Duration // for sliding window and fixed window
}

// NewRateLimiterFactory creates a new rate limiter factory
func NewRateLimiterFactory() *RateLimiterFactory {
	return &RateLimiterFactory{}
}

func (f *RateLimiterFactory) CreateLimiter(config RateLimiterConfig) (RateLimiter, error) {
	// TODO: Implement factory method to create different types of rate limiters
	// Validate configuration and create appropriate limiter type
	switch config.Algorithm {
	case "token_bucket":
		if config.Rate <= 0 || config.Burst <= 0 {
			return nil, fmt.Errorf("invalid token bucket configuration: rate and burst must be positive")
		}
		return NewTokenBucketLimiter(config.Rate, config.Burst), nil
	case "sliding_window":
		if config.Rate <= 0 || config.WindowSize <= 0 {
			return nil, fmt.Errorf("invalid sliding window configuration: rate and window size must be positive")
		}
		return NewSlidingWindowLimiter(config.Rate, config.WindowSize), nil
	case "fixed_window":
		if config.Rate <= 0 || config.WindowSize <= 0 {
			return nil, fmt.Errorf("invalid fixed window configuration: rate and window size must be positive")
		}
		return NewFixedWindowLimiter(config.Rate, config.WindowSize), nil
	default:
		return nil, fmt.Errorf("unsupported algorithm: %s", config.Algorithm)
	}
}

// HTTP Middleware for rate limiting
func RateLimitMiddleware(limiter RateLimiter) func(http.Handler) http.Handler {
	// TODO: Implement HTTP middleware for rate limiting
	// 1. Check if request is allowed using limiter.Allow()
	// 2. If allowed, call next handler
	// 3. If rate limited, return HTTP 429 (Too Many Requests)
	// 4. Add appropriate headers (X-RateLimit-Remaining, X-RateLimit-Reset, etc.)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if limiter.Allow() {
				next.ServeHTTP(w, r)
			} else {
				w.Header().Set("X-RateLimit-Limit", fmt.Sprintf("%d", limiter.Limit()))
				w.Header().Set("X-RateLimit-Remaining", "0")
				w.WriteHeader(http.StatusTooManyRequests)
				w.Write([]byte("Rate limit exceeded"))
			}
		})
	}
}

// Advanced Features (Optional - for extra credit)

// DistributedRateLimiter - Rate limiter that works across multiple instances
type DistributedRateLimiter struct {
	// TODO: Implement distributed rate limiting using Redis or similar
	// This is an advanced feature for extra credit
}

// AdaptiveRateLimiter - Rate limiter that adjusts limits based on system load
type AdaptiveRateLimiter struct {
	// TODO: Implement adaptive rate limiting
	// Monitor system metrics and adjust rate limits dynamically
}

// Demo function to show basic usage
func main() {
	limiter := NewTokenBucketLimiter(10, 1)
	if limiter.Allow() {
		fmt.Println("Request allowed 1")
	}
	time.Sleep(200 * time.Millisecond)
	// if limiter.Wait(context.Background()) == nil {
	// 	fmt.Println("Request wait allowed 1")
	// }
	if limiter.Allow() {
		fmt.Println("Request allowed 2")
	}
	time.Sleep(100 * time.Millisecond)
	if limiter.Allow() {
		fmt.Println("Request allowed 3")
	}
}
