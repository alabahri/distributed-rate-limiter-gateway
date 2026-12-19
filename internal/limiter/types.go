package limiter

import (
	"fmt"
	"time"
)

// Algorithm identifies the rate limiting algorithm enforced for a policy.
type Algorithm string

const (
	AlgorithmGCRA          Algorithm = "gcra"
	AlgorithmTokenBucket   Algorithm = "token_bucket"
	AlgorithmSlidingWindow Algorithm = "sliding_window"
)

// FailMode controls behavior when Redis is unavailable or circuit-broken.
type FailMode string

const (
	FailOpen   FailMode = "open"
	FailClosed FailMode = "closed"
)

// DecisionSource identifies which backend produced a Decision.
type DecisionSource string

const (
	SourceRedis         DecisionSource = "redis"
	SourceLocalFallback DecisionSource = "local_fallback"
	SourceFailClosed    DecisionSource = "fail_closed"
)

// Policy configures rate limiting rules for a tenant/route class.
type Policy struct {
	Name       string        `json:"name"`
	Algorithm  Algorithm     `json:"algorithm"`
	RatePerSec float64       `json:"rate_per_sec"`
	Burst      int           `json:"burst"`
	Window     time.Duration `json:"window"`
	FailMode   FailMode      `json:"fail_mode"`
}

// Validate checks policy invariants and applies safe defaults.
func (p Policy) Validate() (Policy, error) {
	if p.Name == "" {
		return p, fmt.Errorf("policy name is required")
	}
	if p.Algorithm == "" {
		p.Algorithm = AlgorithmGCRA
	}
	switch p.Algorithm {
	case AlgorithmGCRA, AlgorithmTokenBucket, AlgorithmSlidingWindow:
	default:
		return p, fmt.Errorf("unsupported algorithm %q", p.Algorithm)
	}
	if p.RatePerSec <= 0 {
		return p, fmt.Errorf("rate_per_sec must be positive")
	}
	if p.Burst < 1 {
		return p, fmt.Errorf("burst must be >= 1")
	}
	if p.Window <= 0 {
		p.Window = time.Duration(float64(time.Second) * float64(p.Burst) / p.RatePerSec)
		if p.Window < time.Millisecond {
			p.Window = time.Millisecond
		}
	}
	if p.FailMode == "" {
		p.FailMode = FailOpen
	}
	if p.FailMode != FailOpen && p.FailMode != FailClosed {
		return p, fmt.Errorf("unsupported fail_mode %q", p.FailMode)
	}
	return p, nil
}

// Decision is the result of evaluating a single request against a Policy.
type Decision struct {
	Allowed    bool           `json:"allowed"`
	Limit      int            `json:"limit"`
	Remaining  int            `json:"remaining"`
	RetryAfter time.Duration  `json:"retry_after"`
	ResetAfter time.Duration  `json:"reset_after"`
	PolicyName string         `json:"policy_name"`
	Algorithm  Algorithm      `json:"algorithm"`
	Source     DecisionSource `json:"source"`
}
