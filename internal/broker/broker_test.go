package broker

import (
	"crypto/sha256"
	"testing"
	"time"
)

func TestBrokerLifecycle(t *testing.T) {
	b := New()

	req := PendingRequest{
		RequestID: "request-1",
		TunnelID:  "tunnel-1",
		Deadline:  time.Now().Add(time.Minute),
	}

	if !b.Add(req) {
		t.Fatal("failed to add request")
	}

	if b.Add(req) {
		t.Fatal("duplicate request should be rejected")
	}

	if _, exists := b.Get(req.RequestID); !exists {
		t.Fatal("expected valid request to exist")
	}

	b.Remove(req.RequestID)

	if _, exists := b.Get(req.RequestID); exists {
		t.Fatal("request should have been removed")
	}
}

func TestBrokerExpiredRequest(t *testing.T) {
	b := New()

	req := PendingRequest{
		RequestID: "request-1",
		TunnelID:  "tunnel-1",
		Deadline:  time.Now().Add(-time.Minute),
	}

	b.Add(req)

	if _, exists := b.Get(req.RequestID); exists {
		t.Fatal("expired request should not be accessible")
	}
}

func TestBrokerClaim(t *testing.T) {
	b := New()
	nonce := "test-nonce"

	req := PendingRequest{
		RequestID:      "request-1",
		TunnelID:       "tunnel-1",
		Deadline:       time.Now().Add(time.Minute),
		NonceHash:      sha256.Sum256([]byte(nonce)),
		NonceExpiresAt: time.Now().Add(5 * time.Second),
	}

	b.Add(req)

	if _, ok := b.Claim("request-1", "wrong-tunnel", nonce); ok {
		t.Fatal("wrong tunnel should be rejected")
	}

	if _, ok := b.Claim("request-1", "tunnel-1", "wrong-nonce"); ok {
		t.Fatal("incorrect nonce should be rejected")
	}

	if _, ok := b.Claim("request-1", "tunnel-1", nonce); !ok {
		t.Fatal("valid claim should succeed")
	}

	if _, ok := b.Claim("request-1", "tunnel-1", nonce); ok {
		t.Fatal("nonce reuse should be rejected")
	}
}

func TestBrokerClaimExpiredNonce(t *testing.T) {
	b := New()
	nonce := "test-nonce"

	req := PendingRequest{
		RequestID:      "request-1",
		TunnelID:       "tunnel-1",
		Deadline:       time.Now().Add(time.Minute),
		NonceHash:      sha256.Sum256([]byte(nonce)),
		NonceExpiresAt: time.Now().Add(-time.Second),
	}

	b.Add(req)

	if _, ok := b.Claim("request-1", "tunnel-1", nonce); ok {
		t.Fatal("expired nonce should be rejected")
	}
}

func TestBrokerConcurrentClaim(t *testing.T) {
	b := New()
	nonce := "test-nonce"

	b.Add(PendingRequest{
		RequestID:      "request-1",
		TunnelID:       "tunnel-1",
		Deadline:       time.Now().Add(time.Minute),
		NonceHash:      sha256.Sum256([]byte(nonce)),
		NonceExpiresAt: time.Now().Add(time.Minute),
	})

	const attempts = 20

	results := make(chan bool, attempts)

	for i := 0; i < attempts; i++ {
		go func() {
			_, ok := b.Claim("request-1", "tunnel-1", nonce)
			results <- ok
		}()
	}

	successfulClaims := 0

	for i := 0; i < attempts; i++ {
		if <-results {
			successfulClaims++
		}
	}

	if successfulClaims != 1 {
		t.Fatalf("expected exactly one successful claim, got %d",
			successfulClaims)
	}
}
