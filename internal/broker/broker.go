package broker

import (
	"crypto/sha256"
	"crypto/subtle"
	"sync"
	"time"

	"github.com/coder/websocket"
)

type PendingRequest struct {
	RequestID      string
	TunnelID       string
	NonceHash      [32]byte
	NonceExpiresAt time.Time
	Deadline       time.Time
	claimed        bool
	WorkConn       chan *websocket.Conn
	Done           <-chan struct{}
}

type Broker struct {
	mu      sync.RWMutex
	pending map[string]PendingRequest
}

func New() *Broker {
	return &Broker{
		pending: make(map[string]PendingRequest),
	}
}

func (b *Broker) Add(req PendingRequest) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	if _, exists := b.pending[req.RequestID]; exists {
		return false
	}

	b.pending[req.RequestID] = req

	return true

}

func (b *Broker) Get(id string) (PendingRequest, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	req, exists := b.pending[id]
	if !exists || !time.Now().Before(req.Deadline) {
		return PendingRequest{}, false
	}

	return req, true
}

func (b *Broker) Remove(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	delete(b.pending, id)
}

func (b *Broker) Claim(id, tunnelID, nonce string) (PendingRequest, bool) {
	providedHash := sha256.Sum256([]byte(nonce))

	b.mu.Lock()
	defer b.mu.Unlock()

	req, exists := b.pending[id]
	now := time.Now()

	if !exists ||
		req.claimed ||
		req.TunnelID != tunnelID ||
		!now.Before(req.Deadline) ||
		!now.Before(req.NonceExpiresAt) {

		return PendingRequest{}, false
	}

	if subtle.ConstantTimeCompare(
		providedHash[:],
		req.NonceHash[:],
	) != 1 {
		return PendingRequest{}, false
	}

	req.claimed = true
	b.pending[id] = req

	return req, true
}
