package registry

import (
	"sync"
	"time"

	"github.com/coder/websocket"
)

type Session struct {
	ID            string
	Hostname      string
	Mode          string
	ExpiresAt     time.Time
	ControlConn   *websocket.Conn
	AccessKeyHash [32]byte
}

type Registry struct {
	mu       sync.RWMutex
	sessions map[string]Session
}

func New() *Registry {
	return &Registry{
		sessions: make(map[string]Session),
	}
}

func (r *Registry) Add(session Session) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.sessions[session.ID]; exists {
		return false
	}

	r.sessions[session.ID] = session

	return true
}
func (r *Registry) Get(id string) (Session, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	session, exists := r.sessions[id]

	if !exists || !time.Now().Before(session.ExpiresAt) {
		return Session{}, false
	}

	return session, true
}
func (r *Registry) Remove(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.sessions, id)
}
