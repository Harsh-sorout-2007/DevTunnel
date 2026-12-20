package protocol

import "time"

const (
	Version       = 1
	TypeRegister  = "REGISTER"
	ModeProtected = "PROTECTED"
)

type RegisterMessage struct {
	Type            string `json:"type"`
	ProtocolVersion int    `json:"protocol_version"`
	Mode            string `json:"mode"`
	TTLSeconds      int    `json:"ttl_seconds"`
}

const TypeRegistered = "REGISTERED"

type RegisteredMessage struct {
	Type            string    `json:"type"`
	ProtocolVersion int       `json:"protocol_version"`
	TunnelID        string    `json:"tunnel_id"`
	Hostname        string    `json:"hostname"`
	ExpiresAt       time.Time `json:"expires_at"`
	AccessKey       string    `json:"access_key"`
}

const TypeWork = "WORK"

type WorkMessage struct {
	Type      string    `json:"type"`
	RequestID string    `json:"request_id"`
	Nonce     string    `json:"nonce"`
	Deadline  time.Time `json:"deadline"`
}

const TypeWorkAuth = "WORK_AUTH"

type WorkAuthMessage struct {
	Type      string `json:"type"`
	TunnelID  string `json:"tunnel_id"`
	RequestID string `json:"request_id"`
	Nonce     string `json:"nonce"`
}
