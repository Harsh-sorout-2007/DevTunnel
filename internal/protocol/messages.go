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

const (
	TypeRequestStart  = "REQUEST_START"
	TypeRequestEnd    = "REQUEST_END"
	TypeResponseStart = "RESPONSE_START"
	TypeResponseEnd   = "RESPONSE_END"
)

const (
	MaxBodySize    = 2 * 1024 * 1024
	MaxMessageSize = 64 * 1024
	MaxHeaderSize  = 32 * 1024
)

type RequestStartMessage struct {
	Type        string              `json:"type"`
	RequestID   string              `json:"request_id"`
	Method      string              `json:"method"`
	EscapedPath string              `json:"escaped_path"`
	RawQuery    string              `json:"raw_query"`
	Headers     map[string][]string `json:"headers"`
	BodyLength  int64               `json:"body_length"`
}

type ResponseStartMessage struct {
	Type       string              `json:"type"`
	RequestID  string              `json:"request_id"`
	StatusCode int                 `json:"status_code"`
	Headers    map[string][]string `json:"headers"`
	BodyLength int64               `json:"body_length"`
}

type EndMessage struct {
	Type      string `json:"type"`
	RequestID string `json:"request_id"`
}
