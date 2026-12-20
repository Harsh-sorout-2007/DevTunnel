package protocol

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestCodecRoundTrip(t *testing.T) {

	tests := []struct {
		name string
		body []byte
	}{
		{"empty_body", []byte{}},
		{"small_body", []byte("Hello DevTunnel")},
		{"multiple_chunks", bytes.Repeat([]byte("A"), 150*1024)},
		{"binary_body", []byte{0, 255, 128, 64}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			ctx, cancel := context.WithTimeout(
				context.Background(),
				5*time.Second,
			)
			defer cancel()

			server := httptest.NewServer(http.HandlerFunc(
				func(w http.ResponseWriter, r *http.Request) {

					con, err := websocket.Accept(w, r, nil)
					if err != nil {
						t.Error(err)
						return
					}
					defer con.CloseNow()

					msg := RequestStartMessage{
						Type:        TypeRequestStart,
						RequestID:   "req123",
						Method:      "POST",
						EscapedPath: "/echo",
						BodyLength:  int64(len(tt.body)),
					}

					err = WriteJSON(ctx, con, msg)
					if err != nil {
						t.Error(err)
						return
					}

					err = WriteBody(
						ctx,
						con,
						tt.body,
						TypeRequestEnd,
						msg.RequestID,
					)

					if err != nil {
						t.Error(err)
					}
				},
			))
			defer server.Close()

			wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

			con, _, err := websocket.Dial(ctx, wsURL, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer con.CloseNow()

			con.SetReadLimit(MaxMessageSize)

			var msg RequestStartMessage

			if err := ReadJSON(ctx, con, &msg); err != nil {
				t.Fatal(err)
			}

			if msg.Type != TypeRequestStart ||
				msg.Method != "POST" ||
				msg.RequestID != "req123" ||
				msg.EscapedPath != "/echo" ||
				msg.BodyLength != int64(len(tt.body)) {

				t.Fatalf("unexpected message: %+v", msg)
			}

			body, err := ReadBody(
				ctx,
				con,
				msg.BodyLength,
				TypeRequestEnd,
				msg.RequestID,
			)

			if err != nil {
				t.Fatal(err)
			}

			if !bytes.Equal(body, tt.body) {
				t.Fatal("received body does not match original body")
			}
		})
	}
}

func TestReadBodyInvalidLength(t *testing.T) {

	lengths := []int64{
		-1,
		MaxBodySize + 1,
	}

	for _, length := range lengths {

		_, err := ReadBody(
			context.Background(),
			nil,
			length,
			TypeRequestEnd,
			"req123",
		)

		if err == nil {
			t.Errorf("expected error for body length %d", length)
		}
	}
}
func TestWriteBodyTooLarge(t *testing.T) {

	body := make([]byte, MaxBodySize+1)

	err := WriteBody(
		context.Background(),
		nil,
		body,
		TypeRequestEnd,
		"req123",
	)

	if err == nil {
		t.Fatal("expected oversized body to be rejected")
	}
}
