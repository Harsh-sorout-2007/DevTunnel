package protocol

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/coder/websocket"
)

func WriteJSON(ctx context.Context, con *websocket.Conn, msg any) error {

	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	if len(data) > MaxMessageSize {
		return fmt.Errorf("JSON message exceeds size limit")
	}

	return con.Write(ctx, websocket.MessageText, data)
}

func ReadJSON(ctx context.Context, con *websocket.Conn, dst any) error {

	messageType, data, err := con.Read(ctx)
	if err != nil {
		return err
	}

	if messageType != websocket.MessageText {
		return fmt.Errorf("expected text message")
	}

	if len(data) > MaxMessageSize {
		return fmt.Errorf("JSON message exceeds size limit")
	}

	return json.Unmarshal(data, dst)
}

func WriteBody(ctx context.Context, con *websocket.Conn, body []byte, endType string, requestID string) error {

	if len(body) > MaxBodySize {
		return fmt.Errorf("body exceeds size limit")
	}

	for len(body) > 0 {

		chunkSize := MaxMessageSize

		if len(body) < chunkSize {
			chunkSize = len(body)
		}

		chunk := body[:chunkSize]

		err := con.Write(
			ctx,
			websocket.MessageBinary,
			chunk,
		)
		if err != nil {
			return err
		}

		body = body[chunkSize:]
	}

	return WriteJSON(ctx, con, EndMessage{
		Type:      endType,
		RequestID: requestID,
	})
}

func ReadBody(ctx context.Context, con *websocket.Conn, bodyLength int64, endType string, requestID string) ([]byte, error) {

	if bodyLength < 0 || bodyLength > MaxBodySize {
		return nil, fmt.Errorf("invalid body length")
	}

	body := make([]byte, 0, int(bodyLength))

	for int64(len(body)) < bodyLength {

		messageType, chunk, err := con.Read(ctx)
		if err != nil {
			return nil, err
		}

		if messageType != websocket.MessageBinary {
			return nil, fmt.Errorf("expected binary message")
		}

		if len(chunk) == 0 || len(chunk) > MaxMessageSize {
			return nil, fmt.Errorf("invalid chunk size")
		}

		if int64(len(body))+int64(len(chunk)) > bodyLength {
			return nil, fmt.Errorf("received more bytes than expected")
		}

		body = append(body, chunk...)
	}

	var end EndMessage

	if err := ReadJSON(ctx, con, &end); err != nil {
		return nil, err
	}

	if end.Type != endType || end.RequestID != requestID {
		return nil, fmt.Errorf("invalid end message")
	}

	return body, nil
}
