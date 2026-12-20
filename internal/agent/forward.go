package agent

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/Harsh-sorout-2007/DevTunnel/internal/protocol"
	"github.com/coder/websocket"
)

const localAddr = "127.0.0.1:3000"

var localClient = &http.Client{
	Transport: &http.Transport{
		Proxy:                  nil,
		DisableCompression:     true,
		MaxResponseHeaderBytes: protocol.MaxHeaderSize,
	},
	CheckRedirect: func(
		req *http.Request,
		via []*http.Request,
	) error {
		return http.ErrUseLastResponse
	},
}

func forwardRequest(ctx context.Context, con *websocket.Conn, requestID string) error {

	var msg protocol.RequestStartMessage

	if err := protocol.ReadJSON(ctx, con, &msg); err != nil {
		return err
	}

	if msg.Type != protocol.TypeRequestStart ||
		msg.RequestID != requestID ||
		!protocol.AllowedMethod(msg.Method) {

		return fmt.Errorf("invalid request metadata")
	}

	body, err := protocol.ReadBody(
		ctx,
		con,
		msg.BodyLength,
		protocol.TypeRequestEnd,
		requestID,
	)
	if err != nil {
		return err
	}

	if !strings.HasPrefix(msg.EscapedPath, "/") ||
		strings.ContainsAny(msg.RawQuery, "#\r\n ") {

		return fmt.Errorf("invalid request target")
	}

	path, err := url.PathUnescape(msg.EscapedPath)
	if err != nil {
		return err
	}

	target := url.URL{
		Scheme:   "http",
		Host:     localAddr,
		Path:     path,
		RawPath:  msg.EscapedPath,
		RawQuery: msg.RawQuery,
	}

	if target.EscapedPath() != msg.EscapedPath {
		return fmt.Errorf("invalid escaped path")
	}

	req, err := http.NewRequestWithContext(
		ctx,
		msg.Method,
		target.String(),
		bytes.NewReader(body),
	)
	if err != nil {
		return err
	}

	req.Header, err = protocol.CleanHeaders(msg.Headers)
	if err != nil {
		return err
	}

	response, err := localClient.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()

	if response.StatusCode < 200 || response.StatusCode > 599 {
		return fmt.Errorf("unsupported response status")
	}

	responseBody, err := io.ReadAll(
		io.LimitReader(
			response.Body,
			protocol.MaxBodySize+1,
		),
	)
	if err != nil {
		return err
	}

	if len(responseBody) > protocol.MaxBodySize {
		return fmt.Errorf("response body exceeds size limit")
	}

	headers, err := protocol.CleanHeaders(response.Header)
	if err != nil {
		return err
	}

	if msg.Method == http.MethodHead ||
		response.StatusCode == http.StatusNotModified {

		if length := response.Header.Get("Content-Length"); length != "" {
			headers.Set("Content-Length", length)
		}
	}

	responseMsg := protocol.ResponseStartMessage{
		Type:       protocol.TypeResponseStart,
		RequestID:  requestID,
		StatusCode: response.StatusCode,
		Headers:    headers,
		BodyLength: int64(len(responseBody)),
	}

	if err := protocol.WriteJSON(ctx, con, responseMsg); err != nil {
		return err
	}

	return protocol.WriteBody(
		ctx,
		con,
		responseBody,
		protocol.TypeResponseEnd,
		requestID,
	)
}
