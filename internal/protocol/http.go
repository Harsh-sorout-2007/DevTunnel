package protocol

import (
	"fmt"
	"net/http"
	"strings"
)

func AllowedMethod(method string) bool {
	switch method {
	case http.MethodGet,
		http.MethodHead,
		http.MethodPost,
		http.MethodPut,
		http.MethodPatch,
		http.MethodDelete,
		http.MethodOptions:
		return true

	default:
		return false
	}
}

func CleanHeaders(headers http.Header) (http.Header, error) {

	blocked := map[string]bool{
		"connection":             true,
		"keep-alive":             true,
		"proxy-connection":       true,
		"proxy-authenticate":     true,
		"proxy-authorization":    true,
		"te":                     true,
		"trailer":                true,
		"transfer-encoding":      true,
		"upgrade":                true,
		"host":                   true,
		"content-length":         true,
		"x-tunnel-access-key":    true,
		"forwarded":              true,
		"x-real-ip":              true,
		"x-devtunnel-request-id": true,
	}

	for name, values := range headers {
		if strings.EqualFold(name, "Connection") {
			for _, value := range values {
				for _, token := range strings.Split(value, ",") {
					blocked[strings.ToLower(strings.TrimSpace(token))] = true
				}
			}
		}
	}

	result := make(http.Header)
	size := 0

	for name, values := range headers {

		lowerName := strings.ToLower(name)

		for _, value := range values {
			size += len(name) + len(value) + 4

			if size > MaxHeaderSize {
				return nil, fmt.Errorf("headers exceed size limit")
			}

			if blocked[lowerName] ||
				strings.HasPrefix(lowerName, "x-forwarded-") {
				continue
			}

			result.Add(name, value)
		}
	}

	return result, nil
}
