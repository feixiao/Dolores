package httpx

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
)

// DialWS upgrades an HTTP(S)/WS(S) endpoint to WebSocket with connectTimeout and context support.
func DialWS(ctx context.Context, provider, op, rawURL string, headers http.Header, connectTimeout time.Duration) (*websocket.Conn, error) {
	if connectTimeout <= 0 {
		connectTimeout = 3 * time.Second
	}
	dialer := websocket.Dialer{
		Proxy:            http.ProxyFromEnvironment,
		HandshakeTimeout: connectTimeout,
	}
	conn, resp, err := dialer.DialContext(ctx, rawURL, headers)
	if err != nil {
		if resp != nil && resp.StatusCode >= 400 {
			snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			resp.Body.Close()
			return nil, ClassifyHTTPStatus(provider, op, resp.StatusCode, string(snippet))
		}
		return nil, WrapTransportError(provider, op, err)
	}
	return conn, nil
}
