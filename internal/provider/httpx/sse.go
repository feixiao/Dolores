package httpx

import (
	"bufio"
	"context"
	"errors"
	"io"
	"strings"
)

// SSEEvent represents one Server-Sent Event frame.
type SSEEvent struct {
	Event string
	Data  string
}

// ReadSSE parses an SSE stream using bufio.Reader (supporting arbitrary line lengths),
// enforcing maxBytes and honoring ctx cancellation.
func ReadSSE(ctx context.Context, provider, op string, r io.Reader, maxBytes int64, fn func(SSEEvent) error) error {
	if maxBytes <= 0 {
		maxBytes = 16 << 20
	}
	br := bufio.NewReaderSize(r, 16*1024)

	var (
		totalBytes int64
		evName     string
		dataLines  []string
	)

	dispatch := func() error {
		if len(dataLines) == 0 && evName == "" {
			return nil
		}
		ev := SSEEvent{
			Event: evName,
			Data:  strings.Join(dataLines, "\n"),
		}
		evName = ""
		dataLines = dataLines[:0]
		return fn(ev)
	}

	for {
		if err := ctx.Err(); err != nil {
			return WrapTransportError(provider, op, err)
		}
		line, err := br.ReadString('\n')
		totalBytes += int64(len(line))
		if totalBytes > maxBytes {
			return &ProviderError{
				Provider:  provider,
				Operation: op,
				Code:      "response_too_large",
				Message:   "SSE stream exceeded max_response_bytes",
				Retryable: false,
				Err:       ErrResponseTooLarge,
			}
		}

		if len(line) > 0 {
			trimmed := strings.TrimRight(line, "\r\n")
			if trimmed == "" {
				if cbErr := dispatch(); cbErr != nil {
					return cbErr
				}
			} else if !strings.HasPrefix(trimmed, ":") {
				field, val, hasColon := strings.Cut(trimmed, ":")
				if hasColon {
					val = strings.TrimPrefix(val, " ")
					switch field {
					case "event":
						evName = val
					case "data":
						dataLines = append(dataLines, val)
					}
				}
			}
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				if cbErr := dispatch(); cbErr != nil {
					return cbErr
				}
				return nil
			}
			return WrapTransportError(provider, op, err)
		}
	}
}
