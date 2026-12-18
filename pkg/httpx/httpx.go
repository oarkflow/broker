// Package httpx defines interchangeable HTTP server, router, context, and
// client abstractions for the broker so any HTTP framework (net/http,
// oarkflow/fh, fiber, gin, etc.) can be plugged in without coupling core
// packages to a specific transport implementation.
package httpx

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"time"
)

// ErrBodyTooLarge is returned by Context.LimitBody or request reading when a
// request body exceeds the configured ceiling.
var ErrBodyTooLarge = errors.New("httpx: request body too large")

// StreamWriter writes and flushes streaming response chunks (SSE, NDJSON).
type StreamWriter interface {
	io.Writer
	Flush() error
}

// HandlerFunc handles an HTTP request using an interchangeable Context.
type HandlerFunc func(Context) error

// NotFoundHandler handles unmatched routes.
type NotFoundHandler func(Context) error

// MethodNotAllowedHandler handles requests where the path matched another method.
type MethodNotAllowedHandler func(Context, []string) error

// ErrorHandler renders errors returned from handlers.
type ErrorHandler func(Context, error)

// ServerOptions configures an interchangeable HTTP App.
type ServerOptions struct {
	ReadTimeout             time.Duration
	ReadHeaderTimeout       time.Duration
	WriteTimeout            time.Duration
	IdleTimeout             time.Duration
	MaxBodyBytes            int64
	NotFoundHandler         NotFoundHandler
	MethodNotAllowedHandler MethodNotAllowedHandler
	ErrorHandler            ErrorHandler
}

// AppFactory constructs an App from ServerOptions.
type AppFactory func(ServerOptions) App

// App is an interchangeable HTTP server and router.
type App interface {
	Use(handlers ...HandlerFunc)
	Add(method, path string, handlers ...HandlerFunc)
	Get(path string, handlers ...HandlerFunc)
	Post(path string, handlers ...HandlerFunc)
	Put(path string, handlers ...HandlerFunc)
	Delete(path string, handlers ...HandlerFunc)
	Listen(addr string) error
	Serve(ln net.Listener) error
	ServeTLS(ln net.Listener, cfg *tls.Config) error
	Shutdown(ctx context.Context) error
}

// Context is an interchangeable per-request HTTP context.
type Context interface {
	Next() error
	Method() string
	Path() string
	OriginalURL() string
	Param(name string) string
	Query(name string) string
	Header(name string) string
	RequestHeaders() map[string][]string
	Body() []byte
	LimitBody(maxBytes int64) error
	Context() context.Context
	SetContext(ctx context.Context)
	RemoteIP() string
	Host() string
	TLSState() (tls.ConnectionState, bool)
	Locals(key string, val ...any) any
	Status(code int) Context
	StatusCode() int
	SetHeader(key, value string)
	Send(b []byte) error
	SendString(s string) error
	SendStatus(code int) error
	Stream(fn func(StreamWriter) error) error
	Hijack(fn func(net.Conn, *bufio.ReadWriter) error) error
}

// ClientConfig configures an interchangeable outbound HTTP client.
type ClientConfig struct {
	Timeout             time.Duration
	TLSConfig           *tls.Config
	AllowInsecureTLS    bool
	MaxIdleConns        int
	MaxIdleConnsPerHost int
	MaxConnsPerHost     int
	DisableRedirects    bool
}

// ClientRequest describes an outbound HTTP request.
type ClientRequest struct {
	Method  string
	URL     string
	Headers map[string]string
	Body    []byte
}

// ClientResponse describes an outbound HTTP response.
type ClientResponse struct {
	StatusCode    int
	Status        string
	ContentLength int64
	Headers       map[string][]string
	Body          io.ReadCloser
}

// Close closes the response body if present.
func (r *ClientResponse) Close() error {
	if r == nil || r.Body == nil {
		return nil
	}
	return r.Body.Close()
}

// IsSuccess reports whether the status code is in the 2xx range.
func (r *ClientResponse) IsSuccess() bool {
	return r != nil && r.StatusCode >= 200 && r.StatusCode < 300
}

// Client is an interchangeable outbound HTTP client.
type Client interface {
	Do(ctx context.Context, req ClientRequest) (*ClientResponse, error)
	Close() error
}

// ClientFactory constructs a Client from ClientConfig.
type ClientFactory func(ClientConfig) Client
