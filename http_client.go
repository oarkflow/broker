package broker

import (
	"context"
	"crypto/tls"
	"time"

	"github.com/oarkflow/broker/pkg/httpx"
)

// Interchangeable HTTP client types backed by pkg/httpx.
type (
	HTTPClient        = httpx.Client
	HTTPClientFactory = httpx.ClientFactory
	HTTPResponse      = httpx.ClientResponse
)

// HTTPClientConfig configures the broker's outbound HTTP clients.
type HTTPClientConfig struct {
	Timeout             time.Duration
	TLSConfig           *tls.Config
	AllowInsecureTLS    bool
	MaxIdleConns        int
	MaxIdleConnsPerHost int
	MaxConnsPerHost     int
	DisableRedirects    bool
	ClientFactory       HTTPClientFactory
}

// NewHTTPClient returns an interchangeable HTTPClient with broker semantics.
// When cfg.ClientFactory is nil, it defaults to httpx.NewStdClient.
func NewHTTPClient(cfg HTTPClientConfig) HTTPClient {
	factory := cfg.ClientFactory
	if factory == nil {
		factory = httpx.NewStdClient
	}
	return factory(httpx.ClientConfig{
		Timeout:             cfg.Timeout,
		TLSConfig:           cfg.TLSConfig,
		AllowInsecureTLS:    cfg.AllowInsecureTLS,
		MaxIdleConns:        cfg.MaxIdleConns,
		MaxIdleConnsPerHost: cfg.MaxIdleConnsPerHost,
		MaxConnsPerHost:     cfg.MaxConnsPerHost,
		DisableRedirects:    cfg.DisableRedirects,
	})
}

// SendHTTP issues method url through client with an optional body and request
// headers. The caller must Close the returned response.
func SendHTTP(ctx context.Context, client HTTPClient, method, url string, body []byte, headers map[string]string) (*HTTPResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if client == nil {
		client = NewHTTPClient(HTTPClientConfig{})
	}
	return client.Do(ctx, httpx.ClientRequest{
		Method:  method,
		URL:     url,
		Headers: headers,
		Body:    body,
	})
}

// jsonRequestHeaders is the header set for a JSON request body.
var jsonRequestHeaders = map[string]string{"Content-Type": "application/json"}
