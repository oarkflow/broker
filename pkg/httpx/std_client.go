package httpx

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net/http"
	"time"
)

// StdClient is the default net/http implementation of Client.
type StdClient struct {
	client *http.Client
}

// NewStdClient returns a net/http-backed Client with broker semantics.
func NewStdClient(cfg ClientConfig) Client {
	timeout := cfg.Timeout
	switch {
	case timeout == 0:
		timeout = 30 * time.Second
	case timeout < 0:
		timeout = 0
	}
	var tlsCfg *tls.Config
	if cfg.TLSConfig != nil {
		tlsCfg = cfg.TLSConfig.Clone()
		if tlsCfg.InsecureSkipVerify && !cfg.AllowInsecureTLS {
			tlsCfg.InsecureSkipVerify = false
		}
	}
	tr := &http.Transport{
		TLSClientConfig:       tlsCfg,
		MaxIdleConns:          cfg.MaxIdleConns,
		MaxIdleConnsPerHost:   cfg.MaxIdleConnsPerHost,
		MaxConnsPerHost:       cfg.MaxConnsPerHost,
		ResponseHeaderTimeout: timeout,
	}
	hc := &http.Client{
		Timeout:   timeout,
		Transport: tr,
	}
	if cfg.DisableRedirects {
		hc.CheckRedirect = func(*http.Request, []*http.Request) error {
			return errors.New("redirects disabled")
		}
	}
	return &StdClient{client: hc}
}

func (c *StdClient) Do(ctx context.Context, req ClientRequest) (*ClientResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var bodyReader io.Reader
	if req.Body != nil {
		bodyReader = bytes.NewReader(req.Body)
	}
	httpReq, err := http.NewRequestWithContext(ctx, req.Method, req.URL, bodyReader)
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("User-Agent", "oarkflow-broker")
	for k, v := range req.Headers {
		httpReq.Header.Set(k, v)
	}
	resp, err := c.client.Do(httpReq)
	if err != nil {
		return nil, err
	}
	return &ClientResponse{
		StatusCode:    resp.StatusCode,
		Status:        resp.Status,
		ContentLength: resp.ContentLength,
		Headers:       resp.Header,
		Body:          resp.Body,
	}, nil
}

func (c *StdClient) Close() error {
	if c.client != nil {
		c.client.CloseIdleConnections()
	}
	return nil
}
