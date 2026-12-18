// Package fhhttp adapts github.com/oarkflow/fh to the broker's interchangeable
// pkg/httpx interfaces so examples can run the broker on oarkflow/fh.
package fhhttp

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"net"
	"strings"
	"time"

	"github.com/oarkflow/broker/pkg/httpx"
	"github.com/oarkflow/fh"
)

// App wraps *fh.App to implement httpx.App.
type App struct {
	raw *fh.App
}

// WrapApp adapts an existing *fh.App to httpx.App.
func WrapApp(app *fh.App) *App {
	return &App{raw: app}
}

// NewApp constructs an *fh.App implementing httpx.App from httpx.ServerOptions.
func NewApp(o httpx.ServerOptions) httpx.App {
	opts := []fh.Option{
		fh.WithStartupBannerDisabled(true),
		fh.WithReadTimeout(o.ReadTimeout),
		fh.WithReadHeaderTimeout(o.ReadHeaderTimeout),
		fh.WithWriteTimeout(o.WriteTimeout),
		fh.WithIdleTimeout(o.IdleTimeout),
		fh.WithSafeParams(true),
	}
	if o.MaxBodyBytes > 0 {
		opts = append(opts, fh.WithMaxRequestBodySize(int(o.MaxBodyBytes)))
	}
	if o.NotFoundHandler != nil {
		nf := o.NotFoundHandler
		opts = append(opts, fh.WithNotFoundHandler(func(c fh.Ctx) error {
			return nf(&fhContext{c: c})
		}))
	}
	if o.MethodNotAllowedHandler != nil {
		mna := o.MethodNotAllowedHandler
		opts = append(opts, fh.WithMethodNotAllowedHandler(func(c fh.Ctx, allowed []string) error {
			return mna(&fhContext{c: c}, allowed)
		}))
	}
	if o.ErrorHandler != nil {
		eh := o.ErrorHandler
		opts = append(opts, fh.WithErrorHandler(func(c fh.Ctx, err error) {
			if isBodyTooLarge(err) {
				err = httpx.ErrBodyTooLarge
			}
			eh(&fhContext{c: c}, err)
		}))
	}
	return &App{raw: fh.New(opts...)}
}

func isBodyTooLarge(err error) bool {
	if errors.Is(err, fh.ErrBodyTooLarge) {
		return true
	}
	var he *fh.HTTPError
	return errors.As(err, &he) && he.Status == fh.StatusPayloadTooLarge
}

// Raw returns the underlying *fh.App.
func (a *App) Raw() *fh.App { return a.raw }

func wrapHandlers(handlers []httpx.HandlerFunc) []fh.HandlerFunc {
	out := make([]fh.HandlerFunc, len(handlers))
	for i, h := range handlers {
		fn := h
		out[i] = func(c fh.Ctx) error {
			return fn(&fhContext{c: c})
		}
	}
	return out
}

func (a *App) Use(handlers ...httpx.HandlerFunc) { a.raw.Use(wrapHandlers(handlers)...) }
func (a *App) Add(method, path string, handlers ...httpx.HandlerFunc) {
	a.raw.Add(method, path, wrapHandlers(handlers)...)
}
func (a *App) Get(path string, handlers ...httpx.HandlerFunc)    { a.raw.Get(path, wrapHandlers(handlers)...) }
func (a *App) Post(path string, handlers ...httpx.HandlerFunc)   { a.raw.Post(path, wrapHandlers(handlers)...) }
func (a *App) Put(path string, handlers ...httpx.HandlerFunc)    { a.raw.Put(path, wrapHandlers(handlers)...) }
func (a *App) Delete(path string, handlers ...httpx.HandlerFunc) { a.raw.Delete(path, wrapHandlers(handlers)...) }
func (a *App) Listen(addr string) error                           { return a.raw.Listen(addr) }
func (a *App) Serve(ln net.Listener) error                        { return a.raw.Serve(ln) }
func (a *App) ServeTLS(ln net.Listener, cfg *tls.Config) error    { return a.raw.ServeTLS(ln, cfg) }
func (a *App) Shutdown(ctx context.Context) error                 { return a.raw.ShutdownWithContext(ctx) }

type fhContext struct {
	c fh.Ctx
}

func (c *fhContext) Next() error                          { return c.c.Next() }
func (c *fhContext) Method() string                       { return c.c.Method() }
func (c *fhContext) Path() string                         { return c.c.Path() }
func (c *fhContext) OriginalURL() string                  { return c.c.OriginalURL() }
func (c *fhContext) Param(name string) string             { return strings.Clone(c.c.Params(name)) }
func (c *fhContext) Query(name string) string             { return strings.Clone(c.c.Query(name)) }
func (c *fhContext) Header(name string) string            { return c.c.Get(name) }
func (c *fhContext) RequestHeaders() map[string][]string  { return c.c.GetReqHeaders() }
func (c *fhContext) Body() []byte                         { return c.c.BodyCopy() }
func (c *fhContext) Context() context.Context             { return c.c.Context() }
func (c *fhContext) SetContext(ctx context.Context)       { c.c.SetContext(ctx) }
func (c *fhContext) RemoteIP() string                     { return c.c.IP() }
func (c *fhContext) Host() string                         { return c.c.Hostname() }
func (c *fhContext) TLSState() (tls.ConnectionState, bool) { return fh.RequestTLSState(c.c) }
func (c *fhContext) Locals(key string, val ...any) any    { return c.c.Locals(key, val...) }
func (c *fhContext) StatusCode() int                      { return c.c.StatusCode() }
func (c *fhContext) SetHeader(key, value string)          { c.c.Set(key, value) }
func (c *fhContext) Send(b []byte) error                  { return c.c.Send(b) }
func (c *fhContext) SendString(s string) error            { return c.c.SendString(s) }
func (c *fhContext) SendStatus(code int) error            { return c.c.SendStatus(code) }

func (c *fhContext) Status(code int) httpx.Context {
	c.c.Status(code)
	return c
}

func (c *fhContext) LimitBody(maxBytes int64) error {
	if err := fh.LimitRequestBody(c.c, maxBytes); err != nil {
		if isBodyTooLarge(err) {
			return httpx.ErrBodyTooLarge
		}
		return err
	}
	return nil
}

func (c *fhContext) Stream(fn func(httpx.StreamWriter) error) error {
	return c.c.Stream(func(sw *fh.StreamWriter) error {
		return fn(sw)
	})
}

func (c *fhContext) Hijack(fn func(net.Conn, *bufio.ReadWriter) error) error {
	return c.c.Hijack(func(rc *fh.ResponseConn) error {
		rw := bufio.NewReadWriter(bufio.NewReader(rc), bufio.NewWriter(rc))
		return fn(rc, rw)
	})
}

// Client wraps *fh.Client to implement httpx.Client.
type Client struct {
	raw *fh.Client
}

const noDeadline = 100 * 365 * 24 * time.Hour

// NewClient constructs an *fh.Client implementing httpx.Client.
func NewClient(cfg httpx.ClientConfig) httpx.Client {
	timeout := cfg.Timeout
	switch {
	case timeout == 0:
		timeout = 30 * time.Second
	case timeout < 0:
		timeout = noDeadline
	}
	redirect := fh.RedirectPolicy{Max: 10, StripSensitiveHeaders: true}
	if cfg.DisableRedirects {
		redirect = fh.RedirectPolicy{Max: 1, SameHostOnly: true, HTTPSOnly: true}
	}
	return &Client{
		raw: fh.NewClient(fh.ClientConfig{
			UserAgent:             "oarkflow-broker",
			Timeout:               timeout,
			ResponseHeaderTimeout: timeout,
			TLSConfig:             cfg.TLSConfig,
			AllowInsecureTLS:      cfg.AllowInsecureTLS,
			MaxIdleConns:          cfg.MaxIdleConns,
			MaxIdleConnsPerHost:   cfg.MaxIdleConnsPerHost,
			MaxConnsPerHost:       cfg.MaxConnsPerHost,
			Retry:                 fh.NoRetry(),
			Redirect:              redirect,
			ResponseBodyLimit:     -1,
			Logger:                fh.NewNoopLogger(),
		}),
	}
}

func (c *Client) Do(ctx context.Context, req httpx.ClientRequest) (*httpx.ClientResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	r := c.raw.R().Headers(req.Headers)
	if req.Body != nil {
		r = r.Bytes(req.Body)
	}
	resp, err := r.Send(ctx, req.Method, req.URL)
	if err != nil {
		return nil, err
	}
	return &httpx.ClientResponse{
		StatusCode:    resp.StatusCode(),
		Status:        resp.Raw.Status,
		ContentLength: resp.Raw.ContentLength,
		Headers:       resp.Header(),
		Body:          resp.Reader(),
	}, nil
}

func (c *Client) Close() error {
	return c.raw.Close()
}
