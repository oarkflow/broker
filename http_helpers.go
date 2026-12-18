package broker

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/oarkflow/broker/pkg/httpx"
)

// Interchangeable HTTP types backed by pkg/httpx.
type (
	HTTPApp        = httpx.App
	HTTPAppFactory = httpx.AppFactory
	HTTPContext    = httpx.Context
	HTTPHandler    = httpx.HandlerFunc
	HTTPStream     = httpx.StreamWriter
)

// HTTPServerOptions are the transport limits shared by every HTTP application
// the broker builds. Zero values select the documented defaults.
type HTTPServerOptions struct {
	ReadTimeout             time.Duration
	ReadHeaderTimeout       time.Duration
	WriteTimeout            time.Duration
	IdleTimeout             time.Duration
	MaxBodyBytes            int64
	AppFactory              HTTPAppFactory
	NotFoundHandler         httpx.NotFoundHandler
	MethodNotAllowedHandler httpx.MethodNotAllowedHandler
	ErrorHandler            httpx.ErrorHandler
}

// NewHTTPApp builds an interchangeable HTTPApp with the broker's transport
// defaults. When o.AppFactory is nil, it defaults to httpx.NewStdApp.
func NewHTTPApp(o HTTPServerOptions) HTTPApp {
	factory := o.AppFactory
	if factory == nil {
		factory = httpx.NewStdApp
	}
	notFoundFn := o.NotFoundHandler
	if notFoundFn == nil {
		notFoundFn = plainNotFound
	}
	methodNotAllowedFn := o.MethodNotAllowedHandler
	if methodNotAllowedFn == nil {
		methodNotAllowedFn = plainMethodNotAllowed
	}
	errFn := o.ErrorHandler
	if errFn == nil {
		errFn = httpAppErrorHandler
	}
	return factory(httpx.ServerOptions{
		ReadTimeout:             durationOr(o.ReadTimeout, 15*time.Second),
		ReadHeaderTimeout:       durationOr(o.ReadHeaderTimeout, 5*time.Second),
		WriteTimeout:            durationOr(o.WriteTimeout, 30*time.Second),
		IdleTimeout:             durationOr(o.IdleTimeout, 60*time.Second),
		MaxBodyBytes:            o.MaxBodyBytes,
		NotFoundHandler:         notFoundFn,
		MethodNotAllowedHandler: methodNotAllowedFn,
		ErrorHandler:            errFn,
	})
}

func durationOr(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

func httpAppErrorHandler(c HTTPContext, err error) {
	if errors.Is(err, httpx.ErrBodyTooLarge) {
		_ = WriteBrokerError(c, errf(ErrMessageTooLarge, "request body too large"))
		return
	}
	_ = httpError(c, "internal server error", http.StatusInternalServerError)
}

// ServeHTTPApp serves app on ln, wrapping it in TLS when tlsConfig is non-nil.
func ServeHTTPApp(app HTTPApp, ln net.Listener, tlsConfig *tls.Config) error {
	if tlsConfig != nil {
		return app.ServeTLS(ln, tlsConfig)
	}
	return app.Serve(ln)
}

// ListenHTTPApp listens on addr and serves app until it is shut down.
func ListenHTTPApp(app HTTPApp, addr string, tlsConfig *tls.Config) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return ServeHTTPApp(app, ln, tlsConfig)
}

// ShutdownHTTPApp drains app within ctx.
func ShutdownHTTPApp(ctx context.Context, app HTTPApp) error {
	if app == nil {
		return nil
	}
	return app.Shutdown(ctx)
}

// ---- request helpers ----

func decodeJSON(c HTTPContext, v any) error {
	return json.NewDecoder(strings.NewReader(string(c.Body()))).Decode(v)
}

func pathParam(c HTTPContext, name string) string {
	raw := strings.Clone(c.Param(name))
	if !strings.Contains(raw, "%") {
		return raw
	}
	if decoded, err := url.PathUnescape(raw); err == nil {
		return decoded
	}
	return raw
}

func pathPartition(c HTTPContext, name string) (int, bool) {
	partition, err := strconv.Atoi(c.Param(name))
	if err != nil || partition < 0 {
		return 0, false
	}
	return partition, true
}

func queryString(c HTTPContext, name string) string {
	return strings.Clone(c.Query(name))
}

func queryLimit(c HTTPContext, d int) int {
	if raw := queryString(c, "limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			if n > 10000 {
				n = 10000
			}
			return n
		}
	}
	return d
}

func queryDuration(c HTTPContext, key string, d time.Duration) time.Duration {
	raw := queryString(c, key)
	if raw == "" {
		return d
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
		return time.Duration(n)
	}
	if v, err := time.ParseDuration(raw); err == nil {
		return v
	}
	return d
}

func preferMinimal(c HTTPContext) bool {
	return strings.Contains(strings.ToLower(c.Header("Prefer")), "return=minimal")
}

func bearerToken(c HTTPContext) string {
	return bearerTokenFromHeader(c.Header("Authorization"))
}

func bearerTokenFromHeader(auth string) string {
	if len(auth) < len("Bearer ") || !strings.EqualFold(auth[:len("Bearer ")], "Bearer ") {
		return ""
	}
	return strings.TrimSpace(auth[len("Bearer "):])
}

func verifiedPeerCertificate(c HTTPContext) *x509.Certificate {
	state, ok := c.TLSState()
	if !ok || len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 {
		return nil
	}
	return state.VerifiedChains[0][0]
}

// ---- response helpers ----

func writeBrokerJSON(c HTTPContext, v any) error {
	return writeBrokerJSONStatus(c, http.StatusOK, v)
}

func writeBrokerJSONStatus(c HTTPContext, status int, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return httpError(c, err.Error(), http.StatusInternalServerError)
	}
	b = append(b, '\n')
	c.SetHeader("Content-Type", "application/json")
	return c.Status(status).Send(b)
}

func writeBrokerErr(c HTTPContext, err error) error {
	if err != nil {
		return WriteBrokerError(c, err)
	}
	return writeBrokerJSON(c, map[string]bool{"ok": true})
}

func httpError(c HTTPContext, msg string, status int) error {
	c.SetHeader("Content-Type", "text/plain; charset=utf-8")
	c.SetHeader("X-Content-Type-Options", "nosniff")
	return c.Status(status).SendString(msg + "\n")
}

func notFound(c HTTPContext) error { return httpError(c, "404 page not found", http.StatusNotFound) }

func methodBroker(c HTTPContext) error {
	return httpError(c, "method not allowed", http.StatusMethodNotAllowed)
}

func allowOnly(methods ...string) HTTPHandler {
	allow := strings.Join(methods, ", ")
	return func(c HTTPContext) error {
		c.SetHeader("Allow", allow)
		return methodBroker(c)
	}
}

func plainNotFound(c HTTPContext) error { return notFound(c) }

func plainMethodNotAllowed(c HTTPContext, allowed []string) error {
	c.SetHeader("Allow", strings.Join(allowed, ", "))
	return methodBroker(c)
}
