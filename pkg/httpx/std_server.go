package httpx

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

type routeEntry struct {
	method   string
	segments []string
	handlers []HandlerFunc
}

// StdApp is the default net/http implementation of App.
type StdApp struct {
	opts       ServerOptions
	middleware []HandlerFunc
	routes     []routeEntry
	mu         sync.Mutex
	server     *http.Server
}

// NewStdApp returns a net/http-backed App with the given options.
func NewStdApp(opts ServerOptions) App {
	return &StdApp{opts: opts}
}

func (a *StdApp) Use(handlers ...HandlerFunc) {
	a.middleware = append(a.middleware, handlers...)
}

func (a *StdApp) Add(method, path string, handlers ...HandlerFunc) {
	a.routes = append(a.routes, routeEntry{
		method:   strings.ToUpper(method),
		segments: splitPath(path),
		handlers: append([]HandlerFunc(nil), handlers...),
	})
}

func (a *StdApp) Get(path string, handlers ...HandlerFunc)    { a.Add(http.MethodGet, path, handlers...) }
func (a *StdApp) Post(path string, handlers ...HandlerFunc)   { a.Add(http.MethodPost, path, handlers...) }
func (a *StdApp) Put(path string, handlers ...HandlerFunc)    { a.Add(http.MethodPut, path, handlers...) }
func (a *StdApp) Delete(path string, handlers ...HandlerFunc) { a.Add(http.MethodDelete, path, handlers...) }

func (a *StdApp) Listen(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return a.Serve(ln)
}

func (a *StdApp) Serve(ln net.Listener) error {
	srv := a.buildServer(ln.Addr().String(), nil)
	err := srv.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (a *StdApp) ServeTLS(ln net.Listener, cfg *tls.Config) error {
	srv := a.buildServer(ln.Addr().String(), cfg)
	err := srv.ServeTLS(ln, "", "")
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (a *StdApp) Shutdown(ctx context.Context) error {
	a.mu.Lock()
	srv := a.server
	a.mu.Unlock()
	if srv == nil {
		return nil
	}
	return srv.Shutdown(ctx)
}

func (a *StdApp) buildServer(addr string, tlsCfg *tls.Config) *http.Server {
	srv := &http.Server{
		Addr:              addr,
		Handler:           a,
		TLSConfig:         tlsCfg,
		ReadTimeout:       durationOr(a.opts.ReadTimeout, 15*time.Second),
		ReadHeaderTimeout: durationOr(a.opts.ReadHeaderTimeout, 5*time.Second),
		WriteTimeout:      durationOr(a.opts.WriteTimeout, 30*time.Second),
		IdleTimeout:       durationOr(a.opts.IdleTimeout, 60*time.Second),
	}
	a.mu.Lock()
	a.server = srv
	a.mu.Unlock()
	return srv
}

func durationOr(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

// ServeHTTP implements http.Handler so StdApp can also be mounted on any net/http server or httptest.
func (a *StdApp) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if a.opts.MaxBodyBytes > 0 && r.Body != nil {
		r.Body = http.MaxBytesReader(w, r.Body, a.opts.MaxBodyBytes)
	}
	segs := splitPath(r.URL.Path)
	var matched *routeEntry
	var params map[string]string
	var allowed []string
	allowedSeen := make(map[string]struct{})

	for i := range a.routes {
		rt := &a.routes[i]
		p, ok := matchSegments(rt.segments, segs)
		if !ok {
			continue
		}
		if _, seen := allowedSeen[rt.method]; !seen {
			allowedSeen[rt.method] = struct{}{}
			allowed = append(allowed, rt.method)
		}
		if matched == nil && (rt.method == r.Method || (r.Method == http.MethodHead && rt.method == http.MethodGet)) {
			matched = rt
			params = p
		}
	}

	chain := make([]HandlerFunc, 0, len(a.middleware)+4)
	chain = append(chain, a.middleware...)
	if matched != nil {
		chain = append(chain, matched.handlers...)
	} else if len(allowed) > 0 && r.Method != http.MethodOptions {
		chain = append(chain, func(c Context) error {
			if a.opts.MethodNotAllowedHandler != nil {
				return a.opts.MethodNotAllowedHandler(c, allowed)
			}
			c.SetHeader("Allow", strings.Join(allowed, ", "))
			return c.SendStatus(http.StatusMethodNotAllowed)
		})
	} else {
		chain = append(chain, func(c Context) error {
			if a.opts.NotFoundHandler != nil {
				return a.opts.NotFoundHandler(c)
			}
			return c.SendStatus(http.StatusNotFound)
		})
	}

	ctx := &stdContext{
		w:      w,
		r:      r,
		params: params,
		chain:  chain,
		index:  -1,
	}
	if err := ctx.Next(); err != nil {
		if a.opts.ErrorHandler != nil {
			a.opts.ErrorHandler(ctx, err)
		} else if !ctx.responded {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	}
}

func splitPath(p string) []string {
	p = strings.Trim(p, "/")
	if p == "" {
		return nil
	}
	return strings.Split(p, "/")
}

func matchSegments(pattern, path []string) (map[string]string, bool) {
	var params map[string]string
	for i, seg := range pattern {
		if strings.HasPrefix(seg, "*") {
			if params == nil {
				params = make(map[string]string)
			}
			name := strings.TrimPrefix(seg, "*")
			if name != "" {
				if i < len(path) {
					params[name] = strings.Join(path[i:], "/")
				} else {
					params[name] = ""
				}
			}
			return params, true
		}
		if i >= len(path) {
			return nil, false
		}
		if strings.HasPrefix(seg, ":") {
			if params == nil {
				params = make(map[string]string)
			}
			params[strings.TrimPrefix(seg, ":")] = path[i]
			continue
		}
		if seg != path[i] {
			return nil, false
		}
	}
	if len(pattern) != len(path) {
		return nil, false
	}
	return params, true
}

type stdContext struct {
	w         http.ResponseWriter
	r         *http.Request
	params    map[string]string
	chain     []HandlerFunc
	index     int
	status    int
	responded bool
	bodyRead  bool
	bodyBytes []byte
	bodyErr   error
	locals    map[string]any
}

func (c *stdContext) Next() error {
	c.index++
	if c.index >= len(c.chain) {
		return nil
	}
	return c.chain[c.index](c)
}

func (c *stdContext) Method() string      { return c.r.Method }
func (c *stdContext) Path() string        { return c.r.URL.Path }
func (c *stdContext) OriginalURL() string { return c.r.URL.RequestURI() }

func (c *stdContext) Param(name string) string {
	if c.params == nil {
		return ""
	}
	return c.params[name]
}

func (c *stdContext) Query(name string) string { return c.r.URL.Query().Get(name) }
func (c *stdContext) Header(name string) string {
	if strings.EqualFold(name, "Host") {
		if h := c.r.Header.Get("Host"); h != "" {
			return h
		}
		return c.r.Host
	}
	return c.r.Header.Get(name)
}

func (c *stdContext) RequestHeaders() map[string][]string { return c.r.Header }

func (c *stdContext) readBody() ([]byte, error) {
	if c.bodyRead {
		return c.bodyBytes, c.bodyErr
	}
	c.bodyRead = true
	if c.r.Body == nil {
		return nil, nil
	}
	b, err := io.ReadAll(c.r.Body)
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			err = ErrBodyTooLarge
		}
		c.bodyErr = err
		return nil, err
	}
	c.bodyBytes = b
	return b, nil
}

func (c *stdContext) Body() []byte {
	b, _ := c.readBody()
	return b
}

func (c *stdContext) LimitBody(maxBytes int64) error {
	if maxBytes <= 0 {
		return nil
	}
	if c.r.ContentLength > maxBytes {
		return ErrBodyTooLarge
	}
	if c.bodyRead {
		if int64(len(c.bodyBytes)) > maxBytes {
			return ErrBodyTooLarge
		}
		return c.bodyErr
	}
	if c.r.Body != nil {
		c.r.Body = http.MaxBytesReader(c.w, c.r.Body, maxBytes)
	}
	_, err := c.readBody()
	return err
}

func (c *stdContext) Context() context.Context     { return c.r.Context() }
func (c *stdContext) SetContext(ctx context.Context) { c.r = c.r.WithContext(ctx) }

func (c *stdContext) RemoteIP() string {
	if host, _, err := net.SplitHostPort(c.r.RemoteAddr); err == nil {
		return host
	}
	return c.r.RemoteAddr
}

func (c *stdContext) Host() string {
	if host, _, err := net.SplitHostPort(c.r.Host); err == nil {
		return host
	}
	return c.r.Host
}

type tlsStateContextKey struct{}

// WithTLSState attaches a TLS ConnectionState to ctx for testing.
func WithTLSState(ctx context.Context, state tls.ConnectionState) context.Context {
	return context.WithValue(ctx, tlsStateContextKey{}, state)
}

func (c *stdContext) TLSState() (tls.ConnectionState, bool) {
	if state, ok := c.r.Context().Value(tlsStateContextKey{}).(tls.ConnectionState); ok {
		return state, true
	}
	if c.r.TLS == nil {
		return tls.ConnectionState{}, false
	}
	return *c.r.TLS, true
}

func (c *stdContext) Locals(key string, val ...any) any {
	if len(val) > 0 {
		if c.locals == nil {
			c.locals = make(map[string]any)
		}
		c.locals[key] = val[0]
		return val[0]
	}
	if c.locals == nil {
		return nil
	}
	return c.locals[key]
}

func (c *stdContext) Status(code int) Context {
	c.status = code
	return c
}

func (c *stdContext) StatusCode() int {
	if c.status == 0 && c.responded {
		return http.StatusOK
	}
	return c.status
}

func (c *stdContext) SetHeader(key, value string) {
	c.w.Header().Set(key, value)
}

func (c *stdContext) Send(b []byte) error {
	if c.status == 0 {
		c.status = http.StatusOK
	}
	c.responded = true
	c.w.WriteHeader(c.status)
	_, err := c.w.Write(b)
	return err
}

func (c *stdContext) SendString(s string) error {
	return c.Send([]byte(s))
}

func (c *stdContext) SendStatus(code int) error {
	c.status = code
	c.responded = true
	c.w.WriteHeader(code)
	return nil
}

type stdStreamWriter struct {
	w       http.ResponseWriter
	flusher http.Flusher
}

func (s *stdStreamWriter) Write(p []byte) (int, error) { return s.w.Write(p) }
func (s *stdStreamWriter) Flush() error {
	if s.flusher != nil {
		s.flusher.Flush()
	}
	return nil
}

func (c *stdContext) Stream(fn func(StreamWriter) error) error {
	if c.status == 0 {
		c.status = http.StatusOK
	}
	c.responded = true
	c.w.WriteHeader(c.status)
	flusher, _ := c.w.(http.Flusher)
	return fn(&stdStreamWriter{w: c.w, flusher: flusher})
}

func (c *stdContext) Hijack(fn func(net.Conn, *bufio.ReadWriter) error) error {
	hj, ok := c.w.(http.Hijacker)
	if !ok {
		return errors.New("httpx: hijack unsupported")
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		return err
	}
	c.responded = true
	return fn(conn, rw)
}
