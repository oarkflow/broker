package broker

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"
)

const wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

const (
	wsOpContinuation = 0x0
	wsOpText         = 0x1
	wsOpBinary       = 0x2
	wsOpClose        = 0x8
	wsOpPing         = 0x9
	wsOpPong         = 0xA

	wsCloseNormal    = 1000
	wsCloseGoingAway = 1001
	wsCloseTooBig    = 1009
)

// RFC6455Config configures the real WebSocket data-plane listener. It is
// deliberately separate from SSEConfig.
type RFC6455Config struct {
	Path string
	// OriginPatterns lists host patterns (path.Match syntax, e.g.
	// "*.example.com") whose browser Origin may connect. Same-host origins and
	// requests without an Origin header are always accepted.
	OriginPatterns []string
	MaxConnections int
	MaxMessageSize int64
	ACL            *ACL
	InsecureDev    bool
	ReadTimeout    time.Duration
	WriteTimeout   time.Duration
	AppFactory     HTTPAppFactory
}

type wsConn struct {
	conn    net.Conn
	rw      *bufio.ReadWriter
	writeMu sync.Mutex
	maxMsg  int64
}

func (c *wsConn) SetReadDeadline(t time.Time) error  { return c.conn.SetReadDeadline(t) }
func (c *wsConn) SetWriteDeadline(t time.Time) error { return c.conn.SetWriteDeadline(t) }

func (c *wsConn) ReadMessage() (byte, []byte, error) {
	var msgOpcode byte
	var payload []byte
	for {
		var hdr [2]byte
		if _, err := io.ReadFull(c.rw, hdr[:]); err != nil {
			return 0, nil, err
		}
		fin := hdr[0]&0x80 != 0
		op := hdr[0] & 0x0F
		masked := hdr[1]&0x80 != 0
		length := int64(hdr[1] & 0x7F)
		switch length {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(c.rw, ext[:]); err != nil {
				return 0, nil, err
			}
			length = int64(binary.BigEndian.Uint16(ext[:]))
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(c.rw, ext[:]); err != nil {
				return 0, nil, err
			}
			u := binary.BigEndian.Uint64(ext[:])
			if u > uint64(1<<62) {
				return 0, nil, errors.New("websocket frame too large")
			}
			length = int64(u)
		}
		if c.maxMsg > 0 && int64(len(payload))+length > c.maxMsg {
			_ = c.CloseWithStatus(wsCloseTooBig, "message too big")
			return 0, nil, errors.New("websocket message exceeds max size")
		}
		var mask [4]byte
		if masked {
			if _, err := io.ReadFull(c.rw, mask[:]); err != nil {
				return 0, nil, err
			}
		}
		chunk := make([]byte, length)
		if _, err := io.ReadFull(c.rw, chunk); err != nil {
			return 0, nil, err
		}
		if masked {
			for i := range chunk {
				chunk[i] ^= mask[i%4]
			}
		}
		switch op {
		case wsOpClose:
			_ = c.CloseWithStatus(wsCloseNormal, "")
			return 0, nil, io.EOF
		case wsOpPing:
			_ = c.writeFrame(wsOpPong, chunk)
			continue
		case wsOpPong:
			continue
		case wsOpContinuation:
			if msgOpcode == 0 {
				return 0, nil, errors.New("unexpected continuation frame")
			}
			payload = append(payload, chunk...)
		default:
			if msgOpcode != 0 {
				return 0, nil, errors.New("unexpected non-continuation frame")
			}
			msgOpcode = op
			payload = chunk
		}
		if fin {
			return msgOpcode, payload, nil
		}
	}
}

func (c *wsConn) WriteMessage(op byte, data []byte) error {
	return c.writeFrame(op, data)
}

func (c *wsConn) writeFrame(op byte, data []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	var hdr [10]byte
	hdr[0] = 0x80 | op
	n := len(data)
	hlen := 2
	switch {
	case n < 126:
		hdr[1] = byte(n)
	case n <= 65535:
		hdr[1] = 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
		hlen = 4
	default:
		hdr[1] = 127
		binary.BigEndian.PutUint64(hdr[2:10], uint64(n))
		hlen = 10
	}
	if _, err := c.rw.Write(hdr[:hlen]); err != nil {
		return err
	}
	if n > 0 {
		if _, err := c.rw.Write(data); err != nil {
			return err
		}
	}
	return c.rw.Flush()
}

func (c *wsConn) CloseWithStatus(code uint16, reason string) error {
	var buf [2]byte
	binary.BigEndian.PutUint16(buf[:], code)
	payload := append(buf[:], reason...)
	_ = c.writeFrame(wsOpClose, payload)
	return c.conn.Close()
}

type RFC6455Server struct {
	broker  *Broker
	cfg     RFC6455Config
	mu      sync.Mutex
	conns   map[*wsConn]struct{}
	pending int
	actions map[string]webSocketAction
}

type webSocketAction struct {
	permission string
	handle     func(context.Context, json.RawMessage) (any, error)
}

func NewRFC6455Server(b *Broker, cfg RFC6455Config) *RFC6455Server {
	if cfg.Path == "" {
		cfg.Path = "/ws"
	}
	if cfg.MaxConnections <= 0 {
		cfg.MaxConnections = 1000
	}
	if cfg.MaxMessageSize <= 0 {
		cfg.MaxMessageSize = 4 << 20
	}
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = 30 * time.Second
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 10 * time.Second
	}
	s := &RFC6455Server{broker: b, cfg: cfg, conns: make(map[*wsConn]struct{})}
	s.actions = s.actionRoutes()
	return s
}

type webSocketRequest struct {
	ID     string          `json:"id,omitempty"`
	Action string          `json:"action"`
	Body   json.RawMessage `json:"body,omitempty"`
}

type webSocketResponse struct {
	ID    string `json:"id,omitempty"`
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
	Data  any    `json:"data,omitempty"`
}

// App returns the interchangeable WebSocket HTTPApp, serving cfg.Path.
func (s *RFC6455Server) App() HTTPApp {
	app := NewHTTPApp(HTTPServerOptions{ReadHeaderTimeout: 5 * time.Second, AppFactory: s.cfg.AppFactory})
	s.Register(app)
	return app
}

// Register mounts the WebSocket endpoint on app at cfg.Path.
func (s *RFC6455Server) Register(app HTTPApp) {
	app.Get(s.cfg.Path, s.admit, s.upgrade())
}

const (
	webSocketPrincipalLocal = "broker.ws.principal"
	webSocketPendingLocal   = "broker.ws.pending"
)

func (s *RFC6455Server) admit(c HTTPContext) error {
	if !s.cfg.InsecureDev && s.cfg.ACL == nil {
		return httpError(c, "authentication is not configured", http.StatusServiceUnavailable)
	}
	principal, ok := AdminPrincipal{Name: "development", Permissions: []string{PermissionAdminAll}}, s.cfg.InsecureDev
	if !ok {
		principal, ok = authenticateAdminCredential(s.cfg.ACL, bearerToken(c), verifiedPeerCertificate(c))
	}
	if !ok {
		return httpError(c, "unauthorized", http.StatusUnauthorized)
	}
	release := func() {}
	if s.cfg.ACL != nil {
		var err error
		release, err = s.cfg.ACL.AdmitConnection(principal)
		if err != nil {
			return httpError(c, err.Error(), http.StatusTooManyRequests)
		}
	}
	defer release()
	s.mu.Lock()
	if len(s.conns)+s.pending >= s.cfg.MaxConnections {
		s.mu.Unlock()
		return httpError(c, "too many connections", http.StatusServiceUnavailable)
	}
	s.pending++
	s.mu.Unlock()
	tracked := false
	c.Locals(webSocketPendingLocal, &tracked)
	defer func() {
		if !tracked {
			s.mu.Lock()
			s.pending--
			s.mu.Unlock()
		}
	}()
	c.Locals(webSocketPrincipalLocal, principal)
	return c.Next()
}

func (s *RFC6455Server) upgrade() HTTPHandler {
	return func(c HTTPContext) error {
		principal, _ := c.Locals(webSocketPrincipalLocal).(AdminPrincipal)
		tracked, _ := c.Locals(webSocketPendingLocal).(*bool)

		if !s.checkOrigin(c) {
			return httpError(c, "origin not allowed", http.StatusForbidden)
		}
		if !headerContainsToken(c.RequestHeaders(), "Connection", "upgrade") || !strings.EqualFold(c.Header("Upgrade"), "websocket") {
			return httpError(c, "upgrade required", http.StatusUpgradeRequired)
		}
		key := strings.TrimSpace(c.Header("Sec-WebSocket-Key"))
		if key == "" || c.Header("Sec-WebSocket-Version") != "13" {
			return httpError(c, "invalid websocket handshake", http.StatusBadRequest)
		}
		parent := context.WithoutCancel(c.Context())
		return c.Hijack(func(netConn net.Conn, rw *bufio.ReadWriter) error {
			sum := sha1.Sum([]byte(key + wsGUID))
			accept := base64.StdEncoding.EncodeToString(sum[:])
			resp := fmt.Sprintf("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", accept)
			if _, err := rw.WriteString(resp); err != nil {
				_ = netConn.Close()
				return err
			}
			if err := rw.Flush(); err != nil {
				_ = netConn.Close()
				return err
			}
			conn := &wsConn{conn: netConn, rw: rw, maxMsg: s.cfg.MaxMessageSize}
			s.track(conn, tracked)
			defer s.untrack(conn)
			s.serve(parent, conn, principal)
			return nil
		})
	}
}

func headerContainsToken(h map[string][]string, key, token string) bool {
	for k, vals := range h {
		if !strings.EqualFold(k, key) {
			continue
		}
		for _, v := range vals {
			for _, part := range strings.Split(v, ",") {
				if strings.EqualFold(strings.TrimSpace(part), token) {
					return true
				}
			}
		}
	}
	return false
}

func (s *RFC6455Server) checkOrigin(c HTTPContext) bool {
	origin := c.Header("Origin")
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return false
	}
	if strings.EqualFold(u.Host, c.Host()) || strings.EqualFold(u.Host, c.Header("Host")) {
		return true
	}
	for _, pattern := range s.cfg.OriginPatterns {
		if ok, _ := path.Match(strings.ToLower(pattern), strings.ToLower(u.Host)); ok {
			return true
		}
	}
	return false
}

func (s *RFC6455Server) track(conn *wsConn, pending *bool) {
	s.mu.Lock()
	if pending != nil && !*pending {
		*pending = true
		s.pending--
	}
	s.conns[conn] = struct{}{}
	s.mu.Unlock()
}

func (s *RFC6455Server) untrack(conn *wsConn) {
	s.mu.Lock()
	delete(s.conns, conn)
	s.mu.Unlock()
	_ = conn.CloseWithStatus(wsCloseNormal, "")
}

func (s *RFC6455Server) serve(parent context.Context, conn *wsConn, principal AdminPrincipal) {
	ctx := context.WithValue(parent, adminPrincipalKey{}, principal)
	for {
		_ = conn.SetReadDeadline(time.Now().Add(s.cfg.ReadTimeout))
		opcode, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		if opcode != wsOpText {
			if s.write(conn, webSocketResponse{OK: false, Error: "binary WebSocket messages are not supported"}) != nil {
				return
			}
			continue
		}
		var req webSocketRequest
		if err := json.Unmarshal(data, &req); err != nil {
			if s.write(conn, webSocketResponse{OK: false, Error: "invalid JSON request"}) != nil {
				return
			}
			continue
		}
		if s.cfg.ACL != nil {
			if err := s.cfg.ACL.AdmitRate(principal); err != nil {
				if s.write(conn, webSocketResponse{ID: req.ID, OK: false, Error: err.Error()}) != nil {
					return
				}
				continue
			}
		}
		if err := s.write(conn, s.dispatch(ctx, principal, req)); err != nil {
			return
		}
	}
}

func (s *RFC6455Server) write(conn *wsConn, response webSocketResponse) error {
	data, err := json.Marshal(response)
	if err != nil {
		return err
	}
	_ = conn.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout))
	return conn.WriteMessage(wsOpText, data)
}

func (s *RFC6455Server) actionRoutes() map[string]webSocketAction {
	b := s.broker
	return map[string]webSocketAction{
		"publish": {PermissionPublish, func(ctx context.Context, body json.RawMessage) (any, error) {
			var in struct {
				Topic    string            `json:"topic"`
				Queue    string            `json:"queue,omitempty"`
				Stream   string            `json:"stream,omitempty"`
				TenantID string            `json:"tenant_id,omitempty"`
				Payload  json.RawMessage   `json:"payload"`
				Headers  map[string]string `json:"headers,omitempty"`
			}
			if err := json.Unmarshal(body, &in); err != nil {
				return nil, err
			}
			return b.Publisher().Publish(ctx, in.Topic, in.Payload, WithQueue(in.Queue), WithStream(in.Stream), WithTenantID(in.TenantID), WithHeaders(in.Headers))
		}},
		"poll": {PermissionConsumerPoll, func(ctx context.Context, body json.RawMessage) (any, error) {
			var in LeaseRequest
			if err := json.Unmarshal(body, &in); err != nil {
				return nil, err
			}
			tenant, err := resolveTenant(ctx, in.TenantID)
			if err != nil {
				return nil, err
			}
			in.TenantID = tenant
			return b.Store().Lease(ctx, in)
		}},
		"ack": {PermissionMessageAck, func(ctx context.Context, body json.RawMessage) (any, error) {
			var in AckRequest
			if err := json.Unmarshal(body, &in); err != nil {
				return nil, err
			}
			return nil, b.Store().Ack(ctx, in)
		}},
		"nack": {PermissionMessageNack, func(ctx context.Context, body json.RawMessage) (any, error) {
			var in NackRequest
			if err := json.Unmarshal(body, &in); err != nil {
				return nil, err
			}
			return nil, b.Store().Nack(ctx, in)
		}},
		"read_stream": {PermissionStreamRead, func(ctx context.Context, body json.RawMessage) (any, error) {
			var in StreamReadRequest
			if err := json.Unmarshal(body, &in); err != nil {
				return nil, err
			}
			return b.ReadStream(ctx, in)
		}},
		"commit_offset": {PermissionStreamCommit, func(ctx context.Context, body json.RawMessage) (any, error) {
			var in OffsetCommit
			if err := json.Unmarshal(body, &in); err != nil {
				return nil, err
			}
			return nil, b.CommitOffset(ctx, in)
		}},
		"stats": {PermissionBrokerRead, func(ctx context.Context, _ json.RawMessage) (any, error) {
			return b.Store().Stats(ctx)
		}},
		"health": {PermissionBrokerRead, func(context.Context, json.RawMessage) (any, error) {
			return b.Health(), nil
		}},
	}
}

func (s *RFC6455Server) dispatch(ctx context.Context, principal AdminPrincipal, req webSocketRequest) webSocketResponse {
	action, ok := s.actions[req.Action]
	if !ok {
		return webSocketResponse{ID: req.ID, OK: false, Error: "unknown action"}
	}
	if !s.cfg.InsecureDev && !s.cfg.ACL.Authorize(principal, action.permission) {
		return webSocketResponse{ID: req.ID, OK: false, Error: "forbidden"}
	}
	data, err := action.handle(ctx, req.Body)
	if err != nil {
		return webSocketResponse{ID: req.ID, OK: false, Error: err.Error()}
	}
	return webSocketResponse{ID: req.ID, OK: true, Data: data}
}

func (s *RFC6455Server) Stop() {
	s.mu.Lock()
	connections := make([]*wsConn, 0, len(s.conns))
	for conn := range s.conns {
		connections = append(connections, conn)
	}
	s.mu.Unlock()
	for _, conn := range connections {
		_ = conn.CloseWithStatus(wsCloseGoingAway, "server shutting down")
	}
}

func (s *RFC6455Server) ConnectionCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}
