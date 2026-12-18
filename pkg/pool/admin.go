package pool

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/oarkflow/broker/pkg/httpx"
)

type AdminServer struct {
	Pool       *Pool
	Token      string
	AppFactory httpx.AppFactory
}

// App builds the pool admin application.
func (a AdminServer) App() httpx.App {
	factory := a.AppFactory
	if factory == nil {
		factory = httpx.NewStdApp
	}
	app := factory(httpx.ServerOptions{
		ReadHeaderTimeout:       5 * time.Second,
		NotFoundHandler:         func(c httpx.Context) error { return httpError(c, "404 page not found", http.StatusNotFound) },
		MethodNotAllowedHandler: func(c httpx.Context, _ []string) error { return method(c) },
	})
	app.Use(a.auth)
	app.Get("/healthz", func(c httpx.Context) error { return c.SendString("ok\n") })
	app.Get("/readyz", a.ready)
	app.Get("/stats", a.stats)
	app.Get("/metrics", a.prometheus)
	app.Post("/pause", a.pause)
	app.Post("/resume", a.resume)
	app.Post("/terminate", a.terminate)
	app.Get("/jobs", a.jobs)
	app.Get("/jobs/:id", a.job)
	app.Post("/jobs/:id/cancel", a.cancelJob)
	app.Get("/dlq", a.dlq)
	app.Post("/dlq/replay", a.replayDLQ)
	app.Post("/dlq/purge", a.purgeDLQ)
	return app
}

// ListenAndServe serves the admin application on addr in the background.
func (a AdminServer) ListenAndServe(addr string) httpx.App {
	app := a.App()
	go func() {
		if err := app.Listen(addr); err != nil {
			log.Printf("[pool] admin server stopped: %v", err)
		}
	}()
	return app
}

func (a AdminServer) Shutdown(ctx context.Context, app httpx.App) error {
	return app.Shutdown(ctx)
}

func (a AdminServer) auth(c httpx.Context) error {
	if a.Token != "" && subtle.ConstantTimeCompare([]byte(c.Header("Authorization")), []byte("Bearer "+a.Token)) != 1 {
		return httpError(c, "unauthorized", http.StatusUnauthorized)
	}
	return c.Next()
}

func (a AdminServer) ready(c httpx.Context) error {
	if a.Pool == nil || !(a.Pool.IsRunning() || a.Pool.IsPaused()) {
		return httpError(c, "not ready", http.StatusServiceUnavailable)
	}
	return c.SendString("ready\n")
}

func (a AdminServer) stats(c httpx.Context) error { return writeJSON(c, a.Pool.Stats()) }

func (a AdminServer) prometheus(c httpx.Context) error {
	c.SetHeader("Content-Type", "text/plain; version=0.0.4")
	return c.SendString(a.Pool.Prometheus())
}

func (a AdminServer) pause(c httpx.Context) error     { return writeErr(c, a.Pool.Pause()) }
func (a AdminServer) resume(c httpx.Context) error    { return writeErr(c, a.Pool.Resume()) }
func (a AdminServer) terminate(c httpx.Context) error { return writeErr(c, a.Pool.Terminate()) }
func (a AdminServer) jobs(c httpx.Context) error      { return writeJSON(c, a.Pool.ActiveJobs()) }

func (a AdminServer) job(c httpx.Context) error {
	info, ok := a.Pool.InspectJob(c.Param("id"))
	if !ok {
		return httpError(c, "404 page not found", http.StatusNotFound)
	}
	return writeJSON(c, info)
}

func (a AdminServer) cancelJob(c httpx.Context) error {
	return writeJSON(c, map[string]any{"cancelled": a.Pool.CancelJob(c.Param("id"))})
}

func (a AdminServer) dlq(c httpx.Context) error { return writeJSON(c, a.Pool.DeadLetters()) }

func (a AdminServer) replayDLQ(c httpx.Context) error {
	n, err := a.Pool.ReplayDeadLetters()
	if err != nil {
		return writeJSON(c, map[string]any{"replayed": n, "error": err.Error()})
	}
	return writeJSON(c, map[string]any{"replayed": n})
}

func (a AdminServer) purgeDLQ(c httpx.Context) error {
	return writeJSON(c, map[string]any{"purged": a.Pool.PurgeDeadLetters()})
}

func writeJSON(c httpx.Context, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return httpError(c, err.Error(), http.StatusInternalServerError)
	}
	c.SetHeader("Content-Type", "application/json")
	return c.Send(append(b, '\n'))
}

func writeErr(c httpx.Context, err error) error {
	if err != nil {
		return httpError(c, err.Error(), http.StatusConflict)
	}
	return writeJSON(c, map[string]bool{"ok": true})
}

func method(c httpx.Context) error { return httpError(c, "method not allowed", http.StatusMethodNotAllowed) }

func httpError(c httpx.Context, msg string, status int) error {
	c.SetHeader("Content-Type", "text/plain; charset=utf-8")
	c.SetHeader("X-Content-Type-Options", "nosniff")
	return c.Status(status).SendString(msg + "\n")
}
