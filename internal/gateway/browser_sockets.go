package gateway

import (
	"bufio"
	"net"
	"net/http"
	"strings"
	"sync"
)

// BrowserSockets tracks upgraded connections, which http.Server.Shutdown does
// not own. Close disconnects only this Gateway's sockets so clients can refetch
// from a healthy replica; it leaves regular HTTP requests to the HTTP drain.
type BrowserSockets struct {
	mu     sync.Mutex
	closed bool
	active map[*browserSocket]struct{}
}

func (s *BrowserSockets) Track(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			w = browserSocketWriter{ResponseWriter: w, sockets: s}
		}
		next.ServeHTTP(w, r)
	})
}

func (s *BrowserSockets) Close() {
	s.mu.Lock()
	s.closed = true
	active := s.active
	s.active = nil
	s.mu.Unlock()

	for conn := range active {
		_ = conn.Close()
	}
}

type browserSocketWriter struct {
	http.ResponseWriter
	sockets *BrowserSockets
}

func (w browserSocketWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w browserSocketWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	s := w.sockets
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, nil, net.ErrClosed
	}
	conn, buffer, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	tracked := &browserSocket{Conn: conn, sockets: s}
	if s.active == nil {
		s.active = make(map[*browserSocket]struct{})
	}
	s.active[tracked] = struct{}{}

	return tracked, buffer, nil
}

type browserSocket struct {
	net.Conn
	sockets *BrowserSockets
}

func (c *browserSocket) Close() error {
	err := c.Conn.Close()
	c.sockets.mu.Lock()
	delete(c.sockets.active, c)
	c.sockets.mu.Unlock()

	return err
}
