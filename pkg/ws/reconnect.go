package ws

import (
	"context"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// ReconnectConfig holds exponential backoff parameters.
type ReconnectConfig struct {
	BaseDelayMs int
	MaxDelayMs  int
	Jitter      float64 // 0.0-1.0
	PingInterval time.Duration
	ReadBufSize  int
	WriteBufSize int
}

// ManagedConn wraps a gorilla websocket connection with automatic reconnect,
// keepalive pings, and lifecycle management.
type ManagedConn struct {
	url    string
	cfg    ReconnectConfig
	header http.Header

	mu   sync.Mutex
	conn *websocket.Conn

	onConnect    func(c *websocket.Conn) error // called after each (re)connect
	onMessage    func(msgType int, data []byte) // called on every message
	onDisconnect func(err error)

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
}

// NewManagedConn creates a new managed websocket connection.
func NewManagedConn(url string, cfg ReconnectConfig, header http.Header) *ManagedConn {
	if cfg.ReadBufSize == 0 {
		cfg.ReadBufSize = 4096
	}
	if cfg.WriteBufSize == 0 {
		cfg.WriteBufSize = 4096
	}
	if cfg.PingInterval == 0 {
		cfg.PingInterval = 20 * time.Second
	}
	return &ManagedConn{
		url:    url,
		cfg:    cfg,
		header: header,
		done:   make(chan struct{}),
	}
}

// OnConnect sets the callback invoked after each successful connection.
// Use this to send subscribe messages.
func (mc *ManagedConn) OnConnect(fn func(c *websocket.Conn) error) {
	mc.onConnect = fn
}

// OnMessage sets the callback invoked for every received message.
func (mc *ManagedConn) OnMessage(fn func(msgType int, data []byte)) {
	mc.onMessage = fn
}

// OnDisconnect sets the callback invoked when the connection drops.
func (mc *ManagedConn) OnDisconnect(fn func(err error)) {
	mc.onDisconnect = fn
}

// Start begins the connect-read loop in a goroutine. It blocks until ctx is cancelled.
func (mc *ManagedConn) Start(ctx context.Context) {
	mc.ctx, mc.cancel = context.WithCancel(ctx)
	go mc.loop()
}

// Stop gracefully shuts down the managed connection.
func (mc *ManagedConn) Stop() {
	mc.cancel()
	<-mc.done
}

// WriteJSON sends a JSON message through the current connection under lock.
func (mc *ManagedConn) WriteJSON(v interface{}) error {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	if mc.conn == nil {
		return fmt.Errorf("ws: connection not established")
	}
	return mc.conn.WriteJSON(v)
}

func (mc *ManagedConn) loop() {
	defer close(mc.done)
	attempt := 0

	for {
		select {
		case <-mc.ctx.Done():
			mc.closeConn()
			return
		default:
		}

		err := mc.connect()
		if err != nil {
			attempt++
			delay := mc.backoff(attempt)
			log.Printf("[WS] connect %s failed (attempt %d): %v, retry in %v", mc.url, attempt, err, delay)
			select {
			case <-time.After(delay):
				continue
			case <-mc.ctx.Done():
				return
			}
		}

		attempt = 0
		mc.readPump()
		// readPump exited → connection lost, loop back to reconnect
	}
}

func (mc *ManagedConn) connect() error {
	dialer := websocket.Dialer{
		ReadBufferSize:  mc.cfg.ReadBufSize,
		WriteBufferSize: mc.cfg.WriteBufSize,
		HandshakeTimeout: 10 * time.Second,
	}

	conn, _, err := dialer.DialContext(mc.ctx, mc.url, mc.header)
	if err != nil {
		return err
	}

	mc.mu.Lock()
	mc.conn = conn
	mc.mu.Unlock()

	// Set pong handler for keepalive
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(mc.cfg.PingInterval * 2))
	})

	if mc.onConnect != nil {
		if err := mc.onConnect(conn); err != nil {
			conn.Close()
			return fmt.Errorf("onConnect callback: %w", err)
		}
	}

	log.Printf("[WS] connected to %s", mc.url)
	return nil
}

func (mc *ManagedConn) readPump() {
	// Start ping ticker
	pingTicker := time.NewTicker(mc.cfg.PingInterval)
	defer pingTicker.Stop()

	// Ping goroutine
	pingDone := make(chan struct{})
	go func() {
		defer close(pingDone)
		for {
			select {
			case <-pingTicker.C:
				mc.mu.Lock()
				if mc.conn != nil {
					if err := mc.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
						mc.mu.Unlock()
						return
					}
				}
				mc.mu.Unlock()
			case <-mc.ctx.Done():
				return
			}
		}
	}()

	for {
		mc.mu.Lock()
		c := mc.conn
		mc.mu.Unlock()

		if c == nil {
			break
		}

		_ = c.SetReadDeadline(time.Now().Add(mc.cfg.PingInterval * 3))
		msgType, data, err := c.ReadMessage()
		if err != nil {
			if mc.onDisconnect != nil {
				mc.onDisconnect(err)
			}
			log.Printf("[WS] read error on %s: %v", mc.url, err)
			break
		}

		if mc.onMessage != nil {
			mc.onMessage(msgType, data)
		}
	}

	<-pingDone
	mc.closeConn()
}

func (mc *ManagedConn) closeConn() {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	if mc.conn != nil {
		_ = mc.conn.WriteMessage(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
		)
		mc.conn.Close()
		mc.conn = nil
	}
}

func (mc *ManagedConn) backoff(attempt int) time.Duration {
	base := float64(mc.cfg.BaseDelayMs)
	max := float64(mc.cfg.MaxDelayMs)
	delay := base * math.Pow(2, float64(attempt-1))
	if delay > max {
		delay = max
	}
	// Apply jitter
	jitter := delay * mc.cfg.Jitter * (rand.Float64()*2 - 1) // ±jitter
	delay += jitter
	if delay < base {
		delay = base
	}
	return time.Duration(delay) * time.Millisecond
}
