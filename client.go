package okapiws

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// WSClientConfig holds WebSocket client configuration.
type WSClientConfig struct {
	ReadBufferSize  int           // Default: 1024
	WriteBufferSize int           // Default: 1024
	PingInterval    time.Duration // Default: 54s
	PongWait        time.Duration // Default: 60s
	WriteWait       time.Duration // Default: 10s
	MaxMessageSize  int64         // Default: 512KB

	HandshakeTimeout  time.Duration // Default: 10s
	Headers           http.Header   // Custom headers for handshake
	TLSConfig         *tls.Config   // Custom TLS configuration
	Subprotocols      []string      // Requested subprotocols
	EnableCompression bool

	AutoReconnect    bool          // Default: false
	ReconnectInitial time.Duration // Default: 1s
	ReconnectMax     time.Duration // Default: 30s
	MaxRetries       int           // Default: 0 (unlimited when AutoReconnect is true)
}

// DefaultWSClient returns sensible defaults for a WebSocket client.
func DefaultWSClient() *WSClientConfig {
	return &WSClientConfig{
		ReadBufferSize:   1024,
		WriteBufferSize:  1024,
		PingInterval:     54 * time.Second,
		PongWait:         60 * time.Second,
		WriteWait:        10 * time.Second,
		MaxMessageSize:   512 * 1024, // 512KB
		HandshakeTimeout: 10 * time.Second,
		AutoReconnect:    false,
		ReconnectInitial: 1 * time.Second,
		ReconnectMax:     30 * time.Second,
		MaxRetries:       0,
	}
}

// WSClient is a WebSocket client with optional auto-reconnection.
type WSClient struct {
	url          string
	config       *WSClientConfig
	conn         *websocket.Conn
	dialer       *websocket.Dialer
	send         chan wsOutgoing
	done         chan struct{}
	closeOnce    sync.Once
	mu           sync.RWMutex
	closed       bool
	reconnecting bool
	onMessage    func(*WSMessage)
	onError      func(error)
	onClose      func()
	onConnect    func()
	ctx          context.Context
	cancel       context.CancelFunc
}

// WSClientOption configures a WSClient.
type WSClientOption func(*WSClient)

// WithConfig sets a custom configuration for the WebSocket client.
func WithConfig(config *WSClientConfig) WSClientOption {
	return func(c *WSClient) {
		c.config = config
	}
}

// WithConfig sets a custom configuration for the WebSocket client.
func (c *WSClient) WithConfig(config *WSClientConfig) *WSClient {
	c.config = config
	return c
}

// NewWSClient creates a new WebSocket client.
func NewWSClient(url string, opts ...WSClientOption) *WSClient {
	c := &WSClient{
		url:    url,
		config: DefaultWSClient(),
		send:   make(chan wsOutgoing, 256),
		done:   make(chan struct{}),
	}

	for _, opt := range opts {
		opt(c)
	}

	c.dialer = &websocket.Dialer{
		ReadBufferSize:    c.config.ReadBufferSize,
		WriteBufferSize:   c.config.WriteBufferSize,
		HandshakeTimeout:  c.config.HandshakeTimeout,
		Subprotocols:      c.config.Subprotocols,
		EnableCompression: c.config.EnableCompression,
		TLSClientConfig:   c.config.TLSConfig,
	}

	return c
}

// OnMessage sets the message handler.
func (c *WSClient) OnMessage(handler func(*WSMessage)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onMessage = handler
}

// OnError sets the error handler.
func (c *WSClient) OnError(handler func(error)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onError = handler
}

// OnClose sets the close handler.
func (c *WSClient) OnClose(handler func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onClose = handler
}

// OnConnect sets the connect handler, called on initial connect and each reconnect.
func (c *WSClient) OnConnect(handler func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onConnect = handler
}

// Connect dials the WebSocket server and starts the read/write pumps.
func (c *WSClient) Connect(ctx context.Context) error {
	c.ctx, c.cancel = context.WithCancel(ctx)

	if err := c.dial(); err != nil {
		return fmt.Errorf("websocket connect failed: %w", err)
	}

	c.mu.RLock()
	handler := c.onConnect
	c.mu.RUnlock()

	if handler != nil {
		handler()
	}

	go c.readPump()
	go c.writePump()

	return nil
}

// dial establishes the WebSocket connection.
func (c *WSClient) dial() error {
	conn, _, err := c.dialer.DialContext(c.ctx, c.url, c.config.Headers)
	if err != nil {
		return err
	}

	c.mu.Lock()
	c.conn = conn
	c.mu.Unlock()

	if err = conn.SetReadDeadline(time.Now().Add(c.config.PongWait)); err != nil {
		return err
	}
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(c.config.PongWait))
	})
	conn.SetReadLimit(c.config.MaxMessageSize)

	return nil
}

// reconnect attempts to re-establish the connection with exponential backoff.
func (c *WSClient) reconnect() {
	c.mu.Lock()
	c.reconnecting = true
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		c.reconnecting = false
		c.mu.Unlock()
	}()

	var attempt int
	for {
		select {
		case <-c.ctx.Done():
			return
		default:
		}

		// Exponential backoff with jitter
		backoff := c.config.ReconnectInitial * time.Duration(1<<uint(attempt))
		if backoff > c.config.ReconnectMax {
			backoff = c.config.ReconnectMax
		}
		if backoff > 0 {
			jitter := time.Duration(rand.Int63n(int64(backoff) / 10))
			time.Sleep(backoff + jitter)
		}

		if err := c.dial(); err != nil {
			attempt++
			c.handleError(fmt.Errorf("reconnect attempt %d failed: %w", attempt, err))

			if c.config.MaxRetries > 0 && attempt >= c.config.MaxRetries {
				c.handleError(fmt.Errorf("max reconnect retries (%d) exceeded", c.config.MaxRetries))
				_ = c.Close()
				return
			}
			continue
		}

		// Success — create fresh channels and restart pumps
		c.send = make(chan wsOutgoing, 256)
		c.done = make(chan struct{})

		c.mu.RLock()
		handler := c.onConnect
		c.mu.RUnlock()

		if handler != nil {
			handler()
		}

		go c.writePump()
		go c.readPump()
		return
	}
}

// readPump handles incoming messages.
func (c *WSClient) readPump() {
	defer func() {
		if c.config.AutoReconnect && !c.IsClosed() {
			close(c.done)
			c.reconnect()
			return
		}
		if err := c.Close(); err != nil {
			c.handleError(fmt.Errorf("failed to close websocket client: %w", err))
		}
	}()

	for {
		messageType, message, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				c.handleError(fmt.Errorf("unexpected close: %w", err))
			}
			return
		}

		msg := &WSMessage{
			Type: messageType,
			Data: message,
		}

		// Try to parse as JSON event
		var eventMsg map[string]any
		if err = json.Unmarshal(message, &eventMsg); err == nil {
			if event, ok := eventMsg["event"].(string); ok {
				msg.Event = event
			}
		}

		c.mu.RLock()
		handler := c.onMessage
		c.mu.RUnlock()

		if handler != nil {
			handler(msg)
		}
	}
}

// writePump handles outgoing messages with ping/pong.
func (c *WSClient) writePump() {
	ticker := time.NewTicker(c.config.PingInterval)
	defer func() {
		ticker.Stop()
		if err := c.Close(); err != nil {
			c.handleError(fmt.Errorf("failed to close websocket client: %w", err))
		}
	}()

	for {
		select {
		case msg, ok := <-c.send:
			if err := c.conn.SetWriteDeadline(time.Now().Add(c.config.WriteWait)); err != nil {
				return
			}
			if !ok {
				_ = c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.conn.WriteMessage(msg.messageType, msg.data); err != nil {
				c.handleError(err)
				return
			}

		case <-ticker.C:
			if err := c.conn.SetWriteDeadline(time.Now().Add(c.config.WriteWait)); err != nil {
				return
			}
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}

		case <-c.done:
			return
		}
	}
}

// sendMessage is the internal send implementation.
func (c *WSClient) sendMessage(messageType int, data []byte) error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.closed {
		return fmt.Errorf("client is closed")
	}
	if c.reconnecting {
		return fmt.Errorf("client is reconnecting")
	}

	select {
	case c.send <- wsOutgoing{messageType: messageType, data: data}:
		return nil
	case <-c.ctx.Done():
		return fmt.Errorf("client context cancelled")
	default:
		return fmt.Errorf("send buffer full")
	}
}

// Send sends a text message to the WebSocket (non-blocking).
func (c *WSClient) Send(data []byte) error {
	return c.sendMessage(websocket.TextMessage, data)
}

// SendBinary sends a binary message to the WebSocket (non-blocking).
func (c *WSClient) SendBinary(data []byte) error {
	return c.sendMessage(websocket.BinaryMessage, data)
}

// SendText sends a text message.
func (c *WSClient) SendText(text string) error {
	return c.Send([]byte(text))
}

// SendJSON sends a JSON-encoded message.
func (c *WSClient) SendJSON(v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("failed to marshal JSON: %w", err)
	}
	return c.Send(data)
}

// SendEvent sends a message with an event type (custom protocol).
func (c *WSClient) SendEvent(event string, data any) error {
	msg := map[string]any{
		"event": event,
		"data":  data,
	}
	return c.SendJSON(msg)
}

// Close gracefully closes the WebSocket client.
func (c *WSClient) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()

		c.cancel()

		select {
		case <-c.done:
		default:
			close(c.done)
		}

		c.mu.RLock()
		conn := c.conn
		c.mu.RUnlock()

		if conn != nil {
			_ = conn.SetWriteDeadline(time.Now().Add(c.config.WriteWait))
			_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
			err = conn.Close()
		}

		c.mu.RLock()
		handler := c.onClose
		c.mu.RUnlock()

		if handler != nil {
			handler()
		}
	})
	return err
}

// IsClosed returns whether the client is closed.
func (c *WSClient) IsClosed() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.closed
}

// Context returns the client's context.
func (c *WSClient) Context() context.Context {
	return c.ctx
}

// handleError calls the error handler if set.
func (c *WSClient) handleError(err error) {
	c.mu.RLock()
	handler := c.onError
	c.mu.RUnlock()

	if handler != nil {
		handler(err)
	}
}
