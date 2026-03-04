package okapiws

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// WSMessage represents a WebSocket message with metadata.
type WSMessage struct {
	Type  int    `json:"type"`            // Message type (Text, Binary, etc.)
	Data  []byte `json:"data"`            // Raw message data
	Event string `json:"event,omitempty"` // Optional event name
	Error error  `json:"-"`
}

// wsOutgoing is an internal type for the send channel.
type wsOutgoing struct {
	messageType int
	data        []byte
}

// WSConfig holds WebSocket configuration.
type WSConfig struct {
	ReadBufferSize    int           // Default: 1024
	WriteBufferSize   int           // Default: 1024
	HandshakeTimeout  time.Duration // Default: 10s
	CheckOrigin       func(r *http.Request) bool
	Subprotocols      []string
	EnableCompression bool
	PingInterval      time.Duration // Default: 54s (for 60s timeout)
	PongWait          time.Duration // Default: 60s
	WriteWait         time.Duration // Default: 10s
	MaxMessageSize    int64         // Default: 512KB
}

// DefaultWSConfig returns sensible defaults.
func DefaultWSConfig() *WSConfig {
	return &WSConfig{
		ReadBufferSize:    1024,
		WriteBufferSize:   1024,
		HandshakeTimeout:  10 * time.Second,
		CheckOrigin:       func(r *http.Request) bool { return true },
		EnableCompression: false,
		PingInterval:      54 * time.Second,
		PongWait:          60 * time.Second,
		WriteWait:         10 * time.Second,
		MaxMessageSize:    512 * 1024, // 512KB
	}
}

// WSConnection wraps a WebSocket connection with helper methods.
type WSConnection struct {
	conn      *websocket.Conn
	config    *WSConfig
	send      chan wsOutgoing
	done      chan struct{}
	closeOnce sync.Once
	mu        sync.RWMutex
	closed    bool
	onMessage func(*WSMessage)
	onError   func(error)
	onClose   func()
	ctx       context.Context
	cancel    context.CancelFunc
}

// WSUpgrader handles WebSocket upgrade with configuration.
type WSUpgrader struct {
	upgrader *websocket.Upgrader
	config   *WSConfig
}

// NewWSUpgrader creates a new WebSocket upgrader.
func NewWSUpgrader(config *WSConfig) *WSUpgrader {
	if config == nil {
		config = DefaultWSConfig()
	}

	return &WSUpgrader{
		upgrader: &websocket.Upgrader{
			ReadBufferSize:    config.ReadBufferSize,
			WriteBufferSize:   config.WriteBufferSize,
			HandshakeTimeout:  config.HandshakeTimeout,
			CheckOrigin:       config.CheckOrigin,
			Subprotocols:      config.Subprotocols,
			EnableCompression: config.EnableCompression,
		},
		config: config,
	}
}

// Upgrade upgrades an HTTP connection to WebSocket.
func (u *WSUpgrader) Upgrade(w http.ResponseWriter, r *http.Request, responseHeader http.Header) (*WSConnection, error) {
	conn, err := u.upgrader.Upgrade(w, r, responseHeader)
	if err != nil {
		return nil, fmt.Errorf("websocket upgrade failed: %w", err)
	}

	ctx, cancel := context.WithCancel(r.Context())

	wsConn := &WSConnection{
		conn:   conn,
		config: u.config,
		send:   make(chan wsOutgoing, 256),
		done:   make(chan struct{}),
		ctx:    ctx,
		cancel: cancel,
	}

	// Set connection limits
	err = conn.SetReadDeadline(time.Now().Add(u.config.PongWait))
	if err != nil {
		return nil, err
	}
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(u.config.PongWait))
	})
	conn.SetReadLimit(u.config.MaxMessageSize)

	return wsConn, nil
}

// Start begins reading and writing goroutines.
func (ws *WSConnection) Start() {
	go ws.readPump()
	go ws.writePump()
}

// OnMessage sets the message handler.
func (ws *WSConnection) OnMessage(handler func(*WSMessage)) {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	ws.onMessage = handler
}

// OnError sets the error handler.
func (ws *WSConnection) OnError(handler func(error)) {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	ws.onError = handler
}

// OnClose sets the close handler.
func (ws *WSConnection) OnClose(handler func()) {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	ws.onClose = handler
}

// sendMessage is the internal send implementation.
func (ws *WSConnection) sendMessage(messageType int, data []byte) error {
	ws.mu.RLock()
	defer ws.mu.RUnlock()

	if ws.closed {
		return fmt.Errorf("connection is closed")
	}

	select {
	case ws.send <- wsOutgoing{messageType: messageType, data: data}:
		return nil
	case <-ws.ctx.Done():
		return fmt.Errorf("connection context cancelled")
	default:
		return fmt.Errorf("send buffer full")
	}
}

// Send sends a text message to the WebSocket (non-blocking).
func (ws *WSConnection) Send(data []byte) error {
	return ws.sendMessage(websocket.TextMessage, data)
}

// SendBinary sends a binary message to the WebSocket (non-blocking).
func (ws *WSConnection) SendBinary(data []byte) error {
	return ws.sendMessage(websocket.BinaryMessage, data)
}

// SendText sends a text message.
func (ws *WSConnection) SendText(text string) error {
	return ws.Send([]byte(text))
}

// SendJSON sends a JSON-encoded message.
func (ws *WSConnection) SendJSON(v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("failed to marshal JSON: %w", err)
	}
	return ws.Send(data)
}

// SendEvent sends a message with an event type (custom protocol).
func (ws *WSConnection) SendEvent(event string, data any) error {
	msg := map[string]any{
		"event": event,
		"data":  data,
	}
	return ws.SendJSON(msg)
}

// Close gracefully closes the WebSocket connection.
func (ws *WSConnection) Close() error {
	var err error
	ws.closeOnce.Do(func() {
		ws.mu.Lock()
		ws.closed = true
		ws.mu.Unlock()

		ws.cancel()
		close(ws.done)

		// Send close message
		err = ws.conn.SetWriteDeadline(time.Now().Add(ws.config.WriteWait))
		if err != nil {
			return
		}
		err = ws.conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
		if err != nil {
			return
		}

		err = ws.conn.Close()

		// Call close handler
		ws.mu.RLock()
		if ws.onClose != nil {
			ws.onClose()
		}
		ws.mu.RUnlock()
	})
	return err
}

// IsClosed returns whether the connection is closed.
func (ws *WSConnection) IsClosed() bool {
	ws.mu.RLock()
	defer ws.mu.RUnlock()
	return ws.closed
}

// Context returns the connection context.
func (ws *WSConnection) Context() context.Context {
	return ws.ctx
}

// readPump handles incoming messages.
func (ws *WSConnection) readPump() {
	defer func(ws *WSConnection) {
		if err := ws.Close(); err != nil {
			ws.handleError(fmt.Errorf("failed to close websocket connection: %w", err))
		}
	}(ws)

	for {
		messageType, message, err := ws.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				ws.handleError(fmt.Errorf("unexpected close: %w", err))
			}
			return
		}

		msg := &WSMessage{
			Type: messageType,
			Data: message,
		}

		// Try to parse as JSON event
		var eventMsg map[string]any
		if err := json.Unmarshal(message, &eventMsg); err == nil {
			if event, ok := eventMsg["event"].(string); ok {
				msg.Event = event
			}
		}

		ws.mu.RLock()
		handler := ws.onMessage
		ws.mu.RUnlock()

		if handler != nil {
			handler(msg)
		}
	}
}

// writePump handles outgoing messages with ping/pong.
func (ws *WSConnection) writePump() {
	ticker := time.NewTicker(ws.config.PingInterval)
	defer func() {
		ticker.Stop()
		err := ws.Close()
		if err != nil {
			return
		}
	}()

	for {
		select {
		case msg, ok := <-ws.send:
			err := ws.conn.SetWriteDeadline(time.Now().Add(ws.config.WriteWait))
			if err != nil {
				return
			}
			if !ok {
				err = ws.conn.WriteMessage(websocket.CloseMessage, []byte{})
				if err != nil {
					return
				}
				return
			}

			if err = ws.conn.WriteMessage(msg.messageType, msg.data); err != nil {
				ws.handleError(err)
				return
			}

		case <-ticker.C:
			err := ws.conn.SetWriteDeadline(time.Now().Add(ws.config.WriteWait))
			if err != nil {
				return
			}
			if err = ws.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}

		case <-ws.done:
			return
		}
	}
}

// handleError calls the error handler if set.
func (ws *WSConnection) handleError(err error) {
	ws.mu.RLock()
	handler := ws.onError
	ws.mu.RUnlock()

	if handler != nil {
		handler(err)
	}
}

// Default upgrades the HTTP connection to a WebSocket connection with default settings.
//
// It returns the established WebSocket connection or an error if the upgrade fails.
func Default(w http.ResponseWriter, r *http.Request, responseHeader http.Header) (*WSConnection, error) {
	upgrader := NewWSUpgrader(nil)
	return upgrader.Upgrade(w, r, responseHeader)
}
