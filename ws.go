package hyperliquid

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

type wsChannel string

const (
	wsChannelSubscriptionResponse wsChannel = "subscriptionResponse"
	wsChannelPong                 wsChannel = "pong"
	wsChannelError                wsChannel = "error"
	wsChannelL2Book               wsChannel = "l2Book"
)

type wsMethod string

const (
	wsMethodSubscribe   wsMethod = "subscribe"
	wsMethodUnsubscribe wsMethod = "unsubscribe"
	wsMethodPing        wsMethod = "ping"
)

type wsSubMsgIn struct {
	Method       wsMethod `json:"method"`
	Subscription any      `json:"subscription"`
}

type wsPingMsg struct {
	Method wsMethod `json:"method"`
}

type wsSubMsgOut struct {
	Channel wsChannel       `json:"channel"`
	Data    json.RawMessage `json:"data"`
}

// Topic describes a typed WebSocket subscription and its decoded payload type D.
type Topic[D any] struct {
	channel wsChannel
	build   func(resolveCoin func(string) (string, error)) (identifier string, subscription any, err error)
}

// L2BookSubscription configures an l2Book WebSocket subscription.
// Coin accepts either a wire coin ("HYPE", "@107") or a spot pair name ("HYPE/USDC").
type L2BookSubscription struct {
	Coin     string `json:"coin"`
	NSigFigs *int   `json:"nSigFigs,omitempty"`
	Mantissa *int   `json:"mantissa,omitempty"`
	Fast     bool   `json:"fast,omitempty"`
}

// L2BookTopic constructs a typed Topic for L2 order book snapshots.
func L2BookTopic(sub L2BookSubscription) Topic[L2Book] {
	return Topic[L2Book]{
		channel: wsChannelL2Book,
		build: func(resolveCoin func(string) (string, error)) (string, any, error) {
			coin, err := resolveCoin(sub.Coin)
			if err != nil {
				return "", nil, err
			}
			resolved := sub
			resolved.Coin = coin
			identifier := "l2Book:" + strings.ToLower(coin)
			wireSub := struct {
				Type wsChannel `json:"type"`
				L2BookSubscription
			}{
				Type:               wsChannelL2Book,
				L2BookSubscription: resolved,
			}
			return identifier, wireSub, nil
		},
	}
}

// Subscribe registers a callback for the given topic on Info's shared WebSocket connection
// (initialized lazily) and returns a subscription ID for Unsubscribe.
func (i *Info) Subscribe[D any](ctx context.Context, topic Topic[D], callback func(D, error)) (uint32, error) {
	if topic.build == nil {
		return 0, errors.New("hyperliquid: invalid empty topic")
	}
	if callback == nil {
		return 0, errors.New("hyperliquid: callback is required")
	}

	identifier, wireSub, err := topic.build(i.resolveCoin)
	if err != nil {
		return 0, fmt.Errorf("build subscription: %w", err)
	}

	mgr, err := i.ensureWSManager(ctx)
	if err != nil {
		return 0, err
	}

	var zero D
	sub := &wsSubscriber{
		identifier: identifier,
		wireSub:    wireSub,
	}
	sub.deliver = func(raw json.RawMessage) {
		if sub.removed.Load() {
			return
		}
		var data D
		if err := json.Unmarshal(raw, &data); err != nil {
			callback(zero, fmt.Errorf("unmarshal ws data: %w", err))
			return
		}
		if sub.removed.Load() {
			return
		}
		callback(data, nil)
	}
	sub.deliverErr = func(err error) {
		if sub.removed.Load() {
			return
		}
		callback(zero, err)
	}

	return mgr.addSubscription(sub)
}

// Unsubscribe removes a subscription by ID; if it was the last subscriber for that topic,
// an unsubscribe message is sent over the WebSocket connection.
func (i *Info) Unsubscribe(subscriptionID uint32) error {
	i.wsMu.Lock()
	mgr := i.ws
	i.wsMu.Unlock()

	if mgr == nil {
		return ErrSubscriptionNotFound
	}
	return mgr.removeSubscription(subscriptionID)
}

func (i *Info) ensureWSManager(ctx context.Context) (*wsManager, error) {
	i.wsMu.Lock()
	defer i.wsMu.Unlock()

	if i.ws != nil && !i.ws.isClosed() {
		return i.ws, nil
	}

	mgr, err := newWSManager(ctx, i.wsURL, i.wsReconnect, i.wsPingInterval)
	if err != nil {
		return nil, err
	}
	i.ws = mgr
	return mgr, nil
}

type wsSubscriber struct {
	id         uint32
	identifier string
	wireSub    any

	removed    atomic.Bool
	deliver    func(raw json.RawMessage)
	deliverErr func(err error)
}

// wsManager multiplexes subscriptions over a single WebSocket connection with ping heartbeats
// and optional auto-reconnect, modeled after official hyperliquid-rust-sdk and hyperliquid-python-sdk.
type wsManager struct {
	url          string
	reconnect    bool
	pingInterval time.Duration

	writeMu sync.Mutex
	conn    *websocket.Conn

	subMu         sync.Mutex
	nextID        uint32
	subscriptions map[string][]*wsSubscriber
	subByID       map[uint32]*wsSubscriber

	stopOnce   sync.Once
	stopCtx    context.Context
	stopCancel context.CancelFunc
	closed     atomic.Bool
	wg         sync.WaitGroup
}

func newWSManager(
	ctx context.Context,
	url string,
	reconnect bool,
	pingInterval time.Duration,
) (*wsManager, error) {
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, url, nil)
	if err != nil {
		return nil, fmt.Errorf("websocket dial %s: %w", url, err)
	}

	stopCtx, stopCancel := context.WithCancel(context.Background())
	mgr := &wsManager{
		url:           url,
		reconnect:     reconnect,
		pingInterval:  pingInterval,
		conn:          conn,
		subscriptions: make(map[string][]*wsSubscriber),
		subByID:       make(map[uint32]*wsSubscriber),
		stopCtx:       stopCtx,
		stopCancel:    stopCancel,
	}

	mgr.wg.Add(2)
	go mgr.readLoop(conn)
	go mgr.pingLoop()

	return mgr, nil
}

func (m *wsManager) isClosed() bool {
	return m.closed.Load()
}

func (m *wsManager) close() {
	m.stopOnce.Do(func() {
		m.closed.Store(true)
		m.stopCancel()

		m.writeMu.Lock()
		if m.conn != nil {
			_ = m.conn.Close()
		}
		m.writeMu.Unlock()
	})

	m.wg.Wait()
	m.clearSubscribers(nil)
}

func (m *wsManager) addSubscription(sub *wsSubscriber) (uint32, error) {
	m.subMu.Lock()
	defer m.subMu.Unlock()

	if m.closed.Load() {
		return 0, errors.New("hyperliquid: websocket manager is closed")
	}

	existing := m.subscriptions[sub.identifier]
	if len(existing) == 0 {
		if err := m.writeJSON(wsSubMsgIn{
			Method:       wsMethodSubscribe,
			Subscription: sub.wireSub,
		}); err != nil {
			return 0, fmt.Errorf("send subscribe: %w", err)
		}
	}

	m.nextID++
	sub.id = m.nextID
	m.subscriptions[sub.identifier] = append(existing, sub)
	m.subByID[sub.id] = sub
	return sub.id, nil
}

func (m *wsManager) removeSubscription(id uint32) error {
	m.subMu.Lock()
	sub, ok := m.subByID[id]
	if !ok {
		m.subMu.Unlock()
		return ErrSubscriptionNotFound
	}
	sub.removed.Store(true)
	delete(m.subByID, id)

	list := m.subscriptions[sub.identifier]
	for idx, item := range list {
		if item.id == id {
			list = append(list[:idx], list[idx+1:]...)
			break
		}
	}

	sendUnsub := false
	if len(list) == 0 {
		delete(m.subscriptions, sub.identifier)
		sendUnsub = true
	} else {
		m.subscriptions[sub.identifier] = list
	}
	m.subMu.Unlock()

	if sendUnsub && !m.closed.Load() {
		if err := m.writeJSON(wsSubMsgIn{
			Method:       wsMethodUnsubscribe,
			Subscription: sub.wireSub,
		}); err != nil {
			return fmt.Errorf("send unsubscribe: %w", err)
		}
	}
	return nil
}

func (m *wsManager) writeJSON(v any) error {
	m.writeMu.Lock()
	defer m.writeMu.Unlock()

	if m.conn == nil {
		return errors.New("websocket not connected")
	}
	return m.conn.WriteJSON(v)
}

func (m *wsManager) pingLoop() {
	defer m.wg.Done()

	ticker := time.NewTicker(m.pingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-m.stopCtx.Done():
			return
		case <-ticker.C:
			_ = m.writeJSON(wsPingMsg{Method: wsMethodPing})
		}
	}
}

func (m *wsManager) readLoop(conn *websocket.Conn) {
	defer m.wg.Done()

	for {
		if m.closed.Load() {
			return
		}

		_, raw, err := conn.ReadMessage()
		if err != nil {
			if !m.handleDisconnect(&conn, fmt.Errorf("read ws message: %w", err)) {
				return
			}
			continue
		}

		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			// Ignore non-JSON frames such as "Websocket connection established."
			continue
		}

		m.dispatchMessage(trimmed)
	}
}

func (m *wsManager) handleDisconnect(conn **websocket.Conn, readErr error) bool {
	if m.closed.Load() {
		return false
	}

	if !m.reconnect {
		m.stopOnce.Do(func() {
			m.closed.Store(true)
			m.stopCancel()
		})
		m.writeMu.Lock()
		if *conn != nil {
			_ = (*conn).Close()
		}
		m.writeMu.Unlock()
		m.clearSubscribers(readErr)
		return false
	}

	// Reconnect loop with 1s pause (matching official Rust WsManager).
	for {
		select {
		case <-m.stopCtx.Done():
			return false
		case <-time.After(1 * time.Second):
		}

		newConn, _, err := websocket.DefaultDialer.DialContext(m.stopCtx, m.url, nil)
		if err != nil {
			continue
		}

		m.writeMu.Lock()
		if m.closed.Load() {
			m.writeMu.Unlock()
			_ = newConn.Close()
			return false
		}
		if m.conn != nil {
			_ = m.conn.Close()
		}
		m.conn = newConn
		*conn = newConn
		m.writeMu.Unlock()

		m.resubscribeAll()
		return true
	}
}

func (m *wsManager) resubscribeAll() {
	m.subMu.Lock()
	wireSubs := make([]any, 0, len(m.subscriptions))
	for _, list := range m.subscriptions {
		if len(list) > 0 {
			wireSubs = append(wireSubs, list[0].wireSub)
		}
	}
	m.subMu.Unlock()

	for _, wireSub := range wireSubs {
		_ = m.writeJSON(wsSubMsgIn{
			Method:       wsMethodSubscribe,
			Subscription: wireSub,
		})
	}
}

func (m *wsManager) dispatchMessage(raw []byte) {
	var out wsSubMsgOut
	if err := json.Unmarshal(raw, &out); err != nil {
		return
	}

	switch out.Channel {
	case wsChannelSubscriptionResponse, wsChannelPong:
		return
	case wsChannelError:
		m.broadcastError(&APIError{Message: string(out.Data)})
		return
	}

	identifier, err := wsMessageIdentifier(out.Channel, out.Data)
	if err != nil || identifier == "" {
		return
	}

	m.subMu.Lock()
	subs := append([]*wsSubscriber(nil), m.subscriptions[identifier]...)
	m.subMu.Unlock()

	for _, sub := range subs {
		sub.deliver(out.Data)
	}
}

func (m *wsManager) broadcastError(err error) {
	m.subMu.Lock()
	subs := make([]*wsSubscriber, 0, len(m.subByID))
	for _, sub := range m.subByID {
		subs = append(subs, sub)
	}
	m.subMu.Unlock()

	for _, sub := range subs {
		sub.deliverErr(err)
	}
}

func (m *wsManager) clearSubscribers(err error) {
	m.subMu.Lock()
	subs := make([]*wsSubscriber, 0, len(m.subByID))
	for _, sub := range m.subByID {
		subs = append(subs, sub)
	}
	m.subscriptions = make(map[string][]*wsSubscriber)
	m.subByID = make(map[uint32]*wsSubscriber)
	m.subMu.Unlock()

	for _, sub := range subs {
		if err != nil {
			sub.deliverErr(err)
		}
		sub.removed.Store(true)
	}
}

func wsMessageIdentifier(channel wsChannel, data json.RawMessage) (string, error) {
	switch channel {
	case wsChannelL2Book:
		var header struct {
			Coin string `json:"coin"`
		}
		if err := json.Unmarshal(data, &header); err != nil {
			return "", err
		}
		if header.Coin == "" {
			return "", nil
		}
		return "l2Book:" + strings.ToLower(header.Coin), nil
	default:
		return "", nil
	}
}
