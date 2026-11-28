package main

import (
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// Message is the signaling envelope. Step 1 covers login/presence events;
// group and floor events arrive in later steps.
type Message struct {
	Event    string         `json:"event"`
	Username string         `json:"username,omitempty"`
	Password string         `json:"password,omitempty"` // only in login
	Token    string         `json:"token,omitempty"`
	Reason   string         `json:"reason,omitempty"`
	Expires  int64          `json:"expires,omitempty"`
	Role     string         `json:"role,omitempty"`
	Name     string         `json:"name,omitempty"`
	Users    []PresenceInfo `json:"users,omitempty"`
}

// PresenceInfo is one online identity.
type PresenceInfo struct {
	Username    string `json:"username"`
	Role        string `json:"role,omitempty"`
	DisplayName string `json:"name,omitempty"`
}

const (
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = 30 * time.Second
	sendBuffer = 16
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true }, // dev only
}

// Client is one WebSocket connection. A user may hold several connections.
type Client struct {
	hub  *Hub
	conn *websocket.Conn
	send chan []byte

	mu   sync.Mutex
	user *User // nil until authenticated
}

func (c *Client) authenticated() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.user != nil
}

func (c *Client) sendJSON(m Message) {
	data, err := json.Marshal(m)
	if err != nil {
		return
	}
	select {
	case c.send <- data:
	default: // never block the read loop; drop on slow consumer
		log.Printf("dropping message for slow client %v", c.remoteUser())
	}
}

func (c *Client) remoteUser() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.user == nil {
		return "(unauthenticated)"
	}
	return c.user.Username
}

// Hub tracks all connections and per-user presence (connection counts).
type Hub struct {
	mu      sync.Mutex
	clients map[*Client]bool
	online  map[string]int // username -> open authenticated connections
	secret  []byte
	users   *UserStore
	ttl     time.Duration
}

func NewHub(secret []byte, users *UserStore, ttl time.Duration) *Hub {
	return &Hub{
		clients: map[*Client]bool{},
		online:  map[string]int{},
		secret:  secret,
		users:   users,
		ttl:     ttl,
	}
}

// ServeWS upgrades and launches the read/write pumps.
func (h *Hub) ServeWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("ws upgrade failed: %v", err)
		return
	}
	c := &Client{hub: h, conn: conn, send: make(chan []byte, sendBuffer)}
	h.register(c)
	go c.writePump()
	c.readPump()
}

func (h *Hub) register(c *Client) {
	h.mu.Lock()
	h.clients[c] = true
	h.mu.Unlock()
}

// unregister removes a client and drops its presence when the last of its
// connections closes.
func (h *Hub) unregister(c *Client) {
	h.mu.Lock()
	if !h.clients[c] {
		h.mu.Unlock()
		return
	}
	delete(h.clients, c)
	c.mu.Lock()
	u := c.user
	c.mu.Unlock()

	var announce Message
	if u != nil {
		h.online[u.Username]--
		if h.online[u.Username] <= 0 {
			delete(h.online, u.Username)
			announce = Message{Event: "presence-offline", Username: u.Username}
		}
	}
	h.mu.Unlock()

	if announce.Event != "" {
		h.broadcast(announce)
		log.Printf("presence: %s offline", u.Username)
	}
	close(c.send)
}

// authenticatedBy is called after a successful login.
func (h *Hub) authenticatedBy(c *Client, u *User) {
	h.mu.Lock()
	first := h.online[u.Username] == 0
	h.online[u.Username]++
	h.mu.Unlock()

	c.mu.Lock()
	c.user = u
	c.mu.Unlock()

	if first {
		log.Printf("presence: %s online (%s)", u.Username, u.Role)
		h.broadcast(Message{Event: "presence-online", Username: u.Username, Role: string(u.Role), Name: u.DisplayName})
	}
}

func (h *Hub) broadcast(m Message) {
	data, err := json.Marshal(m)
	if err != nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.clients {
		select {
		case c.send <- data:
		default:
		}
	}
}

// onlineList snapshots who is currently online.
func (h *Hub) onlineList() []PresenceInfo {
	h.mu.Lock()
	defer h.mu.Unlock()
	list := make([]PresenceInfo, 0, len(h.online))
	for username := range h.online {
		list = append(list, PresenceInfo{Username: username})
	}
	return list
}
