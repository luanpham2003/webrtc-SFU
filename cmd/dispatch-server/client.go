package main

import (
	"encoding/json"
	"log"
	"time"

	"github.com/gorilla/websocket"
)

// handle dispatches one signaling message from the client.
func (c *Client) handle(msg Message) {
	switch msg.Event {
	case "login":
		c.handleLogin(msg)
	case "ping":
		c.sendJSON(Message{Event: "pong"})
	default:
		if !c.authenticated() {
			c.sendJSON(Message{Event: "error", Reason: "not authenticated; login first"})
			return
		}
		c.sendJSON(Message{Event: "error", Reason: "unknown event: " + msg.Event})
	}
}

// handleLogin authenticates by password or by an existing token, then issues
// a fresh short-lived token and switches the client's presence on.
func (c *Client) handleLogin(msg Message) {
	if c.authenticated() {
		c.sendJSON(Message{Event: "error", Reason: "already authenticated"})
		return
	}

	var u User
	if msg.Token != "" {
		valid, err := ValidateToken(c.hub.secret, msg.Token)
		if err != nil {
			c.sendJSON(Message{Event: "login-failed", Reason: err.Error()})
			return
		}
		u = valid
	} else if msg.Username != "" {
		valid, err := c.hub.users.Authenticate(msg.Username, msg.Password)
		if err != nil {
			c.sendJSON(Message{Event: "login-failed", Reason: err.Error()})
			return
		}
		u = valid
	} else {
		c.sendJSON(Message{Event: "login-failed", Reason: "provide username+password or token"})
		return
	}

	token, exp, err := IssueToken(c.hub.secret, u, c.hub.ttl)
	if err != nil {
		log.Printf("issue token for %s: %v", u.Username, err)
		c.sendJSON(Message{Event: "login-failed", Reason: "internal error"})
		return
	}

	c.hub.authenticatedBy(c, &u)
	log.Printf("login: %s (%s) via %s", u.Username, u.Role, authMethod(msg))
	c.sendJSON(Message{
		Event:    "login-ok",
		Token:    token,
		Expires:  exp.Unix(),
		Username: u.Username,
		Role:     string(u.Role),
		Name:     u.DisplayName,
	})
	c.sendJSON(Message{Event: "presence", Users: c.hub.onlineList()})
}

func authMethod(msg Message) string {
	if msg.Token != "" {
		return "token"
	}
	return "password"
}

// readPump reads client messages until the connection drops.
func (c *Client) readPump() {
	defer func() {
		c.hub.unregister(c)
		c.conn.Close()
	}()

	c.conn.SetReadLimit(4096)
	c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		return c.conn.SetReadDeadline(time.Now().Add(pongWait))
	})

	for {
		_, raw, err := c.conn.ReadMessage()
		if err != nil {
			log.Printf("connection closed: %s (%v)", c.remoteUser(), websocket.CloseError{Code: websocket.CloseNormalClosure})
			return
		}
		var msg Message
		if err := json.Unmarshal(raw, &msg); err != nil {
			c.sendJSON(Message{Event: "error", Reason: "malformed JSON"})
			continue
		}
		c.handle(msg)
	}
}

// writePump flushes the outbound queue and keeps the connection alive.
func (c *Client) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.conn.Close()
	}()

	for {
		select {
		case data, ok := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok { // send channel closed by unregister
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.conn.WriteMessage(websocket.TextMessage, data); err != nil {
				return
			}
		case <-ticker.C:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}
