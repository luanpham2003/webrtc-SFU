package main

import (
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v4"
)

// ---------------------------------------------------------------------------
// Signaling protocol (JSON over WebSocket)
//
//   client -> server: join     {room}
//                     offer    {sdp}         (client's initial offer)
//                     answer   {sdp}         (answer to server-initiated offer)
//                     candidate{candidate}
//
//   server -> client: joined   {id, room}
//                     offer    {sdp}         (server-initiated renegotiation)
//                     answer   {sdp}
//                     candidate{candidate}
//
// ICE is non-trickle on both sides (we wait for ICE gathering to complete
// before sending SDP), but trickle candidates are still handled for safety.
// ---------------------------------------------------------------------------

type Message struct {
	Event     string                     `json:"event"`
	Room      string                     `json:"room,omitempty"`
	ID        string                     `json:"id,omitempty"`
	SDP       *webrtc.SessionDescription `json:"sdp,omitempty"`
	Candidate *webrtc.ICECandidateInit   `json:"candidate,omitempty"`
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true }, // dev only
}

// ---------------------------------------------------------------------------
// Hub: manages all rooms
// ---------------------------------------------------------------------------

type Hub struct {
	mu    sync.Mutex
	rooms map[string]*Room
}

func NewHub() *Hub {
	return &Hub{rooms: map[string]*Room{}}
}

func (h *Hub) room(id string) *Room {
	h.mu.Lock()
	defer h.mu.Unlock()
	r, ok := h.rooms[id]
	if !ok {
		r = &Room{id: id, participants: map[string]*Participant{}}
		h.rooms[id] = r
	}
	return r
}

func (h *Hub) ServeWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("ws upgrade failed: %v", err)
		return
	}
	defer conn.Close()

	var (
		room *Room
		p    *Participant
	)
	defer func() {
		if room != nil && p != nil {
			room.remove(p)
		}
	}()

	for {
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return // client disconnected
		}
		var msg Message
		if err := json.Unmarshal(raw, &msg); err != nil {
			continue
		}

		switch msg.Event {
		case "join":
			if p != nil {
				continue
			}
			name := msg.Room
			if name == "" {
				name = "lobby"
			}
			room = h.room(name)
			p = NewParticipant(room, conn)
			room.add(p)
			p.send(Message{Event: "joined", ID: p.id, Room: room.id})

		case "offer":
			if p != nil {
				p.handleOffer(msg.SDP)
			}

		case "answer":
			if p != nil {
				p.handleAnswer(msg.SDP)
			}

		case "candidate":
			if p != nil {
				p.handleCandidate(msg.Candidate)
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Room: a set of participants; tracks are forwarded between them
// ---------------------------------------------------------------------------

type Room struct {
	id           string
	mu           sync.Mutex
	nextID       int
	participants map[string]*Participant
}

func (r *Room) add(p *Participant) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextID++
	p.id = "peer-" + strconv.Itoa(r.nextID)
	r.participants[p.id] = p
}

func (r *Room) othersExcept(except *Participant) []*Participant {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*Participant, 0, len(r.participants))
	for _, q := range r.participants {
		if q != except {
			out = append(out, q)
		}
	}
	return out
}

// remove removes a participant from the room, tears down its PeerConnection
// and stops forwarding its media to everyone else.
func (r *Room) remove(p *Participant) {
	r.mu.Lock()
	if _, ok := r.participants[p.id]; !ok {
		r.mu.Unlock()
		return
	}
	delete(r.participants, p.id)
	r.mu.Unlock()

	p.close()

	for _, q := range r.othersExcept(p) {
		if q.removePublisherTracks(p.id) {
			go q.negotiate()
		}
	}
	log.Printf("room %s: %s left (%d remaining)", r.id, p.id, len(r.participants))
}

// removeTrack is called when one published track ends: stop forwarding it.
func (r *Room) removeTrack(publisher *Participant, local *webrtc.TrackLocalStaticRTP) {
	publisher.mu.Lock()
	kept := publisher.inbound[:0]
	for _, e := range publisher.inbound {
		if e.local != local {
			kept = append(kept, e)
		}
	}
	publisher.inbound = kept
	publisher.mu.Unlock()

	for _, q := range r.othersExcept(publisher) {
		if q.removeOutboundTrack(publisher.id, local) {
			go q.negotiate()
		}
	}
}

// ---------------------------------------------------------------------------
// Participant: one browser = one PeerConnection
// ---------------------------------------------------------------------------

type inboundEntry struct {
	remote *webrtc.TrackRemote
	local  *webrtc.TrackLocalStaticRTP // shared track others subscribe to
}

type outboundEntry struct {
	track  *webrtc.TrackLocalStaticRTP
	sender *webrtc.RTPSender
}

type Participant struct {
	id   string
	room *Room
	conn *websocket.Conn
	pc   *webrtc.PeerConnection

	writeMu sync.Mutex // serializes WebSocket writes

	mu       sync.Mutex
	closed   bool
	inbound  []inboundEntry             // media published BY this participant
	outbound map[string][]outboundEntry // publisherID -> tracks we forward

	offering    bool       // a negotiate() pass is running (guarded by mu)
offerDirty  bool       // another negotiation was requested meanwhile
negoMu      sync.Mutex // serializes handleOffer vs doNegotiate
	answerCh chan *webrtc.SessionDescription

	pendingCandidates []*webrtc.ICECandidateInit // arrived before remote SDP
}

// NewParticipant creates the participant and its PeerConnection.
func NewParticipant(room *Room, conn *websocket.Conn) *Participant {
	p := &Participant{
		room:     room,
		conn:     conn,
		outbound: map[string][]outboundEntry{},
	}

	pc, err := webrtc.NewPeerConnection(webrtc.Configuration{
		ICEServers: []webrtc.ICEServer{{URLs: []string{"stun:stun.l.google.com:19302"}}},
	})
	if err != nil {
		log.Printf("failed to create peer connection: %v", err)
		return p
	}
	p.pc = pc

	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c != nil {
			candidate := c.ToJSON()
			p.send(Message{Event: "candidate", Candidate: &candidate})
		}
	})

	pc.OnConnectionStateChange(func(s webrtc.PeerConnectionState) {
		log.Printf("room %s: %s connection state: %s", room.id, p.id, s)
	})

	// This participant is publishing: fan its tracks out to the room.
	pc.OnTrack(func(remote *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) {
		p.onTrack(remote)
	})

	return p
}

// onTrack copies RTP packets from a publisher's track into a shared
// TrackLocalStaticRTP that every other participant subscribes to.
func (p *Participant) onTrack(remote *webrtc.TrackRemote) {
	codec := remote.Codec()
	local, err := webrtc.NewTrackLocalStaticRTP(
		codec.RTPCodecCapability, remote.ID(), remote.StreamID())
	if err != nil {
		log.Printf("room %s: %s: NewTrackLocalStaticRTP: %v", p.room.id, p.id, err)
		return
	}
	log.Printf("room %s: %s publishing %s track %q",
		p.room.id, p.id, remote.Kind(), remote.ID())

	p.mu.Lock()
	p.inbound = append(p.inbound, inboundEntry{remote: remote, local: local})
	p.mu.Unlock()

	// Give the new track to everyone already in the room.
	for _, q := range p.room.othersExcept(p) {
		if q.addOutbound(p.id, local) {
			go q.negotiate()
		}
	}

	// Fan-out loop: read RTP from the publisher, write to the shared track.
	defer p.room.removeTrack(p, local)
	rtpBuf := make([]byte, 1500)
	for {
		n, _, err := remote.Read(rtpBuf)
		if err != nil {
			log.Printf("room %s: %s track %q ended", p.room.id, p.id, remote.ID())
			return
		}
		if _, err := local.Write(rtpBuf[:n]); err != nil {
			return
		}
	}
}

// addOutbound subscribes this participant to a publisher's shared track.
// Returns true if a track was added (caller must renegotiate).
func (p *Participant) addOutbound(publisherID string, local *webrtc.TrackLocalStaticRTP) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	sender, err := p.pc.AddTrack(local)
	if err != nil {
		log.Printf("room %s: %s: AddTrack: %v", p.room.id, p.id, err)
		return false
	}
	p.outbound[publisherID] = append(p.outbound[publisherID],
		outboundEntry{track: local, sender: sender})
	return true
}

func (p *Participant) removeOutboundTrack(publisherID string, local *webrtc.TrackLocalStaticRTP) bool {
	p.mu.Lock()
	entries := p.outbound[publisherID]
	kept := entries[:0]
	removed := false
	for _, e := range entries {
		if e.track == local {
			if err := p.pc.RemoveTrack(e.sender); err == nil {
				removed = true
			}
			continue
		}
		kept = append(kept, e)
	}
	if len(kept) == 0 {
		delete(p.outbound, publisherID)
	} else {
		p.outbound[publisherID] = kept
	}
	p.mu.Unlock()
	return removed
}

func (p *Participant) removePublisherTracks(publisherID string) bool {
	p.mu.Lock()
	entries := p.outbound[publisherID]
	delete(p.outbound, publisherID)
	p.mu.Unlock()

	removed := false
	for _, e := range entries {
		if err := p.pc.RemoveTrack(e.sender); err == nil {
			removed = true
		}
	}
	return removed
}

// ---------------------------------------------------------------------------
// Negotiation (signaling handlers)
// ---------------------------------------------------------------------------

// handleOffer processes a client-initiated offer (the join flow).
func (p *Participant) handleOffer(sdp *webrtc.SessionDescription) {
	if sdp == nil {
		return
	}
	p.negoMu.Lock()
	defer p.negoMu.Unlock()
	if p.closed {
		return
	}

	if err := p.pc.SetRemoteDescription(*sdp); err != nil {
		log.Printf("room %s: %s: SetRemoteDescription: %v", p.room.id, p.id, err)
		return
	}
	p.flushCandidates()

	// Subscribe this participant to everything already published in the room.
	for _, other := range p.room.othersExcept(p) {
		other.mu.Lock()
		for _, entry := range other.inbound {
			if _, err := p.pc.AddTrack(entry.local); err != nil {
				log.Printf("room %s: %s: AddTrack: %v", p.room.id, p.id, err)
			}
		}
		other.mu.Unlock()
	}

	answer, err := p.pc.CreateAnswer(nil)
	if err != nil {
		log.Printf("room %s: %s: CreateAnswer: %v", p.room.id, p.id, err)
		return
	}
	gatherComplete := webrtc.GatheringCompletePromise(p.pc)
	if err := p.pc.SetLocalDescription(answer); err != nil {
		log.Printf("room %s: %s: SetLocalDescription: %v", p.room.id, p.id, err)
		return
	}
	<-gatherComplete // non-trickle: wait so the SDP carries all candidates

	p.send(Message{Event: "answer", SDP: p.pc.LocalDescription()})
}

// negotiate serializes and coalesces server-initiated negotiations.
//
// Concurrent callers don't queue blindly: if a negotiation is already in
// flight, they just mark it dirty; the owner retries once after finishing,
// picking up all changes accumulated meanwhile. This avoids stacking
// multiple CreateOffer/SetLocal cycles behind a slow consumer.
func (p *Participant) negotiate() {
	p.mu.Lock()
	if p.offering { // negotiation already running: request a follow-up pass
		p.offerDirty = true
		p.mu.Unlock()
		return
	}
	p.offering = true
	p.mu.Unlock()

	for {
		p.doNegotiate()

		p.mu.Lock()
		dirty := p.offerDirty
		p.offerDirty = false
		if !dirty || p.closed {
			p.offering = false
			p.mu.Unlock()
			return
		}
		p.mu.Unlock() // changes arrived while negotiating: run another pass
	}
}

// doNegotiate performs one offer/answer round (serialized with handleOffer
// through negoMu). On timeout the signalling state is rolled back to stable
// so later rounds are not poisoned by a stale have-local-offer.
func (p *Participant) doNegotiate() {
	p.negoMu.Lock()
	defer p.negoMu.Unlock()
	if p.closed {
		return
	}

	offer, err := p.pc.CreateOffer(nil)
	if err != nil {
		log.Printf("room %s: %s: CreateOffer: %v", p.room.id, p.id, err)
		return
	}
	gatherComplete := webrtc.GatheringCompletePromise(p.pc)
	if err := p.pc.SetLocalDescription(offer); err != nil {
		log.Printf("room %s: %s: SetLocalDescription: %v", p.room.id, p.id, err)
		return
	}
	<-gatherComplete

	ch := make(chan *webrtc.SessionDescription, 1)
	p.mu.Lock()
	p.answerCh = ch
	p.mu.Unlock()

	p.send(Message{Event: "offer", SDP: p.pc.LocalDescription()})

	select {
	case answer := <-ch:
		if err := p.pc.SetRemoteDescription(*answer); err != nil {
			log.Printf("room %s: %s: SetRemoteDescription(answer): %v", p.room.id, p.id, err)
		}
		p.flushCandidates()
	case <-time.After(10 * time.Second):
		log.Printf("room %s: %s: renegotiation timed out", p.room.id, p.id)
		// Leave have-local-offer so later rounds aren't poisoned by a
		// stale pending offer: re-applying the current remote description
		// performs an implicit rollback to stable (per JSEP).
		if cur := p.pc.RemoteDescription(); cur != nil && cur.SDP != "" {
			if err := p.pc.SetRemoteDescription(*cur); err != nil {
				log.Printf("room %s: %s: rollback failed: %v", p.room.id, p.id, err)
			}
		}
	}

	p.mu.Lock()
	p.answerCh = nil
	p.mu.Unlock()
}

func (p *Participant) handleAnswer(sdp *webrtc.SessionDescription) {
	if sdp == nil {
		return
	}
	p.mu.Lock()
	ch := p.answerCh
	p.mu.Unlock()
	if ch != nil {
		ch <- sdp
	}
}

func (p *Participant) handleCandidate(c *webrtc.ICECandidateInit) {
	if c == nil {
		return
	}
	if p.pc.RemoteDescription().SDP == "" {
		p.mu.Lock()
		p.pendingCandidates = append(p.pendingCandidates, c)
		p.mu.Unlock()
		return
	}
	if err := p.pc.AddICECandidate(*c); err != nil {
		log.Printf("room %s: %s: AddICECandidate: %v", p.room.id, p.id, err)
	}
}

func (p *Participant) flushCandidates() {
	p.mu.Lock()
	pending := p.pendingCandidates
	p.pendingCandidates = nil
	p.mu.Unlock()

	for _, c := range pending {
		if err := p.pc.AddICECandidate(*c); err != nil {
			log.Printf("room %s: %s: AddICECandidate: %v", p.room.id, p.id, err)
		}
	}
}

func (p *Participant) send(m Message) {
	data, err := json.Marshal(m)
	if err != nil {
		return
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	_ = p.conn.WriteMessage(websocket.TextMessage, data)
}

func (p *Participant) close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.mu.Unlock()

	if err := p.pc.Close(); err != nil {
		log.Printf("room %s: %s: close pc: %v", p.room.id, p.id, err)
	}
}
