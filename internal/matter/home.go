package matter

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"time"

	"thingfabric.dev/go-fabric/datatype"
	"thingfabric.dev/go-fabric/im/subscription"
	"thingfabric.dev/go-fabric/node"
)

// reportGate holds reports until SubscribeResponse. An earlier change is rejected and the subscription is dropped.
// reportSettle keeps the first report off that answer. Home rejects the two together.
// A local Release is not sent, so Home shows No Response for the rest of the grant.
const (
	reportGate   = 3 * time.Minute
	reportSettle = 2 * time.Second
)

// The Apple TV writes DefaultOTAProviders here. The write is logged so
// the operator can see which node the hub is. It does not choose who
// is sent reports.
const (
	hubCluster   = 42
	hubAttribute = 0
)

// homeReports is what the bridge remembers from Home. The handler records
// three facts: this subscription is established, this source address is
// this node, and this node is the hub because it wrote the hub attribute.
// The address is only the join for that write. The identity is the node id.
// holdFreshSubscriptions is the only place a report is deferred.
type homeReports struct {
	mu  sync.Mutex
	m   *subscription.Manager
	hub datatype.NodeID
	// peerBySrc joins a datagram source to the node that subscribed from
	// it. The address is not the controller's identity.
	peerBySrc map[string]datatype.NodeID
	missedSrc map[string]struct{}
	// gated is a subscription already given reportGate. First sight is
	// during priming, before the subscribe trace.
	gated map[uint32]struct{}
	// established is a subscription whose SubscribeResponse has gone out.
	established map[uint32]struct{}
	// settled is a subscription already given reportSettle.
	settled map[uint32]struct{}
}

func (h *homeReports) attach(m *subscription.Manager) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.m = m
	h.mu.Unlock()
}

func (h *homeReports) manager() *subscription.Manager {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.m
}

func (h *homeReports) logger() *slog.Logger {
	return slog.New(&homeLog{
		next: slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}),
		home: h,
	})
}

func (h *homeReports) hubPeer() datatype.NodeID {
	if h == nil {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.hub
}

// noteHub records the first peer that wrote the hub attribute. A later
// write, from this peer or another, does not take the name.
func (h *homeReports) noteHub(id datatype.NodeID) bool {
	if h == nil || id == 0 {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.hub != 0 {
		return false
	}
	h.hub = id
	return true
}

func (h *homeReports) noteSrc(src string, peer datatype.NodeID) {
	if h == nil || src == "" || peer == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.peerBySrc == nil {
		h.peerBySrc = map[string]datatype.NodeID{}
	}
	h.peerBySrc[src] = peer
}

func (h *homeReports) peerBy(src string) (datatype.NodeID, bool) {
	if h == nil || src == "" {
		return 0, false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	id, ok := h.peerBySrc[src]
	return id, ok && id != 0
}

func (h *homeReports) noteMiss(src string) bool {
	if h == nil || src == "" {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.missedSrc[src]; ok {
		return false
	}
	if h.missedSrc == nil {
		h.missedSrc = map[string]struct{}{}
	}
	h.missedSrc[src] = struct{}{}
	return true
}

// noteEstablished records that SubscribeResponse has gone out for id.
func (h *homeReports) noteEstablished(id uint32) {
	if h == nil || id == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.established == nil {
		h.established = map[uint32]struct{}{}
	}
	h.established[id] = struct{}{}
}

// markGated reports whether id is being seen for the first time.
func (h *homeReports) markGated(id uint32) bool {
	if h == nil || id == 0 {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.gated[id]; ok {
		return false
	}
	if h.gated == nil {
		h.gated = map[uint32]struct{}{}
	}
	h.gated[id] = struct{}{}
	return true
}

// settle reports whether id has SubscribeResponse out and has not yet
// been given reportSettle. The caller defers; a later pass does not.
func (h *homeReports) settle(id uint32) bool {
	if h == nil || id == 0 {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.established[id]; !ok {
		return false
	}
	if _, ok := h.settled[id]; ok {
		return false
	}
	if h.settled == nil {
		h.settled = map[uint32]struct{}{}
	}
	h.settled[id] = struct{}{}
	return true
}

func (h *homeReports) forgetMissing(live map[uint32]struct{}) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for id := range h.gated {
		if _, ok := live[id]; ok {
			continue
		}
		delete(h.gated, id)
		delete(h.established, id)
		delete(h.settled, id)
	}
	for id := range h.established {
		if _, ok := live[id]; ok {
			continue
		}
		delete(h.established, id)
		delete(h.settled, id)
	}
}

type homeLog struct {
	next slog.Handler
	home *homeReports
}

// Enabled accepts every record. The subscribe trace is logged at debug,
// and that line is the only signal SubscribeResponse has gone out.
func (h *homeLog) Enabled(context.Context, slog.Level) bool { return true }

func (h *homeLog) Handle(ctx context.Context, r slog.Record) error {
	if h == nil || h.next == nil {
		return nil
	}
	if r.Message == "matter.tx.im.write_status" {
		h.noteHubWrite(r)
	}
	if r.Level >= slog.LevelInfo {
		return h.next.Handle(ctx, r)
	}
	switch r.Message {
	case "matter.rx.im.subscribe":
		id := uint32(recordUint(r, "subscription_id"))
		h.noteSubscriber(id, recordString(r, "src"))
		if h.home != nil {
			h.home.noteEstablished(id)
		}
		slog.New(h.next).Info("home.subscribe",
			"subscription_id", id,
			"paths", recordUint(r, "paths"),
			"event_paths", recordUint(r, "event_paths"),
			"initial_events", recordUint(r, "initial_events"),
			"min_interval", recordUint(r, "min_interval"),
			"max_interval_ceiling", recordUint(r, "max_interval"))
	case "matter.rx.im.subscribe.reject":
		slog.New(h.next).Info("home.subscribe.reject",
			"stage", recordString(r, "stage"),
			"status", recordString(r, "status"))
	case "matter.rx.im.status_ack":
		status := recordString(r, "status")
		if status != "" && status != "Success" {
			slog.New(h.next).Info("home.status",
				"exchange_id", recordUint(r, "exchange_id"),
				"status", status)
		}
	}
	return nil
}

// noteSubscriber joins the subscription's source address to its node.
func (h *homeLog) noteSubscriber(id uint32, src string) {
	if h == nil || h.home == nil || id == 0 || src == "" {
		return
	}
	m := h.home.manager()
	if m == nil {
		return
	}
	sub, err := m.Get(id)
	if err != nil || sub.PeerNodeID == 0 {
		return
	}
	h.home.noteSrc(src, sub.PeerNodeID)
}

// noteHubWrite learns the hub from DefaultOTAProviders. The status is a
// warning because the cluster is not mounted. The peer is the one whose
// subscribe used the same source address.
func (h *homeLog) noteHubWrite(r slog.Record) {
	if h == nil || h.home == nil {
		return
	}
	if recordUint(r, "endpoint") != 0 || recordUint(r, "cluster") != hubCluster || recordUint(r, "attribute") != hubAttribute {
		return
	}
	src := recordString(r, "src")
	peer, ok := h.home.peerBy(src)
	if !ok {
		if h.home.noteMiss(src) {
			slog.New(h.next).Info("home.hub.miss", "src", src)
		}
		return
	}
	if h.home.noteHub(peer) {
		slog.New(h.next).Info("home.hub", "node_id", uint64(peer))
	}
}

func (h *homeLog) WithAttrs(attrs []slog.Attr) slog.Handler {
	if h == nil {
		return h
	}
	out := *h
	out.next = h.next.WithAttrs(attrs)
	return &out
}

func (h *homeLog) WithGroup(name string) slog.Handler {
	if h == nil {
		return h
	}
	out := *h
	out.next = h.next.WithGroup(name)
	return &out
}

func recordUint(r slog.Record, key string) uint64 {
	var n uint64
	r.Attrs(func(a slog.Attr) bool {
		if a.Key != key {
			return true
		}
		n, _ = attrUint(a)
		return false
	})
	return n
}

func attrUint(a slog.Attr) (uint64, bool) {
	switch a.Value.Kind() {
	case slog.KindUint64:
		return a.Value.Uint64(), true
	case slog.KindInt64:
		v := a.Value.Int64()
		if v < 0 {
			return 0, false
		}
		return uint64(v), true
	case slog.KindAny:
		switch n := a.Value.Any().(type) {
		case uint8:
			return uint64(n), true
		case uint16:
			return uint64(n), true
		case uint32:
			return uint64(n), true
		case uint64:
			return n, true
		case int:
			if n < 0 {
				return 0, false
			}
			return uint64(n), true
		case datatype.ClusterID:
			return uint64(n), true
		case datatype.AttributeID:
			return uint64(n), true
		case datatype.EndpointNumber:
			return uint64(n), true
		}
	}
	return 0, false
}

func recordString(r slog.Record, key string) string {
	var s string
	r.Attrs(func(a slog.Attr) bool {
		if a.Key != key {
			return true
		}
		s = a.Value.String()
		return false
	})
	return s
}

func holdHomeReports(ctx context.Context, n *node.Node, home *homeReports) {
	if n == nil {
		return
	}
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		holdFreshSubscriptions(n.Subscriptions(), home, time.Now())
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// holdFreshSubscriptions is the only place a report is deferred.
// The first sight of a subscription waits out reportGate, which has to
// be in place before priming ends. The subscribe trace is after that.
// Once that trace says SubscribeResponse has gone out, and this
// subscription has not been settled, the wait becomes reportSettle.
func holdFreshSubscriptions(m *subscription.Manager, home *homeReports, now time.Time) {
	if m == nil || home == nil {
		return
	}
	live := m.Snapshot()
	current := make(map[uint32]struct{}, len(live))
	for _, info := range live {
		current[info.ID] = struct{}{}
		sub, err := m.Get(info.ID)
		if err != nil {
			continue
		}
		if home.markGated(info.ID) {
			sub.DeferReports(now, reportGate)
		}
		if home.settle(info.ID) {
			sub.DeferReports(now, reportSettle)
		}
	}
	home.forgetMissing(current)
}
