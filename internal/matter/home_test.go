package matter

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"thingfabric.dev/go-fabric/datatype"
	"thingfabric.dev/go-fabric/im"
	"thingfabric.dev/go-fabric/im/subscription"
)

func TestFreshSubscriptionHoldsChangesThroughPriming(t *testing.T) {
	m := subscription.NewManager(subscription.Config{}, nil)
	var reports int
	m.SetReportSender(func(context.Context, *subscription.Subscription, subscription.Report) subscription.ReportOutcome {
		reports++
		return subscription.Sent
	})
	path := im.ConcreteAttributePath{
		Endpoint: 1, Cluster: 6, Attribute: 0,
		HasEndpoint: true, HasCluster: true, HasAttribute: true,
	}
	sub, err := m.Subscribe(subscription.SubscribeArgs{
		FabricIndex: 1, PeerNodeID: 1, SessionID: 1,
		MaxIntervalCeiling: 600,
		AttributePaths:     []im.ConcreteAttributePath{path},
		Priming:            true,
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	home := &homeReports{}
	home.attach(m)
	holdFreshSubscriptions(m, home, now)
	m.OnAttributeChanged(path)
	primed := now.Add(20 * time.Second)
	holdFreshSubscriptions(m, home, primed)
	sub.EndPriming(primed)
	m.Tick(context.Background(), primed.Add(time.Second))
	if reports != 0 {
		t.Fatalf("reports %d while the gate holds, want 0", reports)
	}
	h := homeLogger(home, &bytes.Buffer{})
	noteSubscribe(t, h, sub.ID, "192.0.2.10:1")
	m.Tick(context.Background(), primed.Add(time.Second))
	if reports != 0 {
		t.Fatalf("reports %d before settle, want 0", reports)
	}
	holdFreshSubscriptions(m, home, primed)
	m.Tick(context.Background(), primed.Add(time.Second))
	if reports != 0 {
		t.Fatalf("reports %d inside the settle, want 0", reports)
	}
	m.Tick(context.Background(), primed.Add(reportSettle))
	if reports != 1 {
		t.Fatalf("reports %d once Home has the subscribe answer, want 1", reports)
	}
	holdFreshSubscriptions(m, home, primed.Add(reportSettle).Add(time.Second))
	m.OnAttributeChanged(path)
	m.Tick(context.Background(), primed.Add(reportSettle).Add(time.Second))
	if reports != 2 {
		t.Fatalf("reports %d after settle, a later pass held the report again", reports)
	}
}

func TestSubscribeTraceOpensTheGate(t *testing.T) {
	m := subscription.NewManager(subscription.Config{}, nil)
	var reports int
	m.SetReportSender(func(context.Context, *subscription.Subscription, subscription.Report) subscription.ReportOutcome {
		reports++
		return subscription.Sent
	})
	path := im.ConcreteAttributePath{
		Endpoint: 1, Cluster: 6, Attribute: 0,
		HasEndpoint: true, HasCluster: true, HasAttribute: true,
	}
	sub, err := m.Subscribe(subscription.SubscribeArgs{
		FabricIndex: 1, PeerNodeID: 1, SessionID: 1,
		MinIntervalFloor: 0, MaxIntervalCeiling: 600,
		AttributePaths: []im.ConcreteAttributePath{path},
		Priming:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	home := &homeReports{}
	home.attach(m)
	holdFreshSubscriptions(m, home, now)
	m.OnAttributeChanged(path)
	primed := now.Add(20 * time.Second)
	sub.EndPriming(primed)

	var buf bytes.Buffer
	h := homeLogger(home, &buf)
	rec := slog.NewRecord(primed, slog.LevelDebug, "matter.rx.im.subscribe", 0)
	rec.AddAttrs(
		slog.Int("subscription_id", int(sub.ID)),
		slog.Int("paths", 4),
		slog.Int("event_paths", 1),
		slog.Int("initial_events", 2),
		slog.Int("min_interval", 0),
		slog.Int("max_interval", 600),
	)
	if err := h.Handle(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "home.subscribe") || !strings.Contains(buf.String(), "max_interval_ceiling=600") || !strings.Contains(buf.String(), "event_paths=1") || !strings.Contains(buf.String(), "initial_events=2") {
		t.Fatalf("log %q", buf.String())
	}
	if strings.Contains(buf.String(), "quiet") {
		t.Fatalf("log %q", buf.String())
	}
	holdFreshSubscriptions(m, home, primed)
	m.Tick(context.Background(), primed.Add(time.Second))
	if reports != 0 {
		t.Fatalf("reports %d inside the settle, want 0", reports)
	}
	m.Tick(context.Background(), primed.Add(reportSettle))
	if reports != 1 {
		t.Fatalf("reports %d after the subscribe trace, want 1", reports)
	}

	buf.Reset()
	ok := slog.NewRecord(primed, slog.LevelDebug, "matter.rx.im.status_ack", 0)
	ok.AddAttrs(slog.String("status", "Success"), slog.Int("exchange_id", 7))
	if err := h.Handle(context.Background(), ok); err != nil {
		t.Fatal(err)
	}
	bad := slog.NewRecord(primed, slog.LevelDebug, "matter.rx.im.status_ack", 0)
	bad.AddAttrs(slog.String("status", "INVALID_SUBSCRIPTION"), slog.Int("exchange_id", 9))
	if err := h.Handle(context.Background(), bad); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), "Success") || !strings.Contains(buf.String(), "INVALID_SUBSCRIPTION") {
		t.Fatalf("status log %q", buf.String())
	}
}

func TestEveryControllerReportsWhileTheHubIsLive(t *testing.T) {
	const (
		hubPeer   datatype.NodeID = 11
		phonePeer datatype.NodeID = 22
		macPeer   datatype.NodeID = 33
	)
	m := subscription.NewManager(subscription.Config{}, nil)
	var hubReports, phoneReports, macReports int
	m.SetReportSender(func(_ context.Context, sub *subscription.Subscription, _ subscription.Report) subscription.ReportOutcome {
		switch sub.PeerNodeID {
		case hubPeer:
			hubReports++
		case phonePeer:
			phoneReports++
		case macPeer:
			macReports++
		}
		return subscription.Sent
	})
	path := onOffPath()
	home := &homeReports{}
	home.attach(m)
	now := time.Now()
	hub := subscribePeer(t, m, hubPeer, 1, path)
	phone := subscribePeer(t, m, phonePeer, 2, path)
	mac := subscribePeer(t, m, macPeer, 3, path)
	holdFreshSubscriptions(m, home, now)
	m.OnAttributeChanged(path)
	primed := now.Add(20 * time.Second)
	hub.EndPriming(primed)
	phone.EndPriming(primed)
	mac.EndPriming(primed)
	var buf bytes.Buffer
	h := homeLogger(home, &buf)
	noteSubscribe(t, h, hub.ID, "192.0.2.11:5540")
	noteHubWrite(t, h, "192.0.2.11:5540", 0, hubCluster, 0)
	if home.hubPeer() != hubPeer {
		t.Fatalf("hub %d", home.hubPeer())
	}
	noteSubscribe(t, h, phone.ID, "192.0.2.22:5540")
	noteSubscribe(t, h, mac.ID, "192.0.2.33:5540")
	if strings.Contains(buf.String(), "home.quiet") || strings.Contains(buf.String(), "quiet") {
		t.Fatalf("log %q", buf.String())
	}
	if got := len(m.Snapshot()); got != 3 {
		t.Fatalf("subscriptions %d before settle", got)
	}
	holdFreshSubscriptions(m, home, primed)
	m.Tick(context.Background(), primed.Add(time.Second))
	if hubReports != 0 || phoneReports != 0 || macReports != 0 {
		t.Fatalf("inside settle hub %d phone %d mac %d", hubReports, phoneReports, macReports)
	}
	m.Tick(context.Background(), primed.Add(reportSettle))
	if hubReports != 1 || phoneReports != 1 || macReports != 1 {
		t.Fatalf("after settle hub %d phone %d mac %d", hubReports, phoneReports, macReports)
	}
	if got := len(m.Snapshot()); got != 3 {
		t.Fatalf("subscriptions %d, want the hub, the phone, and the mac", got)
	}
}

func TestSubscribedControllerStaysWhenTheHubArrives(t *testing.T) {
	const (
		hubPeer   datatype.NodeID = 11
		phonePeer datatype.NodeID = 22
	)
	m := subscription.NewManager(subscription.Config{}, nil)
	var hubReports, phoneReports int
	m.SetReportSender(func(_ context.Context, sub *subscription.Subscription, _ subscription.Report) subscription.ReportOutcome {
		switch sub.PeerNodeID {
		case hubPeer:
			hubReports++
		case phonePeer:
			phoneReports++
		}
		return subscription.Sent
	})
	path := onOffPath()
	home := &homeReports{}
	home.attach(m)
	now := time.Now()
	phone := subscribePeer(t, m, phonePeer, 2, path)
	holdFreshSubscriptions(m, home, now)
	m.OnAttributeChanged(path)
	primed := now.Add(20 * time.Second)
	phone.EndPriming(primed)
	h := homeLogger(home, &bytes.Buffer{})
	noteSubscribe(t, h, phone.ID, "192.0.2.22:5540")
	holdFreshSubscriptions(m, home, primed)
	m.Tick(context.Background(), primed.Add(reportSettle))
	if phoneReports != 1 {
		t.Fatalf("phone %d before the hub, want 1", phoneReports)
	}
	hub := subscribePeer(t, m, hubPeer, 1, path)
	arrived := primed.Add(reportSettle)
	holdFreshSubscriptions(m, home, arrived)
	hub.EndPriming(arrived)
	noteSubscribe(t, h, hub.ID, "192.0.2.11:5540")
	noteHubWrite(t, h, "192.0.2.11:5540", 0, hubCluster, 0)
	if home.hubPeer() != hubPeer {
		t.Fatalf("hub %d", home.hubPeer())
	}
	holdFreshSubscriptions(m, home, arrived)
	if got := len(m.Snapshot()); got != 2 {
		t.Fatalf("subscriptions %d when the hub arrived, want both", got)
	}
	m.OnAttributeChanged(path)
	m.Tick(context.Background(), arrived)
	if phoneReports != 2 || hubReports != 0 {
		t.Fatalf("at settle start phone %d hub %d, want the phone now and the hub still held", phoneReports, hubReports)
	}
	m.Tick(context.Background(), arrived.Add(reportSettle))
	if phoneReports != 2 || hubReports != 1 {
		t.Fatalf("after settle phone %d hub %d, want the hub once and the phone unchanged", phoneReports, hubReports)
	}
	if _, err := m.Get(phone.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Get(hub.ID); err != nil {
		t.Fatal(err)
	}
}

func TestOTAWriteNamesTheHub(t *testing.T) {
	const (
		hubPeer   datatype.NodeID = 11
		otherPeer datatype.NodeID = 22
	)
	m := subscription.NewManager(subscription.Config{}, nil)
	m.SetReportSender(func(context.Context, *subscription.Subscription, subscription.Report) subscription.ReportOutcome {
		return subscription.Sent
	})
	home := &homeReports{}
	home.attach(m)
	path := onOffPath()
	hub := subscribePeer(t, m, hubPeer, 1, path)
	other := subscribePeer(t, m, otherPeer, 2, path)
	var buf bytes.Buffer
	h := homeLogger(home, &buf)
	noteSubscribe(t, h, hub.ID, "192.0.2.11:5540")
	if home.hubPeer() != 0 {
		t.Fatalf("hub %d before the write", home.hubPeer())
	}
	noteHubWrite(t, h, "192.0.2.11:5540", 0, 6, 0)
	if home.hubPeer() != 0 {
		t.Fatalf("hub %d from a different cluster", home.hubPeer())
	}
	buf.Reset()
	noteHubWrite(t, h, "192.0.2.11:5540", 1, hubCluster, 0)
	if home.hubPeer() != 0 {
		t.Fatalf("hub %d from another endpoint", home.hubPeer())
	}
	if strings.Contains(buf.String(), "home.hub") {
		t.Fatalf("endpoint log %q", buf.String())
	}
	buf.Reset()
	noteHubWrite(t, h, "192.0.2.11:5540", 0, hubCluster, 1)
	if home.hubPeer() != 0 {
		t.Fatalf("hub %d from another attribute", home.hubPeer())
	}
	if strings.Contains(buf.String(), "home.hub") {
		t.Fatalf("attribute log %q", buf.String())
	}
	buf.Reset()
	noteHubWrite(t, h, "192.0.2.30:5540", 0, hubCluster, 0)
	if home.hubPeer() != 0 {
		t.Fatalf("hub %d from an unknown source", home.hubPeer())
	}
	if !strings.Contains(buf.String(), "home.hub.miss") {
		t.Fatalf("log %q", buf.String())
	}
	buf.Reset()
	noteHubWrite(t, h, "192.0.2.11:5540", 0, hubCluster, 0)
	if home.hubPeer() != hubPeer {
		t.Fatalf("hub %d", home.hubPeer())
	}
	if !strings.Contains(buf.String(), "home.hub") || !strings.Contains(buf.String(), "node_id=11") {
		t.Fatalf("log %q", buf.String())
	}
	buf.Reset()
	noteHubWrite(t, h, "192.0.2.11:5540", 0, hubCluster, 0)
	if strings.Contains(buf.String(), "home.hub") {
		t.Fatalf("repeat log %q", buf.String())
	}
	noteSubscribe(t, h, other.ID, "192.0.2.22:5540")
	noteHubWrite(t, h, "192.0.2.22:5540", 0, hubCluster, 0)
	if home.hubPeer() != hubPeer {
		t.Fatalf("hub %d after a different source wrote", home.hubPeer())
	}
	if strings.Contains(buf.String(), "home.hub") {
		t.Fatalf("stolen name log %q", buf.String())
	}
	again := subscribePeer(t, m, hubPeer, 3, path)
	noteSubscribe(t, h, again.ID, "192.0.2.12:5540")
	buf.Reset()
	noteHubWrite(t, h, "192.0.2.12:5540", 0, hubCluster, 0)
	if home.hubPeer() != hubPeer {
		t.Fatalf("hub %d after the same node used another address", home.hubPeer())
	}
	if strings.Contains(buf.String(), "home.hub.miss") || strings.Contains(buf.String(), "home.hub") {
		t.Fatalf("later address log %q", buf.String())
	}
}

func onOffPath() im.ConcreteAttributePath {
	return im.ConcreteAttributePath{
		Endpoint: 1, Cluster: 6, Attribute: 0,
		HasEndpoint: true, HasCluster: true, HasAttribute: true,
	}
}

func subscribePeer(t *testing.T, m *subscription.Manager, peer datatype.NodeID, session datatype.SessionID, path im.ConcreteAttributePath) *subscription.Subscription {
	t.Helper()
	sub, err := m.Subscribe(subscription.SubscribeArgs{
		FabricIndex: 1, PeerNodeID: peer, SessionID: session,
		MinIntervalFloor: 0, MaxIntervalCeiling: 600,
		AttributePaths: []im.ConcreteAttributePath{path},
		Priming:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	return sub
}

func homeLogger(home *homeReports, buf *bytes.Buffer) *homeLog {
	return &homeLog{
		next: slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelInfo}),
		home: home,
	}
}

func noteSubscribe(t *testing.T, h *homeLog, id uint32, src string) {
	t.Helper()
	rec := slog.NewRecord(time.Now(), slog.LevelDebug, "matter.rx.im.subscribe", 0)
	rec.AddAttrs(
		slog.Int("subscription_id", int(id)),
		slog.String("src", src),
		slog.Int("paths", 1),
		slog.Int("event_paths", 1),
		slog.Int("initial_events", 1),
		slog.Int("min_interval", 0),
		slog.Int("max_interval", 600),
	)
	if err := h.Handle(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
}

func noteHubWrite(t *testing.T, h *homeLog, src string, endpoint datatype.EndpointNumber, cluster datatype.ClusterID, attribute datatype.AttributeID) {
	t.Helper()
	rec := slog.NewRecord(time.Now(), slog.LevelWarn, "matter.tx.im.write_status", 0)
	rec.AddAttrs(
		slog.String("src", src),
		slog.Any("endpoint", endpoint),
		slog.Any("cluster", cluster),
		slog.Any("attribute", attribute),
	)
	if err := h.Handle(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
}
