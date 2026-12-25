package matter

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"thingfabric.dev/go-fabric/cluster/onoff"
	basicdef "thingfabric.dev/go-fabric/cluster/spec/basicinformation"
	bdbidef "thingfabric.dev/go-fabric/cluster/spec/bridgeddevicebasicinformation"
	colorcontroldef "thingfabric.dev/go-fabric/cluster/spec/colorcontrol"
	levelcontroldef "thingfabric.dev/go-fabric/cluster/spec/levelcontrol"
	onoffdef "thingfabric.dev/go-fabric/cluster/spec/onoff"
	"thingfabric.dev/go-fabric/datatype"
	"thingfabric.dev/go-fabric/device"
	"thingfabric.dev/go-fabric/im/subscription"
	"thingfabric.dev/go-fabric/node"
	"thingfabric.dev/go-fabric/store"
	"thingfabric.dev/go-fabric/tlv"

	"keep/internal/ewelink"
	"keep/internal/reading"
)

const fabricPath = "data/fabric.db"

// Serve advertises this hub and bridges the eWeLink switches into it.
// The setup code comes from data/matter.json. Commissioning is kept in
// data/fabric.db, so a restart does not make Home ask for the code again.
// readings is the bus: eWeLink and the caller both send on it, and one
// loop draws the tiles.
func Serve(ctx context.Context, s ewelink.Store, readings chan reading.Update) error {
	id, err := LoadOrCreate()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(fabricPath), 0700); err != nil {
		return err
	}
	// A resumed subscription pushes its old report and never sends
	// SubscribeResponse. Apple keeps that read open, so the phone stays
	// on Updating and does not ask again. Drop the rows before the node
	// loads them, and do not record new ones: the next read has to be a
	// real subscribe.
	cleared, err := dropStoredSubscriptions(fabricPath)
	if err != nil {
		return err
	}
	home := &homeReports{}
	if names := lanInterfaces(); len(names) > 0 {
		fmt.Printf("Home network: %s.\n", strings.Join(names, ", "))
	}
	n, err := newHub(ctx, id, fabricPath, home.logger())
	if err != nil {
		return err
	}
	home.attach(n.Subscriptions())
	n.Bridge().SetSubscriptionPersistence(false)
	fmt.Printf("Stored Home subscriptions cleared: %d. Home asks again on its own.\n", cleared)
	if err := adoptName(ctx, n); err != nil {
		fmt.Fprintf(os.Stderr, "bridge name: %v\n", err)
	}
	stop := func() {
		_ = n.Stop(context.WithoutCancel(ctx))
	}
	b := &bridge{store: s}
	list := accessories(s.Devices)
	for _, a := range list {
		if err := addAccessory(ctx, n, b, a); err != nil {
			stop()
			return err
		}
	}
	payload, err := n.SetupPayload()
	if err != nil {
		stop()
		return err
	}
	fmt.Printf("Setup code: %s\n", payload.Manual)
	fmt.Printf("QR: %s\n", payload.QR)
	if len(list) == 0 {
		fmt.Println("No switches to bridge yet. The hub can still be added.")
		fmt.Println("Run keep login, then keep serve again, to show the plugs.")
	} else {
		fmt.Printf("Bridging %d.\n", len(list))
		for _, a := range list {
			fmt.Printf("  %s\n", a.Name)
		}
	}
	gx := &gx{}
	if err := gx.mount(ctx, n); err != nil {
		stop()
		return err
	}
	b.gx = gx
	fmt.Println("Victron GX")
	for _, tile := range vxTiles {
		fmt.Printf("  %s\n", tile.name)
	}
	fmt.Println("Leave this running. Home app, Add Accessory, More options, then enter the setup code.")
	go b.watch(ctx, readings)
	go b.followLAN(ctx, readings)
	go b.runReadings(ctx, readings)
	go holdHomeReports(ctx, n, home)
	return n.Run(ctx)
}

// reportGate holds a new subscription's change reports until Home has
// sent SubscribeResponse. The priming report of this bridge takes about
// twenty seconds. A change that leaves on its own exchange before that
// answer is in is rejected with Matter status 0x7D, and the library then
// drops the subscription. The gate is longer than priming. The library
// caps it at the send interval, so the real wait is about two minutes
// when Home never finishes the subscribe.
//
// reportSettle is the wait after SubscribeResponse. The answer and the
// first change report cannot leave in the same instant, or Home still
// answers 0x7D. Two seconds is enough for that answer to land, and short
// enough that Home's reader is still there when the report arrives. The
// old ninety-second wait outlived that reader: the report then arrived
// to a subscription Home had already dropped.
//
// A second controller is not given a longer hold. The library stamps
// lastReport when the subscription is admitted, and DeferReports will not
// keep a hold past the send interval after that, about two minutes. Home
// answers the first data report to that controller with 0x7D once the hub
// is subscribed, and then shows the bridge unreachable. The hub is the
// peer that writes endpoint 0 cluster 42 attribute 0 (DefaultOTAProviders).
// Its node id is learned from that write. After SubscribeResponse, that
// other subscription is dropped. Release does not re-announce. The gate
// still covers priming so nothing leaves in the moment before the drop.
const (
	reportGate   = 3 * time.Minute
	reportSettle = 2 * time.Second
)

// The Apple TV writes DefaultOTAProviders here after it subscribes. The
// phone does not. The write is how the bridge tells the hub from the
// other controllers.
const (
	hubCluster   = 42
	hubAttribute = 0
)

// homeReports turns the bridge's subscribe trace into the moment the
// gate may open. The trace is debug-only. This handler keeps it off the
// log except for the subscribe itself and a status that is not Success.
// It also remembers which peer is the Home hub.
type homeReports struct {
	mu        sync.Mutex
	m         *subscription.Manager
	hub       datatype.NodeID
	peerBySrc map[string]datatype.NodeID
	missedSrc map[string]struct{}
	openedIDs map[uint32]struct{}
	// held is a subscription whose subscribe trace did not open the
	// gate because the hub was already up. The gate opens if that
	// subscription later becomes the only one reporting.
	held map[uint32]struct{}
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

// noteHub records the peer that wrote the hub's provider list. The same
// peer again is not a change.
func (h *homeReports) noteHub(id datatype.NodeID) bool {
	if h == nil || id == 0 {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.hub == id {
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

func (h *homeReports) markOpened(id uint32) {
	if h == nil || id == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.openedIDs == nil {
		h.openedIDs = map[uint32]struct{}{}
	}
	h.openedIDs[id] = struct{}{}
}

func (h *homeReports) opened(id uint32) bool {
	if h == nil || id == 0 {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.openedIDs[id]
	return ok
}

func (h *homeReports) markHeld(id uint32) {
	if h == nil || id == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.held == nil {
		h.held = map[uint32]struct{}{}
	}
	h.held[id] = struct{}{}
}

func (h *homeReports) takeHeld(id uint32) bool {
	if h == nil || id == 0 {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.held[id]; !ok {
		return false
	}
	delete(h.held, id)
	return true
}

func (h *homeReports) forget(id uint32) {
	if h == nil || id == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.openedIDs, id)
	delete(h.held, id)
}

// silenced reports whether id belongs to a controller that must not be
// sent change reports: the learned hub is subscribed, and id is not it.
func (h *homeReports) silenced(m *subscription.Manager, id uint32) bool {
	if h == nil || m == nil || id == 0 || h.hubPeer() == 0 {
		return false
	}
	sub, err := m.Get(id)
	if err != nil || sub.PeerNodeID == 0 || sub.PeerNodeID == h.hubPeer() {
		return false
	}
	for _, info := range m.Snapshot() {
		if info.PeerNodeID == h.hubPeer() {
			return true
		}
	}
	return false
}

type homeLog struct {
	next slog.Handler
	home *homeReports
	// now is the clock. Nil is time.Now. Tests set it.
	now func() time.Time
}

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
			h.home.markOpened(id)
		}
		m := h.manager()
		quiet := h.home.silenced(m, id)
		if quiet {
			h.home.markHeld(id)
		} else {
			releaseHomeReport(m, id, h.clock())
		}
		slog.New(h.next).Info("home.subscribe",
			"subscription_id", id,
			"paths", recordUint(r, "paths"),
			"event_paths", recordUint(r, "event_paths"),
			"initial_events", recordUint(r, "initial_events"),
			"min_interval", recordUint(r, "min_interval"),
			"max_interval", recordUint(r, "max_interval"),
			"quiet", quiet)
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

func (h *homeLog) manager() *subscription.Manager {
	if h == nil || h.home == nil {
		return nil
	}
	return h.home.manager()
}

// noteSubscriber remembers which address a subscription's peer used, so
// the hub write that follows on that address can be tied to the peer.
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

func (h *homeLog) clock() time.Time {
	if h != nil && h.now != nil {
		return h.now()
	}
	return time.Now()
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
	seen := map[uint32]struct{}{}
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		holdFreshSubscriptions(n.Subscriptions(), home, seen, time.Now())
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func holdFreshSubscriptions(m *subscription.Manager, home *homeReports, seen map[uint32]struct{}, now time.Time) {
	if m == nil {
		return
	}
	live := m.Snapshot()
	current := make(map[uint32]struct{}, len(live))
	for _, info := range live {
		current[info.ID] = struct{}{}
		silence := home.silenced(m, info.ID)
		_, known := seen[info.ID]
		if !known {
			seen[info.ID] = struct{}{}
		}
		sub, err := m.Get(info.ID)
		if err != nil {
			continue
		}
		// The gate has to be in place before priming ends. The engine
		// does not report a subscription that is still priming, and the
		// first pass here is during that window.
		if !known {
			sub.DeferReports(now, reportGate)
		}
		if silence && home.opened(info.ID) {
			if err := m.Release(info.ID); err != nil {
				continue
			}
			delete(seen, info.ID)
			delete(current, info.ID)
			home.forget(info.ID)
			logHome("home.quiet.release", "subscription_id", info.ID, "node_id", uint64(info.PeerNodeID))
			continue
		}
		if !silence && home.takeHeld(info.ID) {
			sub.DeferReports(now, 0)
			logHome("home.quiet.open", "subscription_id", info.ID, "node_id", uint64(info.PeerNodeID))
		}
	}
	for id := range seen {
		if _, ok := current[id]; !ok {
			delete(seen, id)
			home.forget(id)
		}
	}
}

func logHome(msg string, args ...any) {
	slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo})).Info(msg, args...)
}

// releaseHomeReport opens the gate two seconds after SubscribeResponse.
// A subscription the manager has already dropped is left alone.
func releaseHomeReport(m *subscription.Manager, id uint32, now time.Time) {
	if m == nil || id == 0 {
		return
	}
	sub, err := m.Get(id)
	if err != nil {
		return
	}
	sub.DeferReports(now, reportSettle)
}

// dropStoredSubscriptions deletes only the rows the bridge would resume.
// Fabrics, keys, and the setup code stay. A missing file is a first
// start. A file that is not this store is left alone.
func dropStoredSubscriptions(path string) (int, error) {
	if _, err := os.Stat(path); err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	db, err := store.OpenSQLite(path, "journal_mode(WAL)")
	if err != nil {
		return 0, err
	}
	defer db.Close()
	var n int
	err = db.QueryRow(`SELECT COUNT(*) FROM matter_server_subscriptions`).Scan(&n)
	if err != nil {
		if strings.Contains(err.Error(), "no such table") {
			return 0, nil
		}
		return 0, err
	}
	if n == 0 {
		return 0, nil
	}
	if _, err := db.Exec(`DELETE FROM matter_server_subscriptions`); err != nil {
		return 0, err
	}
	if _, err := db.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
		return 0, err
	}
	return n, nil
}

func newHub(ctx context.Context, id Identity, path string, logger *slog.Logger) (*node.Node, error) {
	salt := make([]byte, node.PBKDFSaltMax)
	if _, err := rand.Read(salt); err != nil {
		return nil, err
	}
	cfg := node.Config{
		Commissioning: node.Commissioning{
			Passcode:        id.Passcode,
			Discriminator:   id.Discriminator,
			PBKDFIterations: 1000,
			Salt:            salt,
		},
		ProductDescription: node.ProductDescription{
			Name:      "Keep",
			VendorID:  datatype.VendorID(id.VendorID),
			ProductID: id.ProductID,
		},
		BasicInformation: node.BasicInformation{
			VendorName:   "Keep",
			ProductName:  "Keep",
			NodeLabel:    "Keep",
			SerialNumber: "keep",
		},
		Store:  node.StorePath{Path: path},
		Logger: logger,
	}
	if names := lanInterfaces(); len(names) > 0 {
		cfg.Network.MDNS = node.MDNSResponder{Interfaces: names}
	}
	return node.New(ctx, cfg)
}

// adoptName renames a bridge that was paired while the hub was called
// HaOpen. A name written in the Home app is left as it is. The stored
// label is restored over the config, so the config alone cannot do this.
func adoptName(ctx context.Context, n *node.Node) error {
	if n == nil || n.Root() == nil || n.Root().BasicInformation == nil {
		return nil
	}
	v, ok := n.Root().BasicInformation.MatterRead(ctx, basicdef.AttrNodeLabel)
	if !ok {
		return nil
	}
	label, ok := nodeLabel(v)
	if !ok || (label != "HaOpen" && label != "haopen") {
		return nil
	}
	return n.SetNodeLabel(ctx, "Keep")
}

func nodeLabel(v any) (string, bool) {
	switch s := v.(type) {
	case string:
		return s, true
	case tlv.BoundedString:
		return s.Value, true
	default:
		return "", false
	}
}

func addAccessory(ctx context.Context, n *node.Node, b *bridge, a accessory) error {
	d, err := openAccessory(ctx, b, a)
	if err != nil {
		return err
	}
	return n.Aggregator().Add(ctx, d)
}

func openAccessory(ctx context.Context, b *bridge, a accessory) (*device.Device, error) {
	switch a.Kind {
	case kindTemp:
		return openTemperature(ctx, b, a)
	case kindHum:
		return openHumidity(ctx, b, a)
	}
	on := a.On
	decl := onoffdef.Declare{Initial: onoffdef.Patch{OnOff: &on}}
	var level levelcontroldef.Declare
	var color colorcontroldef.Declare
	var lamp *bulb
	if a.Light {
		lamp = newBulb(b, a)
		decl.Sink = lamp
		minM, maxM := uint16(coolMireds), uint16(warmMireds)
		start := warmthToMireds(lamp.ct)
		level = levelcontroldef.Declare{Ramp: lamp}
		color = colorcontroldef.Declare{
			ColorTemperatureWriter: lamp,
			Initial: colorcontroldef.Patch{
				ColorTempPhysicalMinMireds: &minM,
				ColorTempPhysicalMaxMireds: &maxM,
				ColorTemperatureMireds:     &start,
			},
		}
	} else {
		decl.Sink = sink{b: b, name: a.Name, dev: a.Device, outlet: a.Outlet}
	}
	opts := accessoryOptions(a)
	info := basicInfo(a)
	if a.Light {
		d, err := device.NewColorTemperatureLight(ctx, opts, decl, level, color, info)
		if err != nil {
			return nil, err
		}
		b.noteSwitch(a, d.Device)
		b.noteLight(a.Device.ID, lamp, d.Device)
		return d.Device, nil
	}
	var meter *plugMeter
	if b != nil && a.Device.HasTrait("power") {
		opts.DeviceTypes = []datatype.DeviceTypeID{device.ElectricalSensorID}
		meter = &plugMeter{
			b: b, id: a.Device.ID, outlet: a.Outlet,
			hasEnergy: a.Device.Meter(a.Outlet).Wh != nil,
		}
	}
	decls := []device.Declaration{decl, info}
	if meter != nil {
		decls = append(decls, device.Measurement(meter))
	}
	d, err := device.NewOnOffPlugInUnit(ctx, opts, decls...)
	if err != nil {
		return nil, err
	}
	if meter != nil {
		b.meters = append(b.meters, meter)
	}
	b.noteSwitch(a, d.Device)
	return d.Device, nil
}

func (b *bridge) noteSwitch(a accessory, d *device.Device) {
	if b == nil || d == nil {
		return
	}
	srv, ok := d.Server(onoffdef.ClusterID).(*onoff.Server)
	if !ok {
		return
	}
	b.switches = append(b.switches, switchView{id: a.Device.ID, outlet: a.Outlet, srv: srv})
}

func accessoryOptions(a accessory) device.Options {
	return device.Options{
		StableKey: device.StringKey(a.Key),
		Name:      a.Name,
		Vendor:    a.Vendor,
		DeviceKey: device.KeyOf(a.Device.ID),
	}
}

// basicInfo is what Home's detail page reads. VendorID stays unset: the
// test vendor id makes Home drop the accessory.
func basicInfo(a accessory) bdbidef.Declare {
	model := a.Model
	if model == "" {
		model = a.Name
	}
	serial := a.Serial
	if serial == "" {
		serial = clipName(a.Key)
	}
	label := a.Name
	return bdbidef.Declare{Initial: bdbidef.Patch{
		ProductName:  &model,
		ProductLabel: &label,
		SerialNumber: &serial,
	}}
}

// bridge turns a Home on/off into the eWeLink command for that channel
// and keeps the readings Home asks for.
type bridge struct {
	mu     sync.Mutex
	store  ewelink.Store
	meters []*plugMeter
	probes []*climate
	// switches are the OnOff servers Home is showing. A cloud poll writes
	// a change from the eWeLink app through them.
	switches []switchView
	// lights are the bulbs Home is showing. A brightness or warmth from
	// outside Home is written onto the slider through them.
	lights []lightView
	// quiet is the time until which an outside switch is ignored for that
	// device, because Home just sent one.
	quiet map[string]time.Time
	// poked is when a climate tile last told Home.
	poked map[string]time.Time
	// reported is the last watt reading Home was told, and when.
	reported map[string]meterMark
	// order queues Send and remember for one device. mu stays off the post,
	// so without this a later command can store an older on/off or colour.
	order map[string]*sync.Mutex
	// lanAt is when a decrypted LAN advertisement last landed for that
	// device. A cloud backup leaves a recent one alone.
	lanAt map[string]time.Time
	// lanTxt is the last advertisement body. A repeat is not reported again.
	lanTxt map[string]string
	// lanSeq is the newest advertisement sequence applied for that device.
	lanSeq map[string]int64
	// gx is the Victron tiles. Nil in a test that only bridges plugs.
	gx *gx
	// latest is the newest reading for each id. A later output can start
	// from it. Nil fields were not in that update.
	latest map[string]reading.Update
}

type switchView struct {
	id     string
	outlet int
	srv    *onoff.Server
}

type sink struct {
	b      *bridge
	name   string
	dev    ewelink.Device
	outlet int
}

func (s sink) SetOnOff(ctx context.Context, on bool) error {
	return s.b.turn(ctx, s.name, s.dev, s.outlet, on)
}

// routed is the device a command should use. Home keeps the device it
// bridged at startup, and a later LAN advertisement may have moved that
// plug onto this subnet. The caller holds the per-device order lock and
// does not hold b.mu.
func (b *bridge) routed(fallback ewelink.Device) (ewelink.Device, ewelink.Store) {
	if b == nil {
		return fallback, ewelink.Store{}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if fallback.ID != "" {
		for _, d := range b.store.Devices {
			if d.ID == fallback.ID {
				return d, b.store
			}
		}
	}
	return fallback, b.store
}

func (b *bridge) deviceOrder(id string) *sync.Mutex {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.order == nil {
		b.order = map[string]*sync.Mutex{}
	}
	m := b.order[id]
	if m == nil {
		m = &sync.Mutex{}
		b.order[id] = m
	}
	return m
}

func (b *bridge) turn(ctx context.Context, name string, dev ewelink.Device, outlet int, on bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Held until Send fails or remember returns. mu is not held across the post.
	order := b.deviceOrder(dev.ID)
	order.Lock()
	defer order.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	dev, store := b.routed(dev)
	if err := dev.Send(store, dev.SwitchPayload(on, outlet)); err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", name, err)
		return err
	}
	word := "off"
	if on {
		word = "on"
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.remember(name, dev, outlet, word)
	fmt.Printf("%s %s\n", name, word)
	return nil
}

// remember stores the channel after a command that already succeeded.
// The caller holds b.mu. An unchanged channel is not written out again,
// so a colour drag does not rewrite the account file on every step.
func (b *bridge) remember(name string, dev ewelink.Device, outlet int, word string) {
	b.holdSwitch(dev.ID)
	changed := false
	for i := range b.store.Devices {
		if b.store.Devices[i].ID != dev.ID {
			continue
		}
		d := &b.store.Devices[i]
		for len(d.Switches) <= outlet {
			d.Switches = append(d.Switches, "off")
			changed = true
		}
		if d.Switches[outlet] != word {
			d.Switches[outlet] = word
			changed = true
		}
	}
	if !changed {
		return
	}
	if err := ewelink.SaveStore(b.store); err != nil {
		fmt.Fprintf(os.Stderr, "%s switched %s, but the saved state was not updated: %v\n", name, word, err)
	}
}
