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
			if a.Device.Online {
				fmt.Printf("  %s\n", a.Name)
				continue
			}
			fmt.Printf("  %s offline\n", a.Name)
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
		// A table of one answers TableFull when Apple opens the Apple TV's fabric.
		// One minute is the longest silence granted. Apple asks for ten, and a restarted bridge is quiet until that read ends.
		Limits: node.Limits{SubscriptionMaxInterval: time.Minute},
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
	if b != nil {
		b.noteEnd(a.Device.ID, d)
	}
	// Home starts a bridged device reachable. The endpoint is assembled
	// from the value set here, so an eWeLink device the list already
	// calls offline is unreachable on the first read.
	if a.Device.ID != "" && !a.Device.Online {
		if err := d.SetReachable(ctx, false); err != nil {
			return err
		}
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

// mirrorSwitch sets the Home tile to the state the bulb already has.
// A white command turns the bulb on and does not go through OnOff, so
// the tile would stay off. Set reports the value and does not send it
// back to the bulb.
func (b *bridge) mirrorSwitch(id string, outlet int, on bool) {
	if b == nil || id == "" {
		return
	}
	b.mu.Lock()
	var srv *onoff.Server
	for _, view := range b.switches {
		if view.id == id && view.outlet == outlet {
			srv = view.srv
			break
		}
	}
	b.mu.Unlock()
	if srv != nil && srv.OnOff() != on {
		srv.Set(on)
	}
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
	// reported is the last watt reading Home was told, and when.
	reported map[string]meterMark
	// climates is the last climate Home was told, and when.
	climates map[string]climateMark
	// order queues Send and remember for one device. mu stays off the post,
	// so without this a later command can store an older on/off or colour.
	order map[string]*sync.Mutex
	// lanAt is when a decrypted LAN advertisement last landed for that
	// device. A cloud backup leaves a recent one alone.
	lanAt map[string]time.Time
	// lanTxt is the last advertisement body. The same body is applied again
	// for a reading the tile has not accepted yet.
	lanTxt map[string]string
	// lanCarry is which quantities that body held, so a repeat can refresh
	// their times without parsing it again.
	lanCarry map[string]carried
	// wantSwitch and wantLevel are a switch or a slider the last body
	// offered and the store has not accepted yet.
	wantSwitch map[string][]string
	wantLevel  map[string]owedLevel
	// lanMeter, lanClimate, and lanLevel are when a LAN body last carried
	// that quantity. A later body that omits one does not clear the time.
	lanMeter   map[string]time.Time
	lanClimate map[string]time.Time
	lanLevel   map[string]time.Time
	// storedMeter and storedClimate are when that quantity was last
	// committed from the LAN or a socket push. An older list snap stays off.
	storedMeter   map[string]time.Time
	storedClimate map[string]time.Time
	// snaps is a cloud list row waiting until apply knows the LAN is older.
	snaps map[string]cloudSnap
	// lanSeq is the newest advertisement sequence applied for that device.
	lanSeq map[string]int64
	// gx is the Victron tiles. Nil in a test that only bridges plugs.
	gx *gx
	// latest is the newest reading for each id. A later output can start
	// from it. Nil fields were not in that update.
	latest map[string]reading.Update
	// ends are the Home endpoints of one eWeLink device. A plug and its
	// temperature and humidity tiles share that device's online flag.
	// Filled while the accessories are added, then only read.
	ends map[string][]*device.Device
}

// presence is one eWeLink online flag that moved.
type presence struct {
	id string
	on bool
}

func (b *bridge) noteEnd(id string, d *device.Device) {
	if b == nil || id == "" || d == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ends == nil {
		b.ends = map[string][]*device.Device{}
	}
	b.ends[id] = append(b.ends[id], d)
}

// showOnline sets Reachable on every tile of a device whose online flag
// moved. The same value is left alone. The lock is not held across the
// Matter call.
func (b *bridge) showOnline(rows []presence) {
	if b == nil || len(rows) == 0 {
		return
	}
	type job struct {
		name string
		on   bool
		ds   []*device.Device
	}
	var jobs []job
	b.mu.Lock()
	for _, row := range rows {
		var ds []*device.Device
		for _, d := range b.ends[row.id] {
			if d != nil && d.Reachable() != row.on {
				ds = append(ds, d)
			}
		}
		if len(ds) == 0 {
			continue
		}
		name := row.id
		for _, dev := range b.store.Devices {
			if dev.ID == row.id && dev.Name != "" {
				name = dev.Name
				break
			}
		}
		jobs = append(jobs, job{name: name, on: row.on, ds: ds})
	}
	b.mu.Unlock()
	for _, j := range jobs {
		for _, d := range j.ds {
			if err := d.SetReachable(context.Background(), j.on); err != nil {
				fmt.Fprintf(os.Stderr, "%s: %v\n", j.name, err)
			}
		}
		word := "offline"
		if j.on {
			word = "online"
		}
		fmt.Printf("%s %s\n", j.name, word)
	}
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
