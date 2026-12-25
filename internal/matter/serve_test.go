package matter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	basicdef "thingfabric.dev/go-fabric/cluster/spec/basicinformation"
	colorcontroldef "thingfabric.dev/go-fabric/cluster/spec/colorcontrol"
	levelcontroldef "thingfabric.dev/go-fabric/cluster/spec/levelcontrol"
	temperaturemeasurementdef "thingfabric.dev/go-fabric/cluster/spec/temperaturemeasurement"
	"thingfabric.dev/go-fabric/contract"
	"thingfabric.dev/go-fabric/datatype"
	"thingfabric.dev/go-fabric/device"
	"thingfabric.dev/go-fabric/im"
	"thingfabric.dev/go-fabric/im/subscription"
	"thingfabric.dev/go-fabric/node"
	"thingfabric.dev/go-fabric/store"

	"keep/internal/ewelink"
	"keep/internal/reading"
)

func TestPlugPowerStaysOnThatPlug(t *testing.T) {
	servers := plugMeters(&plugMeter{hasEnergy: true}, contract.MeasurementContext{})
	if len(servers) != 3 {
		t.Fatalf("servers %d", len(servers))
	}
	got, ok := topologyFeature(servers)
	if !ok || got != 2 {
		t.Fatalf("topology feature %v ok %v", got, ok)
	}
}

func TestCloudSwitchReachesHome(t *testing.T) {
	dev := ewelink.Device{ID: "p", Name: "Plug", Switches: []string{"off"}}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev}}}
	if _, err := openAccessory(context.Background(), b, accessory{
		Key: "p/0", Name: "Plug", Vendor: "Sonoff", Outlet: 0, Device: dev,
	}); err != nil {
		t.Fatal(err)
	}
	if len(b.switches) != 1 || b.switches[0].srv.OnOff() {
		t.Fatal("expected one off switch")
	}
	b.adoptSwitches([]ewelink.Device{{ID: "p", Switches: []string{"on"}}})
	if !b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "on" {
		t.Fatalf("home %v store %v", b.switches[0].srv.OnOff(), b.store.Devices[0].Switches)
	}
	b.holdSwitch("p")
	b.adoptSwitches([]ewelink.Device{{ID: "p", Switches: []string{"off"}}})
	if !b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "on" {
		t.Fatal("a fresh home command was overwritten")
	}
}

func TestAccessoryCarriesItsName(t *testing.T) {
	a := accessory{
		Key: "abc123/0", Name: "Bedroom", Vendor: "Sonoff", Model: "B02-BL", Serial: "abc123", Light: true,
		Device: ewelink.Device{ID: "abc123", Name: "Bedroom", Product: "B02-BL"},
	}
	d, err := newNamedDevice(context.Background(), a)
	if err != nil {
		t.Fatal(err)
	}
	spec := d.Spec()
	if spec.FriendlyName != "Bedroom" {
		t.Fatalf("node label %q", spec.FriendlyName)
	}
	if spec.VendorName != "Sonoff" {
		t.Fatalf("vendor %q", spec.VendorName)
	}
	if got := spec.BridgedBasicInformation.ProductName; got == nil || *got != "B02-BL" {
		t.Fatalf("product name %v", got)
	}
	if got := spec.BridgedBasicInformation.ProductLabel; got == nil || *got != "Bedroom" {
		t.Fatalf("product label %v", got)
	}
	if got := spec.BridgedBasicInformation.SerialNumber; got == nil || *got != "abc123" {
		t.Fatalf("serial %v", got)
	}
	if d.MatterDeviceType() != device.ColorTemperatureLightID {
		t.Fatalf("device type %04x", d.MatterDeviceType())
	}
	color := colorcontroldef.Wrap(d.Server(colorcontroldef.ClusterID)).Get()
	if color.ColorTempPhysicalMinMireds != coolMireds || color.ColorTempPhysicalMaxMireds != warmMireds {
		t.Fatalf("colour range %d..%d", color.ColorTempPhysicalMinMireds, color.ColorTempPhysicalMaxMireds)
	}
	if color.ColorMode != colorcontroldef.ColorModeColorTemperatureMireds {
		t.Fatalf("colour mode %d", color.ColorMode)
	}
	if color.ColorTemperatureMireds != warmthToMireds(startWarmth) {
		t.Fatalf("colour %d", color.ColorTemperatureMireds)
	}
	level := levelcontroldef.Wrap(d.Server(levelcontroldef.ClusterID)).Get()
	if level.CurrentLevel == nil || *level.CurrentLevel != brightnessToLevel(startBrightness) {
		t.Fatalf("level %v", level.CurrentLevel)
	}
}

func newNamedDevice(ctx context.Context, a accessory) (*device.Device, error) {
	return openAccessory(ctx, &bridge{}, a)
}

func TestTemperatureAndPower(t *testing.T) {
	c := 21.4
	h := 40.0
	tempDev := ewelink.Device{ID: "probe", Name: "Dehydrator", Product: "THR320D", Celsius: &c, Humidity: &h}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{tempDev}}}
	temp := accessory{
		Key: "probe/temp", Name: "Dehydrator temperature", Vendor: "Sonoff", Model: "THR320D", Serial: "probe-t", Kind: kindTemp,
		Device: tempDev,
	}
	td, err := openAccessory(context.Background(), b, temp)
	if err != nil {
		t.Fatal(err)
	}
	if td.MatterDeviceType() != device.TemperatureSensorID {
		t.Fatalf("type %04x", td.MatterDeviceType())
	}
	if td.Server(temperaturemeasurementdef.ClusterID) != nil {
		t.Fatal("temperature server mounted before assembly")
	}
	spec := td.Spec()
	if spec.FriendlyName != "Dehydrator temperature" || spec.VendorName != "Sonoff" {
		t.Fatalf("name %q vendor %q", spec.FriendlyName, spec.VendorName)
	}
	if spec.StableKey == nil || spec.StableKey.String() != "probe/temp" {
		t.Fatalf("stable key %v", spec.StableKey)
	}
	if spec.DeviceKey != device.KeyOf("probe") {
		t.Fatal("device key")
	}
	info := spec.BridgedBasicInformation
	if info.ProductName == nil || *info.ProductName != "THR320D" || info.ProductLabel == nil || *info.ProductLabel != "Dehydrator temperature" || info.SerialNumber == nil || *info.SerialNumber != "probe-t" || info.VendorId != nil {
		t.Fatalf("basic %+v", info)
	}
	cm, ok := spec.Measurement.(*climate)
	if !ok {
		t.Fatalf("measurement %T", spec.Measurement)
	}
	if got, ok := cm.MatterFloatValue(); !ok || got != 21.4 {
		t.Fatalf("celsius %v %v", got, ok)
	}
	b.store.Devices[0].Celsius = nil
	if _, ok := cm.MatterFloatValue(); ok {
		t.Fatal("cleared temperature still observed")
	}
	again := 22.0
	b.store.Devices[0].Celsius = &again
	if got, ok := cm.MatterFloatValue(); !ok || got != 22 {
		t.Fatalf("refreshed celsius %v %v", got, ok)
	}

	hum := accessory{
		Key: "probe/hum", Name: "Dehydrator humidity", Vendor: "Sonoff", Model: "THR320D", Serial: "probe-h", Kind: kindHum,
		Device: tempDev,
	}
	hd, err := openAccessory(context.Background(), b, hum)
	if err != nil {
		t.Fatal(err)
	}
	if hd.MatterDeviceType() != device.HumiditySensorID {
		t.Fatalf("humidity type %04x", hd.MatterDeviceType())
	}
	if hd.Spec().BridgedBasicInformation.SerialNumber == nil || *hd.Spec().BridgedBasicInformation.SerialNumber != "probe-h" {
		t.Fatalf("humidity serial %v", hd.Spec().BridgedBasicInformation.SerialNumber)
	}
	hm, ok := hd.Spec().Measurement.(*climate)
	if !ok {
		t.Fatalf("humidity measurement %T", hd.Spec().Measurement)
	}
	if got, ok := hm.MatterFloatValue(); !ok || got != 40 {
		t.Fatalf("humidity %v %v", got, ok)
	}

	w, volts, amps, wh := 12.5, 230.0, 0.05, 1250.0
	dev := ewelink.Device{
		ID: "meter", Name: "River pump", Traits: []string{"switch", "power"},
		Meters: []ewelink.Meter{{Watts: &w, Volts: &volts, Amps: &amps, Wh: &wh}},
	}
	b.store.Devices = append(b.store.Devices, dev)
	plug := accessory{Key: "meter/0", Name: "River pump", Vendor: "Sonoff", Kind: kindPlug, Device: dev}
	pd, err := openAccessory(context.Background(), b, plug)
	if err != nil {
		t.Fatal(err)
	}
	if pd.MatterDeviceType() != device.OnOffPlugInUnitID {
		t.Fatalf("plug type %04x", pd.MatterDeviceType())
	}
	if !slices.Contains(pd.Spec().DeviceTypes, device.ElectricalSensorID) {
		t.Fatalf("device types %v", pd.Spec().DeviceTypes)
	}
	pm, ok := pd.Spec().Measurement.(*plugMeter)
	if !ok {
		t.Fatalf("measurement %T", pd.Spec().Measurement)
	}
	if !pm.HasEnergy() {
		t.Fatal("expected energy")
	}
	if got, ok := pm.ActivePower(); !ok || got != 12.5 {
		t.Fatalf("watts %v %v", got, ok)
	}
	if got, ok := pm.Voltage(); !ok || got != 230 {
		t.Fatalf("volts %v %v", got, ok)
	}
	if got, ok := pm.Current(); !ok || got != 50 {
		t.Fatalf("milliamps %v %v", got, ok)
	}
	if got, ok := pm.Energy(); !ok || got != 1250 {
		t.Fatalf("wh %v %v", got, ok)
	}
	if len(b.probes) != 2 || b.probes[0] != cm || b.probes[1] != hm {
		t.Fatalf("probes %v", b.probes)
	}
	if len(b.meters) != 1 || b.meters[0] != pm {
		t.Fatalf("meters %v", b.meters)
	}

	ctx := context.Background()
	n, err := newHub(ctx, Identity{
		Passcode: 20202021, Discriminator: 3840, VendorID: testVendorID, ProductID: testProductID,
	}, filepath.Join(t.TempDir(), "fabric.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	if err := addAccessory(ctx, n, b, temp); err != nil {
		t.Fatal(err)
	}
	if err := addAccessory(ctx, n, b, plug); err != nil {
		t.Fatal(err)
	}
	if len(b.meters) != 2 || b.meters[1] == pm || !b.meters[1].HasEnergy() {
		t.Fatal("assembled plug lost its energy counter")
	}

	pump := &b.store.Devices[len(b.store.Devices)-1]
	pump.Meters[0].Wh = nil
	if !pm.HasEnergy() || !b.meters[1].HasEnergy() {
		t.Fatal("energy dropped after construction")
	}
	if v, ok := pm.Energy(); ok {
		t.Fatalf("cleared wh still %v", v)
	}
	changed := 7.0
	pump.Meters[0].Watts = &changed
	if got, ok := pm.ActivePower(); !ok || got != 7 {
		t.Fatalf("watts followed %v %v", got, ok)
	}

	wattsOnly := 8.0
	plain := ewelink.Device{
		ID: "plain", Name: "Lamp", Traits: []string{"switch", "power"},
		Meters: []ewelink.Meter{{Watts: &wattsOnly, Amps: &amps}},
	}
	b.store.Devices = append(b.store.Devices, plain)
	plainA := accessory{Key: "plain/0", Name: "Lamp", Vendor: "Sonoff", Kind: kindPlug, Device: plain}
	qd, err := openAccessory(context.Background(), b, plainA)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(qd.Spec().DeviceTypes, device.ElectricalSensorID) {
		t.Fatalf("plain device types %v", qd.Spec().DeviceTypes)
	}
	qm, ok := qd.Spec().Measurement.(*plugMeter)
	if !ok {
		t.Fatalf("plain measurement %T", qd.Spec().Measurement)
	}
	if qm.HasEnergy() {
		t.Fatal("energy without a counter")
	}
	if got, ok := qm.ActivePower(); !ok || got != 8 {
		t.Fatalf("plain watts %v %v", got, ok)
	}
	if got, ok := qm.Current(); !ok || got != 50 {
		t.Fatalf("plain milliamps %v %v", got, ok)
	}
	if v, ok := qm.Voltage(); ok {
		t.Fatalf("volts %v", v)
	}
	if v, ok := qm.Energy(); ok {
		t.Fatalf("wh %v", v)
	}
	if v, ok := qm.Frequency(); ok {
		t.Fatalf("hz %v", v)
	}
	later := 10.0
	b.store.Devices[len(b.store.Devices)-1].Meters[0].Wh = &later
	if qm.HasEnergy() {
		t.Fatal("energy appeared after construction")
	}

	zero := 0.0
	zeroWatts := 1.0
	zdev := ewelink.Device{
		ID: "zero", Name: "Zero", Traits: []string{"switch", "power"},
		Meters: []ewelink.Meter{{Watts: &zeroWatts, Wh: &zero}},
	}
	b.store.Devices = append(b.store.Devices, zdev)
	zd, err := openAccessory(context.Background(), b, accessory{
		Key: "zero/0", Name: "Zero", Vendor: "Sonoff", Kind: kindPlug, Device: zdev,
	})
	if err != nil {
		t.Fatal(err)
	}
	zm, ok := zd.Spec().Measurement.(*plugMeter)
	if !ok || !zm.HasEnergy() {
		t.Fatal("a zero counter is still a counter")
	}
	if got, ok := zm.Energy(); !ok || got != 0 {
		t.Fatalf("zero wh %v %v", got, ok)
	}

	cw0, cw1, cwh := 9.0, 3.5, 80.0
	dual := ewelink.Device{
		ID: "dual", Name: "Outside", Traits: []string{"switch", "power"},
		Meters: []ewelink.Meter{{Watts: &cw0, Wh: &cwh}, {Watts: &cw1}},
	}
	b.store.Devices = append(b.store.Devices, dual)
	d0, err := openAccessory(context.Background(), b, accessory{
		Key: "dual/0", Name: "Outside 1", Vendor: "Sonoff", Kind: kindPlug, Outlet: 0, Device: dual,
	})
	if err != nil {
		t.Fatal(err)
	}
	d1, err := openAccessory(context.Background(), b, accessory{
		Key: "dual/1", Name: "Outside 2", Vendor: "Sonoff", Kind: kindPlug, Outlet: 1, Device: dual,
	})
	if err != nil {
		t.Fatal(err)
	}
	m0, ok := d0.Spec().Measurement.(*plugMeter)
	if !ok || !m0.HasEnergy() {
		t.Fatal("channel 0 energy")
	}
	m1, ok := d1.Spec().Measurement.(*plugMeter)
	if !ok || m1.HasEnergy() {
		t.Fatal("channel 1 energy")
	}
	if got, ok := m0.ActivePower(); !ok || got != 9 {
		t.Fatalf("channel 0 watts %v %v", got, ok)
	}
	if got, ok := m1.ActivePower(); !ok || got != 3.5 {
		t.Fatalf("channel 1 watts %v %v", got, ok)
	}
	grew := 1.0
	b.store.Devices[len(b.store.Devices)-1].Meters[1].Wh = &grew
	if m1.HasEnergy() {
		t.Fatal("channel 1 energy appeared after construction")
	}
}

func TestNotifyDoesNotHoldTheBridgeLock(t *testing.T) {
	w := 3.0
	dev := ewelink.Device{ID: "m", Meters: []ewelink.Meter{{Watts: &w}}}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev}}}
	m := &plugMeter{b: b, id: "m"}
	got := make(chan float64, 1)
	m.OnMatterValueChanged(func() {
		v, ok := m.ActivePower()
		if !ok {
			got <- -1
			return
		}
		got <- v
	})
	go m.poke()
	select {
	case v := <-got:
		if v != 3 {
			t.Fatalf("watts %v", v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("notify deadlocked")
	}
}

func TestDropStoredSubscriptionsKeepsTheFabric(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "fabric.db")
	db, err := store.OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := store.Apply(ctx, db); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO matter_settings (key, value) VALUES ('keep', 'paired')`); err != nil {
		t.Fatal(err)
	}
	if err := store.New(db).SaveServerSubscription(ctx, 1419423432, 1, 538561921, []byte("resume")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	n, err := dropStoredSubscriptions(path)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("cleared %d, want 1", n)
	}

	db, err = store.OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := store.New(db).LoadServerSubscriptions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 0 {
		t.Fatalf("subscriptions left %d", len(rows))
	}
	var value string
	if err := db.QueryRow(`SELECT value FROM matter_settings WHERE key = 'keep'`).Scan(&value); err != nil {
		t.Fatal(err)
	}
	if value != "paired" {
		t.Fatalf("setting %q", value)
	}
	again, err := dropStoredSubscriptions(path)
	if err != nil || again != 0 {
		t.Fatalf("second clear %d %v", again, err)
	}
}

func TestDropStoredSubscriptionsMissingFile(t *testing.T) {
	n, err := dropStoredSubscriptions(filepath.Join(t.TempDir(), "missing.db"))
	if err != nil || n != 0 {
		t.Fatalf("missing %d %v", n, err)
	}
}

func TestDropStoredSubscriptionsIgnoresAStrangerFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fabric.db")
	db, err := store.OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	n, err := dropStoredSubscriptions(path)
	if err != nil || n != 0 {
		t.Fatalf("stranger %d %v", n, err)
	}
}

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
	holdFreshSubscriptions(m, nil, map[uint32]struct{}{}, now)
	m.OnAttributeChanged(path)
	primed := now.Add(20 * time.Second)
	sub.EndPriming(primed)
	m.Tick(context.Background(), primed.Add(time.Second))
	if reports != 0 {
		t.Fatalf("reports %d while the gate holds, want 0", reports)
	}
	releaseHomeReport(m, sub.ID, primed)
	m.Tick(context.Background(), primed.Add(time.Second))
	if reports != 0 {
		t.Fatalf("reports %d inside the settle, want 0", reports)
	}
	m.Tick(context.Background(), primed.Add(reportSettle))
	if reports != 1 {
		t.Fatalf("reports %d once Home has the subscribe answer, want 1", reports)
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
	holdFreshSubscriptions(m, home, map[uint32]struct{}{}, now)
	m.OnAttributeChanged(path)
	primed := now.Add(20 * time.Second)
	sub.EndPriming(primed)

	var buf bytes.Buffer
	h := &homeLog{
		next: slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}),
		home: home,
		now:  func() time.Time { return primed },
	}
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
	if !strings.Contains(buf.String(), "home.subscribe") || !strings.Contains(buf.String(), "max_interval=600") || !strings.Contains(buf.String(), "event_paths=1") || !strings.Contains(buf.String(), "initial_events=2") {
		t.Fatalf("log %q", buf.String())
	}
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

func TestSecondControllerReportsUntilTheHubIsKnown(t *testing.T) {
	m := subscription.NewManager(subscription.Config{}, nil)
	var phone, other int
	m.SetReportSender(func(_ context.Context, sub *subscription.Subscription, _ subscription.Report) subscription.ReportOutcome {
		switch sub.PeerNodeID {
		case 20:
			phone++
		default:
			other++
		}
		return subscription.Sent
	})
	path := onOffPath()
	first := subscribePeer(t, m, 20, 1, path)
	second := subscribePeer(t, m, 30, 2, path)
	now := time.Now()
	home := &homeReports{}
	home.attach(m)
	seen := map[uint32]struct{}{}
	holdFreshSubscriptions(m, home, seen, now)
	m.OnAttributeChanged(path)
	primed := now.Add(20 * time.Second)
	first.EndPriming(primed)
	second.EndPriming(primed)
	h := homeLogger(home, primed, &bytes.Buffer{})
	noteSubscribe(t, h, first.ID, "10.3.1.115:1")
	noteSubscribe(t, h, second.ID, "10.3.1.117:1")
	m.Tick(context.Background(), primed.Add(reportSettle))
	if phone != 1 || other != 1 {
		t.Fatalf("phone %d other %d, want one report each while no hub is known", phone, other)
	}
}

func TestHubHoldsTheOtherController(t *testing.T) {
	m := subscription.NewManager(subscription.Config{}, nil)
	var hubReports, phoneReports int
	m.SetReportSender(func(_ context.Context, sub *subscription.Subscription, _ subscription.Report) subscription.ReportOutcome {
		switch sub.PeerNodeID {
		case 10:
			hubReports++
		case 20:
			phoneReports++
		}
		return subscription.Sent
	})
	path := onOffPath()
	home := &homeReports{}
	home.attach(m)
	if !home.noteHub(10) {
		t.Fatal("hub")
	}
	now := time.Now()
	seen := map[uint32]struct{}{}
	hub := subscribePeer(t, m, 10, 1, path)
	holdFreshSubscriptions(m, home, seen, now)
	phone := subscribePeer(t, m, 20, 2, path)
	holdFreshSubscriptions(m, home, seen, now)
	m.OnAttributeChanged(path)
	primed := now.Add(20 * time.Second)
	hub.EndPriming(primed)
	phone.EndPriming(primed)
	h := homeLogger(home, primed, &bytes.Buffer{})
	noteSubscribe(t, h, hub.ID, "10.3.1.121:1")
	var buf bytes.Buffer
	h.next = slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})
	noteSubscribe(t, h, phone.ID, "10.3.1.115:1")
	if !strings.Contains(buf.String(), "quiet=true") {
		t.Fatalf("log %q", buf.String())
	}
	m.Tick(context.Background(), primed.Add(time.Second))
	if hubReports != 0 || phoneReports != 0 {
		t.Fatalf("inside settle hub %d phone %d", hubReports, phoneReports)
	}
	m.Tick(context.Background(), primed.Add(reportSettle))
	if hubReports != 1 || phoneReports != 0 {
		t.Fatalf("after settle hub %d phone %d", hubReports, phoneReports)
	}
	holdFreshSubscriptions(m, home, seen, primed.Add(reportSettle))
	left := m.Snapshot()
	if len(left) != 1 || left[0].ID != hub.ID {
		t.Fatalf("subscriptions %+v, want only the hub", left)
	}
	m.Tick(context.Background(), primed.Add(time.Hour))
	if phoneReports != 0 {
		t.Fatalf("phone reports %d after it was dropped", phoneReports)
	}
}

func TestHubDropsAControllerThatAlreadyReports(t *testing.T) {
	m := subscription.NewManager(subscription.Config{}, nil)
	var hubReports, phoneReports int
	m.SetReportSender(func(_ context.Context, sub *subscription.Subscription, _ subscription.Report) subscription.ReportOutcome {
		switch sub.PeerNodeID {
		case 10:
			hubReports++
		case 20:
			phoneReports++
		}
		return subscription.Sent
	})
	path := onOffPath()
	home := &homeReports{}
	home.attach(m)
	now := time.Now()
	seen := map[uint32]struct{}{}
	phone := subscribePeer(t, m, 20, 2, path)
	holdFreshSubscriptions(m, home, seen, now)
	m.OnAttributeChanged(path)
	primed := now.Add(20 * time.Second)
	phone.EndPriming(primed)
	h := homeLogger(home, primed, &bytes.Buffer{})
	noteSubscribe(t, h, phone.ID, "10.3.1.115:1")
	m.Tick(context.Background(), primed.Add(reportSettle))
	if phoneReports != 1 {
		t.Fatalf("phone %d before the hub, want 1", phoneReports)
	}
	if !home.noteHub(10) {
		t.Fatal("hub")
	}
	hub := subscribePeer(t, m, 10, 1, path)
	holdFreshSubscriptions(m, home, seen, primed)
	left := m.Snapshot()
	if len(left) != 1 || left[0].ID != hub.ID {
		t.Fatalf("subscriptions %+v, want only the hub", left)
	}
	hub.EndPriming(primed)
	noteSubscribe(t, h, hub.ID, "10.3.1.121:1")
	m.OnAttributeChanged(path)
	m.Tick(context.Background(), primed.Add(reportSettle))
	if phoneReports != 1 || hubReports != 1 {
		t.Fatalf("phone %d hub %d after the phone was dropped", phoneReports, hubReports)
	}
}

func TestPhoneReportsIfTheHubLeavesBeforeTheDrop(t *testing.T) {
	m := subscription.NewManager(subscription.Config{}, nil)
	var phoneReports int
	m.SetReportSender(func(_ context.Context, sub *subscription.Subscription, _ subscription.Report) subscription.ReportOutcome {
		if sub.PeerNodeID == 20 {
			phoneReports++
		}
		return subscription.Sent
	})
	path := onOffPath()
	home := &homeReports{}
	home.attach(m)
	home.noteHub(10)
	now := time.Now()
	seen := map[uint32]struct{}{}
	hub := subscribePeer(t, m, 10, 1, path)
	holdFreshSubscriptions(m, home, seen, now)
	phone := subscribePeer(t, m, 20, 2, path)
	holdFreshSubscriptions(m, home, seen, now)
	m.OnAttributeChanged(path)
	primed := now.Add(20 * time.Second)
	hub.EndPriming(primed)
	phone.EndPriming(primed)
	h := homeLogger(home, primed, &bytes.Buffer{})
	noteSubscribe(t, h, hub.ID, "10.3.1.121:1")
	noteSubscribe(t, h, phone.ID, "10.3.1.115:1")
	if err := m.Close(hub.ID); err != nil {
		t.Fatal(err)
	}
	holdFreshSubscriptions(m, home, seen, primed)
	m.Tick(context.Background(), primed)
	if phoneReports != 1 {
		t.Fatalf("phone reports %d after the hub left during subscribe, want 1", phoneReports)
	}
	if _, err := m.Get(phone.ID); err != nil {
		t.Fatal(err)
	}
}

func TestOTAWriteNamesTheHub(t *testing.T) {
	m := subscription.NewManager(subscription.Config{}, nil)
	m.SetReportSender(func(context.Context, *subscription.Subscription, subscription.Report) subscription.ReportOutcome {
		return subscription.Sent
	})
	home := &homeReports{}
	home.attach(m)
	path := onOffPath()
	hub := subscribePeer(t, m, 10, 1, path)
	var buf bytes.Buffer
	h := homeLogger(home, time.Now(), &buf)
	noteSubscribe(t, h, hub.ID, "10.3.1.121:56116")
	if home.hubPeer() != 0 {
		t.Fatalf("hub %d before the write", home.hubPeer())
	}
	write := func(cluster datatype.ClusterID) {
		t.Helper()
		rec := slog.NewRecord(time.Now(), slog.LevelWarn, "matter.tx.im.write_status", 0)
		rec.AddAttrs(
			slog.String("src", "10.3.1.121:56116"),
			slog.Any("endpoint", datatype.EndpointNumber(0)),
			slog.Any("cluster", cluster),
			slog.Any("attribute", datatype.AttributeID(0)),
		)
		if err := h.Handle(context.Background(), rec); err != nil {
			t.Fatal(err)
		}
	}
	write(6)
	if home.hubPeer() != 0 {
		t.Fatalf("hub %d from a different cluster", home.hubPeer())
	}
	buf.Reset()
	write(hubCluster)
	if home.hubPeer() != 10 {
		t.Fatalf("hub %d", home.hubPeer())
	}
	if !strings.Contains(buf.String(), "home.hub") || !strings.Contains(buf.String(), "node_id=10") {
		t.Fatalf("log %q", buf.String())
	}
	buf.Reset()
	write(hubCluster)
	if strings.Contains(buf.String(), "home.hub") {
		t.Fatalf("repeat log %q", buf.String())
	}
}

func TestHubDropsEveryOtherController(t *testing.T) {
	m := subscription.NewManager(subscription.Config{}, nil)
	m.SetReportSender(func(context.Context, *subscription.Subscription, subscription.Report) subscription.ReportOutcome {
		return subscription.Sent
	})
	path := onOffPath()
	home := &homeReports{}
	home.attach(m)
	home.noteHub(10)
	now := time.Now()
	seen := map[uint32]struct{}{}
	hub := subscribePeer(t, m, 10, 1, path)
	holdFreshSubscriptions(m, home, seen, now)
	first := subscribePeer(t, m, 20, 2, path)
	holdFreshSubscriptions(m, home, seen, now)
	second := subscribePeer(t, m, 20, 3, path)
	holdFreshSubscriptions(m, home, seen, now)
	primed := now.Add(20 * time.Second)
	hub.EndPriming(primed)
	first.EndPriming(primed)
	second.EndPriming(primed)
	h := homeLogger(home, primed, &bytes.Buffer{})
	noteSubscribe(t, h, hub.ID, "10.3.1.121:1")
	noteSubscribe(t, h, first.ID, "10.3.1.115:1")
	noteSubscribe(t, h, second.ID, "10.3.1.115:2")
	holdFreshSubscriptions(m, home, seen, primed)
	var ids []uint32
	for _, info := range m.Snapshot() {
		ids = append(ids, info.ID)
	}
	if len(ids) != 1 || ids[0] != hub.ID {
		t.Fatalf("subscriptions %v, want only the hub", ids)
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

func homeLogger(home *homeReports, now time.Time, buf *bytes.Buffer) *homeLog {
	return &homeLog{
		next: slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelInfo}),
		home: home,
		now:  func() time.Time { return now },
	}
}

func noteSubscribe(t *testing.T, h *homeLog, id uint32, src string) {
	t.Helper()
	rec := slog.NewRecord(h.clock(), slog.LevelDebug, "matter.rx.im.subscribe", 0)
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

func TestSubscriptionAndPoll(t *testing.T) {
	w := 3.0
	c := 18.0
	dev := ewelink.Device{ID: "m", Celsius: &c, Meters: []ewelink.Meter{{Watts: &w}}}
	b := &bridge{store: ewelink.Store{Region: "nope", AT: "token", Devices: []ewelink.Device{dev}}}
	m := &plugMeter{b: b, id: "m"}
	var first, second int
	stop := m.OnMatterValueChanged(func() { first++ })
	m.OnMatterValueChanged(func() { second++ })
	stop()
	stop()
	m.poke()
	if first != 0 || second != 1 {
		t.Fatalf("callbacks %d %d", first, second)
	}

	probe := &climate{b: b, id: "m", class: contract.MeasurementTemperature}
	b.probes = []*climate{probe}
	var polls int
	probe.OnMatterValueChanged(func() { polls++ })
	if got := b.absorbCloud(ewelink.CloudPush{ID: "missing", Params: json.RawMessage(`{"currentTemperature":"1"}`)}); len(got) != 0 || polls != 0 {
		t.Fatalf("unknown push %d notified %d", len(got), polls)
	}
	if b.store.Devices[0].Celsius == nil || *b.store.Devices[0].Celsius != 18 {
		t.Fatalf("celsius %v", b.store.Devices[0].Celsius)
	}
	got := b.absorbCloud(ewelink.CloudPush{ID: "m", Params: json.RawMessage(`{"currentTemperature":"19"}`)})
	if polls != 0 {
		t.Fatalf("absorb notified %d", polls)
	}
	if b.store.Devices[0].Celsius == nil || *b.store.Devices[0].Celsius != 19 {
		t.Fatalf("celsius %v", b.store.Devices[0].Celsius)
	}
	b.deliver(got)
	if polls != 1 {
		t.Fatalf("deliver notified %d", polls)
	}

	returned := func(br *bridge) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			br.watch(context.Background(), make(chan reading.Update, 1))
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("watch blocked")
		}
	}
	returned(&bridge{store: ewelink.Store{AT: "token"}})
	returned(&bridge{meters: []*plugMeter{m}})
}

func TestInstallListKeepsFreshLAN(t *testing.T) {
	t.Chdir(t.TempDir())
	here := 18.0
	cloud := 30.0
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{
		{ID: "lan", Celsius: &here, Route: ewelink.RouteLAN, IP: "10.1.1.1", Switches: []string{"on"}},
		{ID: "far", Route: ewelink.RouteCloud, Online: true, Switches: []string{"off"}},
	}}}
	b.lanAt = map[string]time.Time{"lan": time.Now()}
	got := b.installList(ewelink.Store{APIKey: "user", Devices: []ewelink.Device{
		{ID: "lan", Celsius: &cloud, Route: ewelink.RouteCloud, Switches: []string{"off"}},
		{ID: "far", Celsius: &cloud, Route: ewelink.RouteCloud, Online: true, Switches: []string{"on"}},
		{ID: "new", Name: "Shed", Route: ewelink.RouteCloud},
	}})
	if b.store.APIKey != "user" || len(b.store.Devices) != 3 {
		t.Fatalf("store %+v", b.store.Devices)
	}
	lan := b.store.Devices[0]
	if lan.IP != "10.1.1.1" || lan.Route != ewelink.RouteLAN || lan.Switches[0] != "on" {
		t.Fatalf("lan %+v", lan)
	}
	if lan.Celsius == nil || *lan.Celsius != 18 {
		t.Fatalf("lan celsius %v", lan.Celsius)
	}
	if b.store.Devices[1].Celsius == nil || *b.store.Devices[1].Celsius != 30 {
		t.Fatalf("far celsius %v", b.store.Devices[1].Celsius)
	}
	var sawFar, sawLAN bool
	for _, u := range got {
		if u.ID == "lan" {
			sawLAN = true
		}
		if u.ID == "far" && u.Switch != nil && *u.Switch {
			sawFar = true
		}
	}
	if sawLAN || !sawFar {
		t.Fatalf("updates %+v", got)
	}
	saved, err := ewelink.LoadStore()
	if err != nil {
		t.Fatal(err)
	}
	if saved.Devices[0].Route != ewelink.RouteLAN || saved.Devices[0].Celsius == nil || *saved.Devices[0].Celsius != 18 {
		t.Fatalf("saved %+v", saved.Devices[0])
	}
}

func TestCloudPushLeavesFreshLAN(t *testing.T) {
	c := 18.0
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{{
		ID: "d", Celsius: &c, Route: ewelink.RouteLAN, Switches: []string{"off"},
	}}}}
	got := b.absorbCloud(ewelink.CloudPush{ID: "d", Params: json.RawMessage(`{"switch":"on","currentTemperature":"21"}`)})
	if len(got) != 2 {
		t.Fatalf("%d updates", len(got))
	}
	var sawSwitch, sawClimate bool
	for _, u := range got {
		if u.Cloud.IsZero() {
			t.Fatal("cloud push was not stamped")
		}
		if u.Switch != nil && *u.Switch {
			sawSwitch = true
		}
		if u.Climate != nil && u.Climate.Celsius != nil && *u.Climate.Celsius == 21 {
			sawClimate = true
		}
	}
	if !sawSwitch || !sawClimate {
		t.Fatalf("%+v", got)
	}
	if b.store.Devices[0].Switches[0] != "off" {
		t.Fatal("switch was stored before Home adopted it")
	}
	if b.store.Devices[0].Celsius == nil || *b.store.Devices[0].Celsius != 21 {
		t.Fatalf("celsius %v", b.store.Devices[0].Celsius)
	}
	b.lanAt = map[string]time.Time{"d": time.Now()}
	n := 30.0
	b.store.Devices[0].Celsius = &n
	on := true
	b.store.Devices[0].Online = on
	if extra := b.absorbCloud(ewelink.CloudPush{ID: "d", Params: json.RawMessage(`{"switch":"off","currentTemperature":"1"}`)}); len(extra) != 0 {
		t.Fatalf("fresh lan accepted %d", len(extra))
	}
	if *b.store.Devices[0].Celsius != 30 || b.store.Devices[0].Switches[0] != "off" {
		t.Fatalf("%+v", b.store.Devices[0])
	}
	off := false
	if extra := b.absorbCloud(ewelink.CloudPush{ID: "d", Online: &off}); len(extra) != 0 || b.store.Devices[0].Online {
		t.Fatal("presence")
	}
}

func TestOneDeviceSendsInOrder(t *testing.T) {
	// remember writes the account file after a successful send.
	t.Chdir(t.TempDir())

	const key = "test-device-key"
	release := make(chan struct{})
	var once sync.Once
	letGo := func() { once.Do(func() { close(release) }) }

	arrived := make(chan ewelink.Payload, 4)
	var mu sync.Mutex
	var n int
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, err := lanWhite(r, key)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		n++
		held := n == 1
		mu.Unlock()
		arrived <- p
		if held {
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"error":0}`))
	}))
	srv.Listener = ln
	srv.Start()
	// Cleanup is last-in first-out. Release the handler before Close waits for it.
	t.Cleanup(srv.Close)
	t.Cleanup(letGo)

	host, portStr, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatal(err)
	}
	celsius := 18.5
	lampDev := ewelink.Device{
		ID: "lamp", Name: "Lamp", Traits: []string{"light"},
		Switches: []string{"off"}, Route: ewelink.RouteLAN,
		Key: key, IP: host, Port: port, Celsius: &celsius,
	}
	other := ewelink.Device{ID: "other", Name: "Other"}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{lampDev, other}}}
	lamp := &bulb{b: b, name: "Lamp", dev: lampDev, br: startBrightness, ct: startWarmth}
	probe := &climate{b: b, id: lampDev.ID, class: contract.MeasurementTemperature}

	brightDone := make(chan error, 1)
	go func() {
		brightDone <- lamp.apply(context.Background(), 40, true, 0, false)
	}()
	var first ewelink.Payload
	select {
	case first = <-arrived:
	case <-time.After(2 * time.Second):
		t.Fatal("brightness post did not arrive")
	}

	colourDone := make(chan error, 1)
	go func() {
		colourDone <- lamp.apply(context.Background(), 0, false, 80, true)
	}()
	otherDone := make(chan error, 1)
	go func() {
		otherDone <- b.turn(context.Background(), "Other", other, 0, true)
	}()
	readDone := make(chan float64, 1)
	go func() {
		v, ok := probe.MatterFloatValue()
		if !ok {
			readDone <- -1
			return
		}
		readDone <- v
	}()

	// postLAN abandons a try after 5s, so this stays inside the first try.
	select {
	case p := <-arrived:
		t.Fatalf("colour posted while brightness was still in flight: %+v", p.White)
	case <-time.After(500 * time.Millisecond):
	}
	select {
	case err := <-otherDone:
		if err == nil || !strings.Contains(err.Error(), "no route") {
			t.Fatalf("other device: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("another device waited on the held post")
	}
	select {
	case v := <-readDone:
		if v != celsius {
			t.Fatalf("reading %v", v)
		}
	case <-time.After(time.Second):
		t.Fatal("a sensor read waited on the held post")
	}

	letGo()
	for _, done := range []<-chan error{brightDone, colourDone} {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("command stayed blocked after the response")
		}
	}
	var second ewelink.Payload
	select {
	case second = <-arrived:
	case <-time.After(2 * time.Second):
		t.Fatal("colour post did not arrive")
	}
	if first.White == nil || first.White.Br != 40 || first.White.Ct != startWarmth {
		t.Fatalf("brightness post %+v", first.White)
	}
	if second.White == nil || second.White.Br != 40 || second.White.Ct != 80 {
		t.Fatalf("colour post %+v, want brightness 40 stored by the first command", second.White)
	}
	if lamp.br != 40 || lamp.ct != 80 {
		t.Fatalf("bulb %d %d", lamp.br, lamp.ct)
	}
	if b.store.Devices[0].Switches[0] != "on" {
		t.Fatalf("switch %v", b.store.Devices[0].Switches)
	}
}

func lanWhite(r *http.Request, key string) (ewelink.Payload, error) {
	b, err := io.ReadAll(io.LimitReader(r.Body, 1<<16))
	if err != nil {
		return ewelink.Payload{}, err
	}
	var env struct {
		Data string `json:"data"`
		IV   string `json:"iv"`
	}
	if err := json.Unmarshal(b, &env); err != nil {
		return ewelink.Payload{}, err
	}
	plain := ewelink.DecryptTXT(ewelink.Found{Raw: env.Data, IV: env.IV}, key)
	if plain == "" {
		return ewelink.Payload{}, fmt.Errorf("undecryptable post")
	}
	var p ewelink.Payload
	if err := json.Unmarshal([]byte(plain), &p); err != nil {
		return ewelink.Payload{}, err
	}
	return p, nil
}

func TestNodeAcceptsStoredIdentity(t *testing.T) {
	id := Identity{
		Passcode:      20202021,
		Discriminator: 3840,
		VendorID:      testVendorID,
		ProductID:     testProductID,
	}
	ctx := context.Background()
	n, err := newHub(ctx, id, filepath.Join(t.TempDir(), "fabric.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	a := accessory{
		Key: "dev/0", Name: "Bedroom", Outlet: 0, On: true, Light: true,
		Device: ewelink.Device{ID: "dev", Name: "Bedroom", Route: ewelink.RouteLAN},
	}
	if err := addAccessory(ctx, n, &bridge{}, a); err != nil {
		t.Fatal(err)
	}
	p, err := n.SetupPayload()
	if err != nil {
		t.Fatal(err)
	}
	if p.Passcode != id.Passcode || p.Discriminator != id.Discriminator || p.QR == "" || p.Manual == "" {
		t.Fatalf("%+v", p)
	}
}

func TestOldBridgeNameBecomesKeep(t *testing.T) {
	id := Identity{
		Passcode:      20202021,
		Discriminator: 3840,
		VendorID:      testVendorID,
		ProductID:     testProductID,
	}
	path := filepath.Join(t.TempDir(), "fabric.db")
	ctx := context.Background()
	n, err := newHub(ctx, id, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.SetNodeLabel(ctx, "HaOpen"); err != nil {
		t.Fatal(err)
	}
	if err := n.Stop(ctx); err != nil {
		t.Fatal(err)
	}

	n, err = newHub(ctx, id, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := readNodeLabel(t, n); got != "HaOpen" {
		t.Fatalf("stored label %q", got)
	}
	if err := adoptName(ctx, n); err != nil {
		t.Fatal(err)
	}
	if got := readNodeLabel(t, n); got != "Keep" {
		t.Fatalf("renamed label %q", got)
	}
	if err := n.SetNodeLabel(ctx, "House"); err != nil {
		t.Fatal(err)
	}
	if err := n.Stop(ctx); err != nil {
		t.Fatal(err)
	}

	n, err = newHub(ctx, id, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	if err := adoptName(ctx, n); err != nil {
		t.Fatal(err)
	}
	if got := readNodeLabel(t, n); got != "House" {
		t.Fatalf("custom label %q", got)
	}
}

func readNodeLabel(t *testing.T, n *node.Node) string {
	t.Helper()
	v, ok := n.Root().BasicInformation.MatterRead(context.Background(), basicdef.AttrNodeLabel)
	if !ok {
		t.Fatal("node label missing")
	}
	label, ok := nodeLabel(v)
	if !ok {
		t.Fatalf("node label %T", v)
	}
	return label
}
