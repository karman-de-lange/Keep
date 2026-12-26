package matter

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"thingfabric.dev/go-fabric/cluster/levelcontrol"
	colorcontroldef "thingfabric.dev/go-fabric/cluster/spec/colorcontrol"
	levelcontroldef "thingfabric.dev/go-fabric/cluster/spec/levelcontrol"
	"thingfabric.dev/go-fabric/contract"
	"thingfabric.dev/go-fabric/device"

	"keep/internal/ewelink"
	"keep/internal/reading"
)

func TestLANAdvertisementReachesHome(t *testing.T) {
	dev := ewelink.Device{
		ID: "p", Name: "Plug", UIID: 190, Key: "k",
		Route: ewelink.RouteCloud, Channels: 1,
		Traits:   []string{"switch", "power", "temperature"},
		Switches: []string{"off"},
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev}}}
	if _, err := openAccessory(context.Background(), b, accessory{
		Key: "p/0", Name: "Plug", Vendor: "Sonoff", Outlet: 0, Device: dev,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := openAccessory(context.Background(), b, accessory{
		Key: "p/temp", Name: "Plug temperature", Vendor: "Sonoff", Kind: kindTemp, Device: dev,
	}); err != nil {
		t.Fatal(err)
	}
	var powerN, climateN int
	b.meters[0].OnMatterValueChanged(func() { powerN++ })
	b.probes[0].OnMatterValueChanged(func() { climateN++ })

	plain := `{"switch":"on","power":200,"currentTemperature":"21.5"}`
	found := ewelink.Found{IP: "10.3.1.118", Port: 8081, Raw: "body", IV: "iv"}
	b.deliver(b.absorbPlain("p", found, plain))

	if !b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "on" {
		t.Fatalf("switch home %v store %v", b.switches[0].srv.OnOff(), b.store.Devices[0].Switches)
	}
	watts := b.store.Devices[0].Meter(0).Watts
	if watts == nil || *watts != 2 {
		t.Fatalf("watts %v", watts)
	}
	if powerN != 1 {
		t.Fatalf("power notifications %d", powerN)
	}
	celsius := b.store.Devices[0].Celsius
	if celsius == nil || *celsius != 21.5 || climateN != 1 {
		t.Fatalf("celsius %v notifications %d", celsius, climateN)
	}
	if b.store.Devices[0].Route != ewelink.RouteLAN || b.store.Devices[0].IP != "10.3.1.118" {
		t.Fatalf("route %s %s", b.store.Devices[0].Route, b.store.Devices[0].IP)
	}
	got := b.latest["p"]
	if got.Switch == nil || !*got.Switch || got.Power == nil || got.Power.Watts == nil || *got.Power.Watts != 2 {
		t.Fatalf("latest switch %v power %v", got.Switch, got.Power)
	}
	if got.Climate == nil || got.Climate.Celsius == nil || *got.Climate.Celsius != 21.5 {
		t.Fatalf("latest climate %v", got.Climate)
	}

	again := b.absorbPlain("p", found, plain)
	if len(again) != 0 {
		t.Fatalf("repeat %+v", again)
	}

	b.holdSwitch("p")
	b.deliver(b.absorbPlain("p", ewelink.Found{IP: "10.3.1.118", Port: 8081, Raw: "off", IV: "iv2"}, `{"switch":"off"}`))
	if !b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "on" {
		t.Fatal("a lan advert undid a home tap")
	}
	if got := b.latest["p"]; got.Switch == nil || !*got.Switch {
		t.Fatal("quiet window stored the ignored switch")
	}

	button := ewelink.Device{ID: "btn", Route: ewelink.RouteButton}
	b.store.Devices = append(b.store.Devices, button)
	b.absorbPlain("btn", ewelink.Found{IP: "10.3.1.9", Port: 8081}, "")
	if b.store.Devices[1].Route != ewelink.RouteButton || b.store.Devices[1].IP != "" {
		t.Fatalf("button %s %s", b.store.Devices[1].Route, b.store.Devices[1].IP)
	}
}

func TestOlderSequenceDoesNotRewindTheLight(t *testing.T) {
	dev := ewelink.Device{
		ID: "bed", Name: "Bedroom", Key: "k",
		Route: ewelink.RouteLAN, IP: "10.3.1.100", Port: 8081,
		Channels: 1, Switches: []string{"off"},
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev}}}
	if _, err := openAccessory(context.Background(), b, accessory{
		Key: "bed/0", Name: "Bedroom", Vendor: "Sonoff", Outlet: 0, Device: dev,
	}); err != nil {
		t.Fatal(err)
	}
	on := ewelink.Found{IP: "10.3.1.100", Port: 8081, Raw: "on", IV: "1", Seq: 191}
	b.deliver(b.absorbPlain("bed", on, `{"switch":"on"}`))
	if !b.switches[0].srv.OnOff() {
		t.Fatal("newer status did not turn the tile on")
	}
	stale := ewelink.Found{IP: "10.3.1.100", Port: 8081, Raw: "off", IV: "0", Seq: 190}
	again := b.absorbPlain("bed", stale, `{"switch":"off"}`)
	if len(again) != 0 || !b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "on" {
		t.Fatalf("older status rewound the tile: %+v store %v", again, b.store.Devices[0].Switches)
	}
	b.lanAt["bed"] = time.Now().Add(-seqHold - time.Second)
	b.deliver(b.absorbPlain("bed", ewelink.Found{IP: "10.3.1.100", Port: 8081, Raw: "reset", IV: "2", Seq: 1}, `{"switch":"off"}`))
	if b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "off" {
		t.Fatal("a restarted counter was ignored")
	}
}

func TestCloudLeavesAFreshLANReading(t *testing.T) {
	w := 2.0
	other := 1.0
	dev := ewelink.Device{
		ID: "p", Name: "Plug", Switches: []string{"on"},
		Meters: []ewelink.Meter{{Watts: &w}},
	}
	quiet := ewelink.Device{
		ID: "q", Name: "Other", Switches: []string{"off"},
		Meters: []ewelink.Meter{{Watts: &other}},
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev, quiet}}}
	if _, err := openAccessory(context.Background(), b, accessory{
		Key: "p/0", Name: "Plug", Vendor: "Sonoff", Outlet: 0, On: true, Device: dev,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := openAccessory(context.Background(), b, accessory{
		Key: "q/0", Name: "Other", Vendor: "Sonoff", Outlet: 0, Device: quiet,
	}); err != nil {
		t.Fatal(err)
	}
	b.touchLAN("p")

	cloudW := 9.0
	cloudQ := 4.0
	b.takeCloud([]ewelink.Device{
		{ID: "p", Switches: []string{"off"}, Meters: []ewelink.Meter{{Watts: &cloudW}}},
		{ID: "q", Switches: []string{"on"}, Meters: []ewelink.Meter{{Watts: &cloudQ}}},
	})
	if got := b.store.Devices[0].Meter(0).Watts; got == nil || *got != 2 {
		t.Fatalf("fresh watts %v", got)
	}
	if b.store.Devices[0].Switches[0] != "on" || !b.switches[0].srv.OnOff() {
		t.Fatalf("fresh switch store %v home %v", b.store.Devices[0].Switches, b.switches[0].srv.OnOff())
	}
	if got := b.store.Devices[1].Meter(0).Watts; got == nil || *got != 4 {
		t.Fatalf("cloud watts %v", got)
	}
	if b.store.Devices[1].Switches[0] != "on" || !b.switches[1].srv.OnOff() {
		t.Fatalf("cloud switch store %v home %v", b.store.Devices[1].Switches, b.switches[1].srv.OnOff())
	}

	b.lanAt["p"] = time.Now().Add(-lanFreshFor)
	b.takeCloud([]ewelink.Device{
		{ID: "p", Switches: []string{"off"}, Meters: []ewelink.Meter{{Watts: &cloudW}}},
	})
	if got := b.store.Devices[0].Meter(0).Watts; got == nil || *got != 9 {
		t.Fatalf("stale watts %v", got)
	}
	if b.store.Devices[0].Switches[0] != "off" || b.switches[0].srv.OnOff() {
		t.Fatalf("stale switch store %v home %v", b.store.Devices[0].Switches, b.switches[0].srv.OnOff())
	}
}

func TestStaleCloudDoesNotReplaceALANReading(t *testing.T) {
	dev := ewelink.Device{
		ID: "p", Name: "Plug", UIID: 190, Key: "k",
		Route: ewelink.RouteCloud, Channels: 1,
		Traits:   []string{"switch", "power"},
		Switches: []string{"off"},
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev}}}
	if _, err := openAccessory(context.Background(), b, accessory{
		Key: "p/0", Name: "Plug", Vendor: "Sonoff", Outlet: 0, Device: dev,
	}); err != nil {
		t.Fatal(err)
	}
	cloudW := 9.0
	batch := b.cloudUpdates([]ewelink.Device{{
		ID: "p", Switches: []string{"off"},
		Meters: []ewelink.Meter{{Watts: &cloudW}},
	}})
	if len(batch) == 0 {
		t.Fatal("no cloud batch")
	}
	b.deliver(b.absorbPlain("p", ewelink.Found{IP: "10.3.1.118", Port: 8081, Raw: "lan", IV: "iv"}, `{"switch":"on","power":200}`))
	if !b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "on" {
		t.Fatal("lan switch")
	}
	b.applyReadings(batch)
	if !b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "on" {
		t.Fatalf("stale cloud undid the switch store %v home %v", b.store.Devices[0].Switches, b.switches[0].srv.OnOff())
	}
	got := b.latest["p"]
	if got.Switch == nil || !*got.Switch {
		t.Fatalf("latest switch %v", got.Switch)
	}
	if got.Power == nil || got.Power.Watts == nil || *got.Power.Watts != 2 {
		t.Fatalf("latest power %v", got.Power)
	}
}

func TestStaleCloudDrawsPowerTheSwitchAdvertLeftAlone(t *testing.T) {
	old := 1.0
	dev := ewelink.Device{
		ID: "p", Name: "Plug", UIID: 190, Key: "k",
		Route: ewelink.RouteCloud, Channels: 1,
		Traits:   []string{"switch", "power"},
		Switches: []string{"off"},
		Meters:   []ewelink.Meter{{Watts: &old}},
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev}}}
	if _, err := openAccessory(context.Background(), b, accessory{
		Key: "p/0", Name: "Plug", Vendor: "Sonoff", Outlet: 0, Device: dev,
	}); err != nil {
		t.Fatal(err)
	}
	var powerN int
	b.meters[0].OnMatterValueChanged(func() { powerN++ })
	cloudW := 9.0
	batch := b.cloudUpdates([]ewelink.Device{{
		ID: "p", Switches: []string{"off"},
		Meters: []ewelink.Meter{{Watts: &cloudW}},
	}})
	if powerN != 0 {
		t.Fatalf("cloud copy poked %d", powerN)
	}
	b.deliver(b.absorbPlain("p", ewelink.Found{IP: "10.3.1.118", Port: 8081, Raw: "sw", IV: "iv"}, `{"switch":"on"}`))
	if powerN != 0 {
		t.Fatalf("switch advert poked power %d", powerN)
	}
	if !b.switches[0].srv.OnOff() {
		t.Fatal("lan switch")
	}
	b.applyReadings(batch)
	if !b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "on" {
		t.Fatalf("stale cloud undid the switch store %v home %v", b.store.Devices[0].Switches, b.switches[0].srv.OnOff())
	}
	if powerN != 1 {
		t.Fatalf("power notifications %d", powerN)
	}
	if got, ok := b.meters[0].ActivePower(); !ok || got != 9 {
		t.Fatalf("tile watts %v %v", got, ok)
	}
	got := b.latest["p"]
	if got.Switch == nil || !*got.Switch {
		t.Fatalf("latest switch %v", got.Switch)
	}
	if got.Power == nil || got.Power.Watts == nil || *got.Power.Watts != 9 {
		t.Fatalf("latest power %v", got.Power)
	}
}

func TestStaleCloudDrawsPowerAfterARepeatAdvert(t *testing.T) {
	old := 1.0
	dev := ewelink.Device{
		ID: "p", Name: "Plug", UIID: 190, Key: "k",
		Route: ewelink.RouteCloud, Channels: 1,
		Traits:   []string{"switch", "power"},
		Switches: []string{"off"},
		Meters:   []ewelink.Meter{{Watts: &old}},
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev}}}
	if _, err := openAccessory(context.Background(), b, accessory{
		Key: "p/0", Name: "Plug", Vendor: "Sonoff", Outlet: 0, Device: dev,
	}); err != nil {
		t.Fatal(err)
	}
	var powerN int
	b.meters[0].OnMatterValueChanged(func() { powerN++ })
	found := ewelink.Found{IP: "10.3.1.118", Port: 8081, Raw: "body", IV: "iv"}
	b.deliver(b.absorbPlain("p", found, `{"switch":"on","power":200}`))
	if !b.switches[0].srv.OnOff() || powerN != 1 {
		t.Fatalf("lan home %v pokes %d", b.switches[0].srv.OnOff(), powerN)
	}
	b.lanAt["p"] = time.Now().Add(-lanFreshFor - time.Second)
	cloudW := 9.0
	batch := b.cloudUpdates([]ewelink.Device{{
		ID: "p", Switches: []string{"off"},
		Meters: []ewelink.Meter{{Watts: &cloudW}},
	}})
	again := b.absorbPlain("p", found, `{"switch":"on","power":200}`)
	if len(again) != 0 {
		t.Fatalf("repeat %+v", again)
	}
	b.mu.Lock()
	mark := b.reported["p/p/0"]
	mark.at = time.Now().Add(-meterQuiet)
	b.reported["p/p/0"] = mark
	b.mu.Unlock()
	b.applyReadings(batch)
	if !b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "on" {
		t.Fatalf("repeat let the cloud switch through store %v home %v", b.store.Devices[0].Switches, b.switches[0].srv.OnOff())
	}
	if powerN != 1 {
		t.Fatalf("power notifications %d", powerN)
	}
	if got, ok := b.meters[0].ActivePower(); !ok || got != 2 {
		t.Fatalf("tile watts %v %v", got, ok)
	}
	got := b.latest["p"]
	if got.Switch == nil || !*got.Switch {
		t.Fatalf("latest switch %v", got.Switch)
	}
	if got.Power == nil || got.Power.Watts == nil || *got.Power.Watts != 2 {
		t.Fatalf("latest power %v", got.Power)
	}
}

func TestStaleCloudLevelWaitsForTheSlider(t *testing.T) {
	br, ct := 40, 10
	dev := ewelink.Device{
		ID: "bed", Name: "Bedroom", UIID: 135,
		Route: ewelink.RouteCloud, Channels: 1, Traits: []string{"light"},
		Switches: []string{"on"}, Brightness: &br, Warmth: &ct,
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev}}}
	if _, err := openAccessory(context.Background(), b, accessory{
		Key: "bed/0", Name: "Bedroom", Vendor: "Sonoff", Outlet: 0, On: true, Light: true, Device: dev,
	}); err != nil {
		t.Fatal(err)
	}
	b.applyReading(reading.Update{ID: "bed", Level: &reading.Level{Brightness: &br, Warmth: &ct}})
	cloudBr, cloudCt := 5, 80
	batch := b.cloudUpdates([]ewelink.Device{{
		ID: "bed", Switches: []string{"on"},
		Brightness: &cloudBr, Warmth: &cloudCt,
	}})
	if len(batch) == 0 {
		t.Fatal("no cloud level")
	}
	b.touchLAN("bed")
	order := b.deviceOrder("bed")
	order.Lock()
	b.applyReadings(batch)
	if b.lights[0].bulb.br != 40 || b.lights[0].bulb.ct != 10 {
		t.Fatalf("slider moved during the command %d %d", b.lights[0].bulb.br, b.lights[0].bulb.ct)
	}
	got := b.latest["bed"]
	if got.Level == nil || got.Level.Brightness == nil || *got.Level.Brightness != 40 || got.Level.Warmth == nil || *got.Level.Warmth != 10 {
		t.Fatalf("busy command stored the cloud level %v", got.Level)
	}
	order.Unlock()
	b.applyReadings(batch)
	if b.lights[0].bulb.br != 5 || b.lights[0].bulb.ct != 80 {
		t.Fatalf("slider after the command %d %d", b.lights[0].bulb.br, b.lights[0].bulb.ct)
	}
	got = b.latest["bed"]
	if got.Level == nil || got.Level.Brightness == nil || *got.Level.Brightness != 5 || got.Level.Warmth == nil || *got.Level.Warmth != 80 {
		t.Fatalf("latest after the command %v", got.Level)
	}
}

func TestLatestMergeLeavesUnsetFields(t *testing.T) {
	on := true
	w := 2.0
	c := 21.5
	dev := ewelink.Device{
		ID: "p", Name: "Plug", UIID: 190, Channels: 1,
		Switches: []string{"on"},
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev}}}
	if _, err := openAccessory(context.Background(), b, accessory{
		Key: "p/0", Name: "Plug", Vendor: "Sonoff", Outlet: 0, On: true, Device: dev,
	}); err != nil {
		t.Fatal(err)
	}
	b.applyReading(reading.Update{
		ID:      "p",
		Switch:  &on,
		Power:   &reading.Power{Watts: &w},
		Climate: &reading.Climate{Celsius: &c},
	})
	full := b.latest["p"]
	if full.Switch == nil || full.Power == nil || full.Climate == nil {
		t.Fatalf("full %+v", full)
	}
	off := false
	b.applyReading(reading.Update{ID: "p", Switch: &off})
	got := b.latest["p"]
	if got.Power != full.Power || got.Climate != full.Climate {
		t.Fatal("partial switch replaced power or climate")
	}
	if got.Switch == nil || *got.Switch || b.switches[0].srv.OnOff() {
		t.Fatal("switch was not stored")
	}
	sw := got.Switch
	w2 := 5.0
	b.applyReading(reading.Update{ID: "p", Power: &reading.Power{Watts: &w2}})
	got = b.latest["p"]
	if got.Switch != sw || got.Climate != full.Climate {
		t.Fatal("partial power replaced switch or climate")
	}
	if got.Power == nil || got.Power.Watts == nil || *got.Power.Watts != 5 {
		t.Fatalf("power %v", got.Power)
	}
	b.applyReading(reading.Update{ID: "p", Switch: &on})
	if !b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "on" {
		t.Fatal("did not turn back on")
	}
	held := b.latest["p"].Switch
	b.applyReading(reading.Update{ID: "p", Power: &reading.Power{Watts: &w2}})
	if b.latest["p"].Switch != held {
		t.Fatal("nil switch replaced the stored switch")
	}
	if !b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "on" {
		t.Fatal("nil switch adopted off")
	}
	b.applyReading(reading.Update{ID: "gang", Outlet: 0, Switch: &on})
	b.applyReading(reading.Update{ID: "gang", Outlet: 1, Switch: &off})
	if g := b.latest["gang"]; g.Switch == nil || !*g.Switch || g.Outlet != 0 {
		t.Fatalf("outlet 0 %+v", g)
	}
	if g := b.latest["gang/1"]; g.Switch == nil || *g.Switch || g.Outlet != 1 {
		t.Fatalf("outlet 1 %+v", g)
	}
	if _, ok := b.latest["gang/0"]; ok {
		t.Fatal("outlet 0 stored under gang/0")
	}
}

func TestLANCommandUsesThePlug(t *testing.T) {
	t.Chdir(t.TempDir())
	const key = "test-device-key"
	gotPath := make(chan string, 1)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath <- r.URL.Path
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"error":0}`))
	}))
	srv.Listener = ln
	srv.Start()
	t.Cleanup(srv.Close)

	host, portStr, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatal(err)
	}
	dev := ewelink.Device{
		ID: "p", Name: "River pump", UIID: 190, Key: key,
		Route: ewelink.RouteCloud, Channels: 1, Switches: []string{"off"},
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev}}}
	b.absorbPlain("p", ewelink.Found{IP: host, Port: port}, "")
	if err := b.turn(context.Background(), "River pump", dev, 0, true); err != nil {
		t.Fatal(err)
	}
	select {
	case path := <-gotPath:
		if path != "/zeroconf/switches" {
			t.Fatalf("path %s", path)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the plug was not asked")
	}
	if b.store.Devices[0].Route != ewelink.RouteLAN || b.store.Devices[0].Switches[0] != "on" {
		t.Fatalf("after command %+v", b.store.Devices[0])
	}
}

func TestWebBrightnessReachesHome(t *testing.T) {
	hits := make(chan string, 4)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case hits <- r.URL.Path:
		default:
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"error":0}`))
	}))
	srv.Listener = ln
	srv.Start()
	t.Cleanup(srv.Close)
	host, portStr, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatal(err)
	}
	noCommand := func() {
		t.Helper()
		select {
		case path := <-hits:
			t.Fatalf("the bulb was commanded on %s", path)
		default:
		}
	}

	br, ct := 5, 0
	dev := ewelink.Device{
		ID: "bed", Name: "Bedroom", Key: "test-device-key", UIID: 135,
		Route: ewelink.RouteLAN, IP: host, Port: port,
		Channels: 1, Traits: []string{"light"},
		Switches: []string{"on"}, Brightness: &br, Warmth: &ct,
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev}}}
	d, err := openAccessory(context.Background(), b, accessory{
		Key: "bed/0", Name: "Bedroom", Vendor: "Sonoff", Outlet: 0, On: true, Light: true, Device: dev,
	})
	if err != nil {
		t.Fatal(err)
	}
	levelSrv, ok := d.Server(levelcontroldef.ClusterID).(*levelcontrol.Server)
	if !ok {
		t.Fatalf("level server %T", d.Server(levelcontroldef.ClusterID))
	}
	var notes, reports int
	stopNotes := levelSrv.OnMatterValueChanged(func() { notes++ })
	t.Cleanup(stopNotes)
	stopReports := levelSrv.OnAttributeChange(func(contract.Change) { reports++ })
	t.Cleanup(stopReports)

	found := func(raw string, seq int64) ewelink.Found {
		return ewelink.Found{IP: host, Port: port, Raw: raw, IV: "iv", Seq: seq}
	}
	plain := `{"switch":"on","ltype":"nightLight","nightLight":{"br":40,"ct":10},"white":{"br":5,"ct":0}}`
	b.deliver(b.absorbPlain("bed", found("bright", 191), plain))
	if got := currentLevel(t, d); got != brightnessToLevel(40) {
		t.Fatalf("level %d", got)
	}
	if notes != 1 || reports != 1 {
		t.Fatalf("notifications notes %d reports %d", notes, reports)
	}
	if got := colorcontroldef.Wrap(d.Server(colorcontroldef.ClusterID)).Get().ColorTemperatureMireds; got != warmthToMireds(10) {
		t.Fatalf("colour %d", got)
	}
	if !b.switches[0].srv.OnOff() {
		t.Fatal("the tile is off")
	}
	if brt, warm := storedLevel(t, b, "bed"); brt != 40 || warm != 10 {
		t.Fatalf("latest level %d %d", brt, warm)
	}
	noCommand()

	again := b.absorbPlain("bed", found("bright", 191), plain)
	if len(again) != 0 || notes != 1 {
		t.Fatalf("repeat notes %+v count %d", again, notes)
	}

	stale := b.absorbPlain("bed", found("old", 190), `{"ltype":"nightLight","nightLight":{"br":5,"ct":0}}`)
	if len(stale) != 0 || currentLevel(t, d) != brightnessToLevel(40) {
		t.Fatalf("older brightness rewound the slider: %+v", stale)
	}

	order := b.deviceOrder("bed")
	order.Lock()
	b.deliver(b.absorbPlain("bed", found("busy", 192), `{"ltype":"nightLight","nightLight":{"br":80,"ct":20}}`))
	order.Unlock()
	if currentLevel(t, d) != brightnessToLevel(40) || notes != 1 {
		t.Fatalf("a brightness advert arrived during a command, level %d notes %d", currentLevel(t, d), notes)
	}
	if brt, warm := storedLevel(t, b, "bed"); brt != 40 || warm != 10 {
		t.Fatalf("busy command stored level %d %d", brt, warm)
	}
	noCommand()

	b.deliver(b.absorbPlain("bed", found("after", 193), `{"ltype":"nightLight","nightLight":{"br":60,"ct":10}}`))
	if currentLevel(t, d) != brightnessToLevel(60) || notes != 2 {
		t.Fatalf("later brightness level %d notes %d", currentLevel(t, d), notes)
	}
	if brt, warm := storedLevel(t, b, "bed"); brt != 60 || warm != 10 {
		t.Fatalf("latest after the advert %d %d", brt, warm)
	}
	noCommand()

	b.holdSwitch("bed")
	b.deliver(b.absorbPlain("bed", found("quiet", 194), `{"ltype":"nightLight","nightLight":{"br":30,"ct":10}}`))
	if currentLevel(t, d) != brightnessToLevel(60) {
		t.Fatalf("quiet brightness moved the slider to %d", currentLevel(t, d))
	}
	if brt, warm := storedLevel(t, b, "bed"); brt != 60 || warm != 10 {
		t.Fatalf("quiet window stored level %d %d", brt, warm)
	}
	noCommand()

	b.quiet["bed"] = time.Now().Add(-time.Second)
	b.deliver(b.absorbPlain("bed", found("off", 195), `{"switch":"off","ltype":"nightLight","nightLight":{"br":45,"ct":15}}`))
	if currentLevel(t, d) != brightnessToLevel(45) {
		t.Fatalf("level after quiet %d", currentLevel(t, d))
	}
	if got := colorcontroldef.Wrap(d.Server(colorcontroldef.ClusterID)).Get().ColorTemperatureMireds; got != warmthToMireds(15) {
		t.Fatalf("colour after quiet %d", got)
	}
	if b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "off" {
		t.Fatal("on/off stopped following")
	}
	noCommand()
}

func TestCloudBrightnessReachesHome(t *testing.T) {
	bedBr, bedCt := 5, 0
	kitBr, kitCt := 20, 0
	bed := ewelink.Device{
		ID: "bed", Name: "Bedroom", Traits: []string{"light"},
		Switches: []string{"on"}, Brightness: &bedBr, Warmth: &bedCt,
	}
	kit := ewelink.Device{
		ID: "kit", Name: "Kitchen", Traits: []string{"light"},
		Switches: []string{"on"}, Brightness: &kitBr, Warmth: &kitCt,
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{bed, kit}}}
	bedDev, err := openAccessory(context.Background(), b, accessory{
		Key: "bed/0", Name: "Bedroom", Vendor: "Sonoff", Outlet: 0, On: true, Light: true, Device: bed,
	})
	if err != nil {
		t.Fatal(err)
	}
	kitDev, err := openAccessory(context.Background(), b, accessory{
		Key: "kit/0", Name: "Kitchen", Vendor: "Sonoff", Outlet: 0, On: true, Light: true, Device: kit,
	})
	if err != nil {
		t.Fatal(err)
	}
	levelSrv, ok := kitDev.Server(levelcontroldef.ClusterID).(*levelcontrol.Server)
	if !ok {
		t.Fatalf("level server %T", kitDev.Server(levelcontroldef.ClusterID))
	}
	var notes int
	stop := levelSrv.OnMatterValueChanged(func() { notes++ })
	t.Cleanup(stop)
	b.touchLAN("bed")

	cloudBedBr, cloudBedCt := 90, 90
	cloudKitBr, cloudKitCt := 70, 80
	b.takeCloud([]ewelink.Device{
		{ID: "bed", Switches: []string{"off"}, Brightness: &cloudBedBr, Warmth: &cloudBedCt},
		{ID: "kit", Switches: []string{"on"}, Brightness: &cloudKitBr, Warmth: &cloudKitCt},
	})
	if currentLevel(t, bedDev) != brightnessToLevel(5) || !b.switches[0].srv.OnOff() {
		t.Fatalf("fresh bedroom level %d on %v", currentLevel(t, bedDev), b.switches[0].srv.OnOff())
	}
	if got := b.store.Devices[0].Brightness; got == nil || *got != 5 {
		t.Fatalf("fresh bedroom store %v", got)
	}
	if currentLevel(t, kitDev) != brightnessToLevel(70) || notes != 1 {
		t.Fatalf("kitchen level %d notes %d", currentLevel(t, kitDev), notes)
	}
	if got := colorcontroldef.Wrap(kitDev.Server(colorcontroldef.ClusterID)).Get().ColorTemperatureMireds; got != warmthToMireds(80) {
		t.Fatalf("kitchen colour %d", got)
	}
}

func storedLevel(t *testing.T, b *bridge, id string) (int, int) {
	t.Helper()
	lv := b.latest[id].Level
	if lv == nil || lv.Brightness == nil || lv.Warmth == nil {
		t.Fatalf("latest level %v", lv)
	}
	return *lv.Brightness, *lv.Warmth
}

func currentLevel(t *testing.T, d *device.Device) uint8 {
	t.Helper()
	level := levelcontroldef.Wrap(d.Server(levelcontroldef.ClusterID)).Get().CurrentLevel
	if level == nil {
		t.Fatal("level missing")
	}
	return *level
}

func TestMeterPokeWaits(t *testing.T) {
	var n int
	m := &plugMeter{id: "p"}
	m.OnMatterValueChanged(func() { n++ })
	small := 10.2
	b := &bridge{
		meters: []*plugMeter{m},
		store:  ewelink.Store{Devices: []ewelink.Device{{ID: "p", Meters: []ewelink.Meter{{Watts: &small}}}}},
	}
	b.pokeOutlet("p", 0)
	if n != 1 {
		t.Fatalf("pokes %d", n)
	}
	b.mu.Lock()
	firstAt := b.reported["p/p/0"].at
	b.mu.Unlock()
	b.pokeOutlet("p", 0)
	if n != 1 {
		t.Fatalf("pokes %d", n)
	}
	b.mu.Lock()
	if got := b.reported["p/p/0"].at; !got.Equal(firstAt) {
		t.Fatal("same reading refreshed the mark")
	}
	b.mu.Unlock()
	jitter := 20.0
	b.store.Devices[0].Meters[0].Watts = &jitter
	b.pokeOutlet("p", 0)
	if n != 1 {
		t.Fatalf("jitter poked %d", n)
	}
	b.mu.Lock()
	if got := b.reported["p/p/0"].at; !got.Equal(firstAt) {
		t.Fatal("quiet jitter refreshed the mark")
	}
	b.mu.Unlock()
	big := 70.0
	b.store.Devices[0].Meters[0].Watts = &big
	b.pokeOutlet("p", 0)
	if n != 2 {
		t.Fatalf("a real step %d", n)
	}
	b.mu.Lock()
	stepAt := b.reported["p/p/0"].at
	mark := b.reported["p/p/0"]
	mark.at = stepAt.Add(-meterQuiet)
	b.reported["p/p/0"] = mark
	b.mu.Unlock()
	b.store.Devices[0].Meters[0].Watts = &small
	b.pokeOutlet("p", 0)
	if n != 3 {
		t.Fatalf("after the quiet window %d", n)
	}
	b.mu.Lock()
	drawnAt := b.reported["p/p/0"].at
	mark = b.reported["p/p/0"]
	mark.at = drawnAt.Add(-meterQuiet)
	aged := mark.at
	b.reported["p/p/0"] = mark
	b.mu.Unlock()
	b.pokeOutlet("p", 0)
	if n != 3 {
		t.Fatalf("unchanged after the quiet window %d", n)
	}
	b.mu.Lock()
	if got := b.reported["p/p/0"].at; !got.Equal(aged) {
		t.Fatal("unchanged reading refreshed the mark")
	}
	b.mu.Unlock()
}

func TestSameAdvertDrawsAHeldWatt(t *testing.T) {
	dev := ewelink.Device{
		ID: "p", Name: "Plug", UIID: 190, Key: "k",
		Route: ewelink.RouteCloud, Channels: 1,
		Traits:   []string{"switch", "power"},
		Switches: []string{"on"},
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev}}}
	if _, err := openAccessory(context.Background(), b, accessory{
		Key: "p/0", Name: "Plug", Vendor: "Sonoff", Outlet: 0, On: true, Device: dev,
	}); err != nil {
		t.Fatal(err)
	}
	var n int
	b.meters[0].OnMatterValueChanged(func() { n++ })
	zero := ewelink.Found{IP: "10.3.1.118", Port: 8081, Raw: "zero", IV: "iv"}
	b.deliver(b.absorbPlain("p", zero, `{"switch":"on","power":0}`))
	if n != 1 {
		t.Fatalf("first poke %d", n)
	}
	if got, ok := b.meters[0].ActivePower(); !ok || got != 0 {
		t.Fatalf("zero watts %v %v", got, ok)
	}
	// 4000 hundredths is 40 W, under wattStep, so the tile stays at 0 until meterQuiet.
	held := ewelink.Found{IP: "10.3.1.118", Port: 8081, Raw: "held", IV: "iv"}
	plain := `{"switch":"on","power":4000}`
	b.deliver(b.absorbPlain("p", held, plain))
	if n != 1 {
		t.Fatalf("quiet step poked %d", n)
	}
	if got, ok := b.meters[0].ActivePower(); !ok || got != 40 {
		t.Fatalf("stored watts %v %v", got, ok)
	}
	b.mu.Lock()
	heldAt := b.reported["p/p/0"].at
	b.mu.Unlock()
	b.deliver(b.absorbPlain("p", held, plain))
	if n != 1 {
		t.Fatalf("same text inside quiet poked %d", n)
	}
	b.mu.Lock()
	if got := b.reported["p/p/0"].at; !got.Equal(heldAt) {
		t.Fatal("quiet repeat refreshed the mark")
	}
	mark := b.reported["p/p/0"]
	mark.at = heldAt.Add(-meterQuiet)
	b.reported["p/p/0"] = mark
	b.mu.Unlock()
	b.deliver(b.absorbPlain("p", held, plain))
	if n != 2 {
		t.Fatalf("same text after quiet %d", n)
	}
	if got, ok := b.meters[0].ActivePower(); !ok || got != 40 {
		t.Fatalf("tile watts %v %v", got, ok)
	}
	step := ewelink.Found{IP: "10.3.1.118", Port: 8081, Raw: "step", IV: "iv"}
	b.deliver(b.absorbPlain("p", step, `{"switch":"on","power":10000}`))
	if n != 3 {
		t.Fatalf("a step of wattStep %d", n)
	}
	if got, ok := b.meters[0].ActivePower(); !ok || got != 100 {
		t.Fatalf("step watts %v %v", got, ok)
	}
}

func TestSameAdvertDrawsHeldClimate(t *testing.T) {
	dev := ewelink.Device{
		ID: "p", Name: "Plug", UIID: 190, Key: "k",
		Traits: []string{"temperature"},
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev}}}
	if _, err := openAccessory(context.Background(), b, accessory{
		Key: "p/temp", Name: "Plug temperature", Vendor: "Sonoff", Kind: kindTemp, Device: dev,
	}); err != nil {
		t.Fatal(err)
	}
	var n int
	b.probes[0].OnMatterValueChanged(func() { n++ })
	first := ewelink.Found{IP: "10.3.1.118", Port: 8081, Raw: "t20", IV: "iv"}
	b.deliver(b.absorbPlain("p", first, `{"currentTemperature":"20"}`))
	if n != 1 {
		t.Fatalf("first poke %d", n)
	}
	held := ewelink.Found{IP: "10.3.1.118", Port: 8081, Raw: "t21", IV: "iv"}
	plain := `{"currentTemperature":"21"}`
	b.deliver(b.absorbPlain("p", held, plain))
	if n != 1 {
		t.Fatalf("quiet climate poked %d", n)
	}
	if got, ok := b.probes[0].MatterFloatValue(); !ok || got != 21 {
		t.Fatalf("stored celsius %v %v", got, ok)
	}
	b.mu.Lock()
	heldAt := b.climates["c/p"].at
	b.mu.Unlock()
	b.deliver(b.absorbPlain("p", held, plain))
	if n != 1 {
		t.Fatalf("same text inside quiet poked %d", n)
	}
	b.mu.Lock()
	if got := b.climates["c/p"].at; !got.Equal(heldAt) {
		t.Fatal("quiet repeat refreshed the mark")
	}
	mark := b.climates["c/p"]
	mark.at = heldAt.Add(-meterQuiet)
	b.climates["c/p"] = mark
	b.mu.Unlock()
	b.deliver(b.absorbPlain("p", held, plain))
	if n != 2 {
		t.Fatalf("same text after quiet %d", n)
	}
	if got, ok := b.probes[0].MatterFloatValue(); !ok || got != 21 {
		t.Fatalf("tile celsius %v %v", got, ok)
	}
	b.mu.Lock()
	drawnAt := b.climates["c/p"].at
	mark = b.climates["c/p"]
	mark.at = drawnAt.Add(-meterQuiet)
	b.climates["c/p"] = mark
	b.mu.Unlock()
	b.deliver(b.absorbPlain("p", held, plain))
	if n != 2 {
		t.Fatalf("unchanged celsius poked %d", n)
	}
	if got := b.store.Devices[0].Celsius; got == nil || *got != 21 {
		t.Fatalf("stored celsius %v", got)
	}
}

func TestSameAdvertRetriesADroppedLevel(t *testing.T) {
	br, ct := 40, 10
	dev := ewelink.Device{
		ID: "bed", Name: "Bedroom", Key: "k", UIID: 135,
		Route: ewelink.RouteLAN, Channels: 1, Traits: []string{"light"},
		Switches: []string{"on"}, Brightness: &br, Warmth: &ct,
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev}}}
	d, err := openAccessory(context.Background(), b, accessory{
		Key: "bed/0", Name: "Bedroom", Vendor: "Sonoff", Outlet: 0, On: true, Light: true, Device: dev,
	})
	if err != nil {
		t.Fatal(err)
	}
	found := ewelink.Found{IP: "10.3.1.20", Port: 8081, Raw: "drop", IV: "iv", Seq: 4}
	plain := `{"switch":"off","ltype":"nightLight","nightLight":{"br":30,"ct":15}}`
	b.holdSwitch("bed")
	b.deliver(b.absorbPlain("bed", found, plain))
	if currentLevel(t, d) != brightnessToLevel(40) || !b.switches[0].srv.OnOff() {
		t.Fatalf("quiet moved level %d on %v", currentLevel(t, d), b.switches[0].srv.OnOff())
	}
	if got := b.store.Devices[0].Brightness; got == nil || *got != 40 {
		t.Fatalf("store brightness %v", got)
	}
	if got := b.store.Devices[0].Warmth; got == nil || *got != 10 {
		t.Fatalf("store warmth %v", got)
	}
	if got := colorcontroldef.Wrap(d.Server(colorcontroldef.ClusterID)).Get().ColorTemperatureMireds; got != warmthToMireds(10) {
		t.Fatalf("colour during quiet %d", got)
	}
	b.deliver(b.absorbPlain("bed", found, plain))
	if currentLevel(t, d) != brightnessToLevel(40) || !b.switches[0].srv.OnOff() {
		t.Fatal("same text inside quiet was applied")
	}
	if got := b.store.Devices[0].Warmth; got == nil || *got != 10 {
		t.Fatalf("store warmth during the repeat %v", got)
	}
	if got := colorcontroldef.Wrap(d.Server(colorcontroldef.ClusterID)).Get().ColorTemperatureMireds; got != warmthToMireds(10) {
		t.Fatalf("colour during the repeat %d", got)
	}
	b.quiet["bed"] = time.Now().Add(-time.Second)
	b.deliver(b.absorbPlain("bed", found, plain))
	if currentLevel(t, d) != brightnessToLevel(30) {
		t.Fatalf("level after quiet %d", currentLevel(t, d))
	}
	if got := colorcontroldef.Wrap(d.Server(colorcontroldef.ClusterID)).Get().ColorTemperatureMireds; got != warmthToMireds(15) {
		t.Fatalf("colour after quiet %d", got)
	}
	if b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "off" {
		t.Fatal("switch was not adopted from the same text")
	}
	if got := b.store.Devices[0].Brightness; got == nil || *got != 30 {
		t.Fatalf("store brightness after quiet %v", got)
	}
	if got := b.store.Devices[0].Warmth; got == nil || *got != 15 {
		t.Fatalf("store warmth after quiet %v", got)
	}
}

func TestSameAdvertRetriesALevelHeldByTheOrderLock(t *testing.T) {
	br, ct := 40, 10
	dev := ewelink.Device{
		ID: "bed", Name: "Bedroom", Key: "k", UIID: 135,
		Route: ewelink.RouteLAN, Channels: 1, Traits: []string{"light"},
		Switches: []string{"on"}, Brightness: &br, Warmth: &ct,
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev}}}
	d, err := openAccessory(context.Background(), b, accessory{
		Key: "bed/0", Name: "Bedroom", Vendor: "Sonoff", Outlet: 0, On: true, Light: true, Device: dev,
	})
	if err != nil {
		t.Fatal(err)
	}
	found := ewelink.Found{IP: "10.3.1.20", Port: 8081, Raw: "busy", IV: "iv", Seq: 8}
	plain := `{"ltype":"nightLight","nightLight":{"br":80,"ct":20}}`
	order := b.deviceOrder("bed")
	order.Lock()
	b.deliver(b.absorbPlain("bed", found, plain))
	if currentLevel(t, d) != brightnessToLevel(40) {
		t.Fatalf("level during the command %d", currentLevel(t, d))
	}
	if got := b.store.Devices[0].Brightness; got == nil || *got != 40 {
		t.Fatalf("store brightness %v", got)
	}
	if got := b.store.Devices[0].Warmth; got == nil || *got != 10 {
		t.Fatalf("store warmth %v", got)
	}
	if got := colorcontroldef.Wrap(d.Server(colorcontroldef.ClusterID)).Get().ColorTemperatureMireds; got != warmthToMireds(10) {
		t.Fatalf("colour during the command %d", got)
	}
	order.Unlock()
	b.deliver(b.absorbPlain("bed", found, plain))
	if currentLevel(t, d) != brightnessToLevel(80) {
		t.Fatalf("level after the lock %d", currentLevel(t, d))
	}
	if got := colorcontroldef.Wrap(d.Server(colorcontroldef.ClusterID)).Get().ColorTemperatureMireds; got != warmthToMireds(20) {
		t.Fatalf("colour after the lock %d", got)
	}
	if got := b.store.Devices[0].Warmth; got == nil || *got != 20 {
		t.Fatalf("store warmth after the lock %v", got)
	}
}

func TestCloudListKeepsQuantitiesItOmitted(t *testing.T) {
	w, v := 4.0, 230.0
	wh := 10.0
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{{
		ID: "p", Switches: []string{"on"},
		Meters: []ewelink.Meter{{Watts: &w, Volts: &v, Wh: &wh}},
	}}}}
	if _, err := openAccessory(context.Background(), b, accessory{
		Key: "p/0", Name: "Plug", Vendor: "Sonoff", Outlet: 0, On: true,
		Device: b.store.Devices[0],
	}); err != nil {
		t.Fatal(err)
	}
	nw := 5.0
	b.deliver(b.cloudUpdates([]ewelink.Device{{
		ID: "p", Switches: []string{"on"},
		Meters: []ewelink.Meter{{Watts: &nw}},
	}}))
	m := b.store.Devices[0].Meter(0)
	if m.Watts == nil || *m.Watts != 5 || m.Volts == nil || *m.Volts != 230 || m.Wh == nil || *m.Wh != 10 {
		t.Fatalf("partial meter %+v", m)
	}
	b.deliver(b.cloudUpdates([]ewelink.Device{{
		ID: "p", Switches: []string{"off"},
	}}))
	m = b.store.Devices[0].Meter(0)
	if m.Watts == nil || *m.Watts != 5 || m.Volts == nil || *m.Volts != 230 || m.Wh == nil || *m.Wh != 10 {
		t.Fatalf("nil meters cleared %+v", m)
	}
	if b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "off" {
		t.Fatal("switch was not adopted")
	}
}

func TestSwitchAdvertKeepsEarlierLANWatts(t *testing.T) {
	old := 1.0
	br, ct := 40, 10
	plug := ewelink.Device{
		ID: "p", Name: "Plug", UIID: 190, Key: "k",
		Route: ewelink.RouteCloud, Channels: 1,
		Traits:   []string{"switch", "power", "temperature"},
		Switches: []string{"off"},
		Meters:   []ewelink.Meter{{Watts: &old}},
	}
	bulb := ewelink.Device{
		ID: "bed", Name: "Bedroom", UIID: 135, Key: "k",
		Route: ewelink.RouteCloud, Channels: 1, Traits: []string{"light"},
		Switches: []string{"on"}, Brightness: &br, Warmth: &ct,
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{plug, bulb}}}
	if _, err := openAccessory(context.Background(), b, accessory{
		Key: "p/0", Name: "Plug", Vendor: "Sonoff", Outlet: 0, Device: plug,
	}); err != nil {
		t.Fatal(err)
	}
	bed, err := openAccessory(context.Background(), b, accessory{
		Key: "bed/0", Name: "Bedroom", Vendor: "Sonoff", Outlet: 0, On: true, Light: true, Device: bulb,
	})
	if err != nil {
		t.Fatal(err)
	}
	cloudW := 9.0
	cloudC := 30.0
	cloudBr, cloudCt := 5, 80
	batch := b.cloudUpdates([]ewelink.Device{
		{ID: "p", Switches: []string{"off"}, Meters: []ewelink.Meter{{Watts: &cloudW}}, Celsius: &cloudC},
		{ID: "bed", Switches: []string{"on"}, Brightness: &cloudBr, Warmth: &cloudCt},
	})
	if len(batch) == 0 {
		t.Fatal("no cloud batch")
	}
	b.deliver(b.absorbPlain("p", ewelink.Found{IP: "10.3.1.118", Port: 8081, Raw: "pow", IV: "iv"}, `{"switch":"on","power":200,"currentTemperature":"21"}`))
	b.deliver(b.absorbPlain("bed", ewelink.Found{IP: "10.3.1.20", Port: 8081, Raw: "lvl", IV: "iv"}, `{"switch":"on","ltype":"nightLight","nightLight":{"br":30,"ct":15}}`))
	b.deliver(b.absorbPlain("p", ewelink.Found{IP: "10.3.1.118", Port: 8081, Raw: "sw", IV: "iv"}, `{"switch":"on"}`))
	b.deliver(b.absorbPlain("bed", ewelink.Found{IP: "10.3.1.20", Port: 8081, Raw: "swb", IV: "iv"}, `{"switch":"on"}`))
	b.applyReadings(batch)
	if got := b.store.Devices[0].Meter(0).Watts; got == nil || *got != 2 {
		t.Fatalf("lan watts %v", got)
	}
	if got := b.store.Devices[0].Celsius; got == nil || *got != 21 {
		t.Fatalf("lan celsius %v", got)
	}
	if !b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "on" {
		t.Fatal("switch-only advert lost the lan switch")
	}
	if got := b.store.Devices[1].Brightness; got == nil || *got != 30 {
		t.Fatalf("lan brightness %v", got)
	}
	if got := b.store.Devices[1].Warmth; got == nil || *got != 15 {
		t.Fatalf("lan warmth %v", got)
	}
	if currentLevel(t, bed) != brightnessToLevel(30) {
		t.Fatalf("list level %d", currentLevel(t, bed))
	}
}

func TestSocketWattSurvivesTheListSnap(t *testing.T) {
	w := 1.0
	c := 18.0
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{{
		ID: "p", UIID: 32, Switches: []string{"off"},
		Meters:  []ewelink.Meter{{Watts: &w}},
		Celsius: &c,
	}}}}
	cloudW := 4.0
	cloudC := 30.0
	batch := b.cloudUpdates([]ewelink.Device{{
		ID:      "p",
		Meters:  []ewelink.Meter{{Watts: &cloudW}},
		Celsius: &cloudC,
	}})
	if len(batch) == 0 {
		t.Fatal("no list batch")
	}
	if got := b.store.Devices[0].Meter(0).Watts; got == nil || *got != 1 {
		t.Fatalf("list wrote watts early %v", got)
	}
	pushed := b.absorbCloud(ewelink.CloudPush{ID: "p", Params: json.RawMessage(`{"power":9}`)})
	if len(pushed) == 0 {
		t.Fatal("socket watt")
	}
	if got := b.store.Devices[0].Meter(0).Watts; got == nil || *got != 9 {
		t.Fatalf("socket watts %v", got)
	}
	b.commitListed(batch)
	b.applyReadings(batch)
	if got := b.store.Devices[0].Meter(0).Watts; got == nil || *got != 9 {
		t.Fatalf("list snap restored watts %v", got)
	}
	if got := b.store.Devices[0].Celsius; got == nil || *got != 30 {
		t.Fatalf("list climate %v", got)
	}
}

func TestCommitListedLeavesALANAdvert(t *testing.T) {
	plugW := 3.0
	plugC := 19.0
	roomW := 7.0
	roomC := 18.0
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{
		{
			ID: "p", UIID: 190, Switches: []string{"off"},
			Traits:  []string{"switch", "power"},
			Meters:  []ewelink.Meter{{Watts: &plugW}},
			Celsius: &plugC,
		},
		{
			ID: "r", Switches: []string{"on"},
			Meters:  []ewelink.Meter{{Watts: &roomW}},
			Celsius: &roomC,
		},
	}}}
	cloudC := 30.0
	batch := b.cloudUpdates([]ewelink.Device{
		{ID: "p", Switches: []string{"on"}},
		{ID: "r", Celsius: &cloudC},
	})
	if len(batch) < 2 {
		t.Fatalf("batch %d", len(batch))
	}
	b.absorbPlain("p", ewelink.Found{IP: "10.3.1.118", Port: 8081, Raw: "p", IV: "iv"}, `{"switch":"on","power":200,"currentTemperature":"21"}`)
	b.absorbPlain("r", ewelink.Found{IP: "10.3.1.119", Port: 8081, Raw: "r", IV: "iv"}, `{"power":5,"currentTemperature":"22"}`)
	b.commitListed(batch)
	plug := b.store.Devices[0]
	if got := plug.Meter(0).Watts; got == nil || *got != 2 {
		t.Fatalf("plug watts %v", got)
	}
	if got := plug.Celsius; got == nil || *got != 21 {
		t.Fatalf("plug celsius %v", got)
	}
	room := b.store.Devices[1]
	if got := room.Meter(0).Watts; got == nil || *got != 5 {
		t.Fatalf("room watts %v", got)
	}
	if got := room.Celsius; got == nil || *got != 22 {
		t.Fatalf("room celsius %v", got)
	}
}

func TestSnapshotStoreCopiesLiveFields(t *testing.T) {
	w := 4.0
	c := 21.0
	h := 40.0
	br := 30
	warm := 10
	live := ewelink.Store{Devices: []ewelink.Device{{
		ID:         "p",
		Switches:   []string{"on", "off"},
		Names:      []string{"Lamp"},
		Traits:     []string{"switch", "power"},
		Meters:     []ewelink.Meter{{Watts: &w}},
		Celsius:    &c,
		Humidity:   &h,
		Brightness: &br,
		Warmth:     &warm,
	}}}
	snap := snapshotStore(live)
	dev := &live.Devices[0]
	dev.Switches[0] = "off"
	dev.Names[0] = "Other"
	dev.Traits[0] = "light"
	*dev.Meters[0].Watts = 9
	*dev.Celsius = 1
	*dev.Humidity = 2
	*dev.Brightness = 1
	*dev.Warmth = 3
	got := snap.Devices[0]
	if &got.Switches[0] == &dev.Switches[0] || got.Switches[0] != "on" || got.Switches[1] != "off" {
		t.Fatalf("switches %v", got.Switches)
	}
	if &got.Names[0] == &dev.Names[0] || got.Names[0] != "Lamp" {
		t.Fatalf("names %v", got.Names)
	}
	if &got.Traits[0] == &dev.Traits[0] || got.Traits[0] != "switch" {
		t.Fatalf("traits %v", got.Traits)
	}
	if got.Meters[0].Watts == dev.Meters[0].Watts || got.Meters[0].Watts == nil || *got.Meters[0].Watts != 4 {
		t.Fatalf("watts pointer shared")
	}
	if got.Celsius == dev.Celsius || got.Celsius == nil || *got.Celsius != 21 {
		t.Fatalf("celsius %v", got.Celsius)
	}
	if got.Humidity == dev.Humidity || got.Humidity == nil || *got.Humidity != 40 {
		t.Fatalf("humidity %v", got.Humidity)
	}
	if got.Brightness == dev.Brightness || got.Brightness == nil || *got.Brightness != 30 {
		t.Fatalf("brightness %v", got.Brightness)
	}
	if got.Warmth == dev.Warmth || got.Warmth == nil || *got.Warmth != 10 {
		t.Fatalf("warmth %v", got.Warmth)
	}
}

func TestSameAdvertRetriesASwitchHeldByTheOrderLock(t *testing.T) {
	dev := ewelink.Device{
		ID: "p", Name: "Plug", Key: "k",
		Route: ewelink.RouteLAN, Channels: 1, Traits: []string{"switch"},
		Switches: []string{"on"},
	}
	b := &bridge{store: ewelink.Store{Devices: []ewelink.Device{dev}}}
	if _, err := openAccessory(context.Background(), b, accessory{
		Key: "p/0", Name: "Plug", Vendor: "Sonoff", Outlet: 0, On: true, Device: dev,
	}); err != nil {
		t.Fatal(err)
	}
	found := ewelink.Found{IP: "10.3.1.118", Port: 8081, Raw: "sw", IV: "iv", Seq: 3}
	plain := `{"switch":"off"}`
	order := b.deviceOrder("p")
	order.Lock()
	b.deliver(b.absorbPlain("p", found, plain))
	if !b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "on" {
		t.Fatalf("lock moved the switch home %v store %v", b.switches[0].srv.OnOff(), b.store.Devices[0].Switches)
	}
	order.Unlock()
	b.deliver(b.absorbPlain("p", found, plain))
	if b.switches[0].srv.OnOff() || b.store.Devices[0].Switches[0] != "off" {
		t.Fatalf("retry home %v store %v", b.switches[0].srv.OnOff(), b.store.Devices[0].Switches)
	}
}
