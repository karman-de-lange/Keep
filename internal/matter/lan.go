package matter

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"keep/internal/ewelink"
	"keep/internal/reading"
)

const (
	// lanQueryWait is how long one ask sits open for replies.
	lanQueryWait = 1500 * time.Millisecond
	// lanQueryGap is the pause between asks. A switch change is also
	// announced on its own, so this ask is what carries watts.
	lanQueryGap = 500 * time.Millisecond
	// lanFreshFor is how long a LAN advertisement keeps the cloud from
	// replacing that device.
	lanFreshFor = 45 * time.Second
	// meterQuiet spaces watt and climate reports so a slow ack cannot fill the session.
	meterQuiet = 30 * time.Second
	// wattStep is a change drawn at once. Smaller jitter waits out
	// meterQuiet. A pump or a heater clears it. House load does not.
	wattStep = 50
	voltStep = 2
	ampStep  = 0.2
	whStep   = 10
	// seqHold is how long an older sequence is still older. A plug that
	// rebooted and started its counter again is accepted after this.
	seqHold = 5 * time.Second
)

// followLAN watches the local network. Sightings are decrypted here.
// Home is updated from the readings channel, not in this goroutine.
func (b *bridge) followLAN(ctx context.Context, out chan<- reading.Update) {
	if b == nil || ctx.Err() != nil {
		return
	}
	sightings := make(chan ewelink.Sighting, 64)
	go b.queryLAN(ctx, sightings)
	go b.listenLAN(ctx, sightings)
	go b.decodeLAN(ctx, sightings, out)
}

func (b *bridge) listenLAN(ctx context.Context, out chan<- ewelink.Sighting) {
	ready := make(chan struct{})
	errc := make(chan error, 1)
	go func() {
		errc <- ewelink.ListenLAN(ctx, out, ready)
	}()
	select {
	case <-ctx.Done():
		return
	case <-ready:
		fmt.Println("Listening for plugs on the LAN.")
	case err := <-errc:
		if err != nil && ctx.Err() == nil {
			fmt.Fprintf(os.Stderr, "lan listen: %v\n", err)
			fmt.Fprintln(os.Stderr, "asking each plug on the LAN")
		}
		return
	}
	err := <-errc
	if err != nil && ctx.Err() == nil {
		fmt.Fprintf(os.Stderr, "lan listen: %v\n", err)
	}
}

func (b *bridge) queryLAN(ctx context.Context, out chan<- ewelink.Sighting) {
	logged := false
	for {
		if ctx.Err() != nil {
			return
		}
		found, err := ewelink.ScanLAN(lanQueryWait)
		if err != nil {
			if !logged {
				fmt.Fprintf(os.Stderr, "lan scan: %v\n", err)
				logged = true
			}
		} else {
			for id, f := range found {
				select {
				case <-ctx.Done():
					return
				case out <- ewelink.Sighting{ID: id, Found: f}:
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(lanQueryGap):
		}
	}
}

func (b *bridge) decodeLAN(ctx context.Context, in <-chan ewelink.Sighting, out chan<- reading.Update) {
	for {
		select {
		case <-ctx.Done():
			return
		case s := <-in:
			b.mu.Lock()
			dev, found := deviceByID(b.store.Devices, s.ID)
			b.mu.Unlock()
			plain := ""
			if found {
				plain = ewelink.DecryptTXT(s.Found, dev.Key)
			}
			if !b.sendReadings(ctx, out, b.absorbPlain(s.ID, s.Found, plain)) {
				return
			}
		}
	}
}

func (b *bridge) sendReadings(ctx context.Context, out chan<- reading.Update, batch []reading.Update) bool {
	for _, u := range batch {
		select {
		case <-ctx.Done():
			return false
		case out <- u:
		}
	}
	return true
}

// runReadings stores each update and draws it onto the tile it names.
func (b *bridge) runReadings(ctx context.Context, in <-chan reading.Update) {
	if b == nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case u, ok := <-in:
			if !ok {
				return
			}
			b.applyReading(u)
		}
	}
}

// deliver applies readings the same way the channel consumer does. Tests
// use it so they do not have to wait on the network.
func (b *bridge) deliver(batch []reading.Update) {
	b.applyReadings(batch)
}

func (b *bridge) applyReadings(batch []reading.Update) {
	for _, u := range batch {
		b.applyReading(u)
	}
}

func (b *bridge) applyReading(u reading.Update) {
	if b == nil || u.ID == "" {
		return
	}
	// Cloud time is when the snapshot was taken. Each quantity a LAN body
	// has carried since then stays. A later switch-only body does not
	// clear an earlier meter, climate, or level.
	var levelHeld bool
	if !u.Cloud.IsZero() {
		b.mu.Lock()
		meterLAN := b.lanMeter[u.ID].After(u.Cloud)
		climateLAN := b.lanClimate[u.ID].After(u.Cloud)
		levelLAN := b.lanLevel[u.ID].After(u.Cloud)
		heard := b.lanAt[u.ID].After(u.Cloud)
		b.mu.Unlock()
		levelHeld = levelLAN
		if heard {
			if u.Power != nil && !meterLAN {
				b.writeSnap(u.ID, u.Cloud, true, false)
			}
			if u.Climate != nil && !climateLAN {
				b.writeSnap(u.ID, u.Cloud, false, true)
			}
			if u.Power != nil {
				b.pokeOutlet(u.ID, u.Outlet)
			}
			if u.Climate != nil {
				b.pokeClimate(u.ID)
			}
			if u.Level == nil || levelLAN || !b.showLight(u.ID, u.Level) {
				u.Level = nil
			}
			b.syncLatestFromStore(u)
			return
		}
		if u.Power != nil {
			b.writeSnap(u.ID, u.Cloud, true, false)
		}
		if u.Climate != nil {
			b.writeSnap(u.ID, u.Cloud, false, true)
		}
	}
	// Level is stored only after showLight accepts it. Quiet or a held
	// order lock leaves the slider where the command put it.
	level := u.Level
	u.Level = nil
	b.keepLatest(u)
	if strings.HasPrefix(u.ID, "victron/") {
		if b.gx != nil {
			b.gx.apply(u)
		}
		return
	}
	if u.Switch != nil {
		b.adoptOutlet(u.ID, u.Outlet, *u.Switch)
	}
	if u.Power != nil {
		b.pokeOutlet(u.ID, u.Outlet)
	}
	if u.Climate != nil {
		b.pokeClimate(u.ID)
	}
	if level != nil && !levelHeld && b.showLight(u.ID, level) {
		u.Level = level
		b.keepLatest(u)
	}
}

// keepLatest merges a reading onto the last value for its id. A nil field
// is not in this update, so it leaves what was already stored.
func (b *bridge) keepLatest(u reading.Update) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.latest == nil {
		b.latest = map[string]reading.Update{}
	}
	key := latestKey(u)
	prev := b.latest[key]
	prev.ID = u.ID
	prev.Outlet = u.Outlet
	if u.Power != nil {
		prev.Power = u.Power
	}
	// A Home tap holds the device quiet and the tile keeps the tap.
	// Storing this on/off would put the tap back for a later output.
	if u.Switch != nil && !b.switchHeld(u.ID, time.Now()) {
		prev.Switch = u.Switch
	}
	// Only a level showLight already applied is passed in. Checking
	// switchHeld here would still record one during the send.
	if u.Level != nil {
		prev.Level = u.Level
	}
	if u.Climate != nil {
		prev.Climate = u.Climate
	}
	if u.Alarm != nil {
		prev.Alarm = u.Alarm
	}
	if u.Battery != nil {
		prev.Battery = u.Battery
	}
	b.latest[key] = prev
}

// syncLatestFromStore copies power, climate, and level from the store
// after a stale cloud update was drawn. The cloud payload is not used:
// a LAN write after the snapshot can already have replaced it. The
// switch is left as it was. Level is nil when the slider was not moved.
func (b *bridge) syncLatestFromStore(u reading.Update) {
	if u.Power == nil && u.Climate == nil && u.Level == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	dev, ok := deviceByID(b.store.Devices, u.ID)
	if !ok {
		return
	}
	if b.latest == nil {
		b.latest = map[string]reading.Update{}
	}
	key := latestKey(u)
	prev := b.latest[key]
	prev.ID = u.ID
	prev.Outlet = u.Outlet
	if u.Power != nil {
		prev.Power = powerOf(dev.Meter(u.Outlet))
	}
	if u.Climate != nil {
		prev.Climate = &reading.Climate{
			Celsius:  cloneFloat(dev.Celsius),
			Humidity: cloneFloat(dev.Humidity),
		}
	}
	if u.Level != nil {
		prev.Level = &reading.Level{
			Brightness: cloneInt(dev.Brightness),
			Warmth:     cloneInt(dev.Warmth),
		}
	}
	b.latest[key] = prev
}

func latestKey(u reading.Update) string {
	if u.Outlet == 0 {
		return u.ID
	}
	return u.ID + "/" + itoa(u.Outlet)
}

func (b *bridge) adoptOutlet(id string, outlet int, on bool) {
	word := "off"
	if on {
		word = "on"
	}
	switches := make([]string, outlet+1)
	switches[outlet] = word
	b.adoptSwitches([]ewelink.Device{{ID: id, Switches: switches}})
}

func (b *bridge) pokeOutlet(id string, outlet int) {
	if !b.meterDue(id, outlet) {
		return
	}
	b.mu.Lock()
	meters := slices.Clone(b.meters)
	b.mu.Unlock()
	for _, m := range meters {
		if m != nil && m.id == id && m.outlet == outlet {
			m.poke()
		}
	}
}

func (b *bridge) pokeClimate(id string) {
	if !b.climateDue(id) {
		return
	}
	b.mu.Lock()
	probes := slices.Clone(b.probes)
	b.mu.Unlock()
	for _, p := range probes {
		if p != nil && p.id == id {
			p.poke()
		}
	}
}

// absorbPlain folds one decrypted advertisement into the store. Switches
// are left for adoptSwitches, and a bulb's brightness is left for
// showLight, so a Home drag is not undone. Meters and probes are written
// here. An IP promotes that one device onto the LAN. Other devices stay
// as they are.
func (b *bridge) absorbPlain(id string, f ewelink.Found, plain string) []reading.Update {
	if b == nil || id == "" {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	i := deviceIndex(b.store.Devices, id)
	if i < 0 {
		return nil
	}
	cur := &b.store.Devices[i]
	noteAddress(cur, f)
	if plain == "" {
		return nil
	}
	// A query that was already in flight answers with the previous status,
	// and that packet can arrive after the new one. The sequence is the
	// device's own clock for that status.
	if f.Seq > 0 && b.lanSeq[id] > f.Seq && time.Since(b.lanAt[id]) < seqHold {
		return nil
	}
	b.noteCarry(id, plain)
	sig := f.Raw + "\n" + f.IV
	if f.Raw != "" && b.lanTxt[id] == sig {
		b.touchLAN(id)
		return b.sameAdvert(id, cur, plain)
	}
	next := cloneDevice(*cur)
	ewelink.ApplyAdvertised(&next, plain)
	updates := changedReadings(id, cur, &next, time.Time{}, true)
	b.noteStored(id, time.Time{}, updates)
	b.touchLAN(id)
	if f.Seq > 0 {
		if b.lanSeq == nil {
			b.lanSeq = map[string]int64{}
		}
		b.lanSeq[id] = f.Seq
	}
	if f.Raw != "" {
		if b.lanTxt == nil {
			b.lanTxt = map[string]string{}
		}
		b.lanTxt[id] = sig
	}
	return updates
}

// sameAdvert applies a repeated plaintext again. A watt or climate inside
// the quiet step, or a switch or level refused while a command held the
// device, is still in this body and has not reached the tile.
func (b *bridge) sameAdvert(id string, cur *ewelink.Device, plain string) []reading.Update {
	next := cloneDevice(*cur)
	ewelink.ApplyAdvertised(&next, plain)
	updates := changedReadings(id, cur, &next, time.Time{}, true)
	b.noteStored(id, time.Time{}, updates)
	for _, u := range b.undrawn(id, cur) {
		seen := false
		for _, have := range updates {
			if have.ID != u.ID || have.Outlet != u.Outlet {
				continue
			}
			if (u.Power != nil && have.Power != nil) || (u.Climate != nil && have.Climate != nil) {
				seen = true
				break
			}
		}
		if !seen {
			updates = append(updates, u)
		}
	}
	return updates
}

// undrawn is a meter or climate the store holds and Home has not been told.
// The caller holds b.mu. meterDue and climateDue still apply the step and the quiet window.
func (b *bridge) undrawn(id string, cur *ewelink.Device) []reading.Update {
	if cur == nil {
		return nil
	}
	var updates []reading.Update
	for i := range cur.Meters {
		m := cur.Meter(i)
		if m.Watts == nil && m.Volts == nil && m.Amps == nil && m.Wh == nil {
			continue
		}
		key := "p/" + id + "/" + itoa(i)
		if prev, seen := b.reported[key]; seen && meterOne(prev.m, m) {
			continue
		}
		updates = append(updates, reading.Update{ID: id, Outlet: i, Power: powerOf(m)})
	}
	curC := reading.Climate{Celsius: cloneFloat(cur.Celsius), Humidity: cloneFloat(cur.Humidity)}
	if curC.Celsius == nil && curC.Humidity == nil {
		return updates
	}
	if prev, seen := b.climates["c/"+id]; seen && sameClimate(prev.c, curC) {
		return updates
	}
	updates = append(updates, reading.Update{ID: id, Climate: &curC})
	return updates
}

// changedReadings reports each change from next. commit writes meters and
// climate onto cur. Switches and level are not written: adoptSwitches and
// showLight accept those, and a refused one has to be offered again.
// cloud is set on a list or a socket push so a newer LAN body wins.
func changedReadings(id string, cur, next *ewelink.Device, cloud time.Time, commit bool) []reading.Update {
	var updates []reading.Update
	if !sameWords(cur.Switches, next.Switches) {
		n := len(next.Switches)
		if len(cur.Switches) > n {
			n = len(cur.Switches)
		}
		for i := 0; i < n; i++ {
			var prev, word string
			if i < len(cur.Switches) {
				prev = cur.Switches[i]
			}
			if i < len(next.Switches) {
				word = next.Switches[i]
			}
			if prev == word || (word != "on" && word != "off") {
				continue
			}
			on := word == "on"
			updates = append(updates, reading.Update{ID: id, Outlet: i, Switch: &on, Cloud: cloud})
		}
	}
	if !metersEqual(cur.Meters, next.Meters) {
		old := cur.Meters
		if commit {
			cur.Meters = cloneMeters(next.Meters)
		}
		n := len(next.Meters)
		if len(old) > n {
			n = len(old)
		}
		for i := 0; i < n; i++ {
			var a, c ewelink.Meter
			if i < len(old) {
				a = old[i]
			}
			if i < len(next.Meters) {
				c = next.Meters[i]
			}
			if meterOne(a, c) {
				continue
			}
			updates = append(updates, reading.Update{ID: id, Outlet: i, Power: powerOf(c), Cloud: cloud})
		}
	}
	if !sameFloat(cur.Celsius, next.Celsius) || !sameFloat(cur.Humidity, next.Humidity) {
		if commit {
			cur.Celsius = cloneFloat(next.Celsius)
			cur.Humidity = cloneFloat(next.Humidity)
			cur.Temp = next.Temp
			cur.Hum = next.Hum
		}
		updates = append(updates, reading.Update{ID: id, Climate: &reading.Climate{
			Celsius:  cloneFloat(next.Celsius),
			Humidity: cloneFloat(next.Humidity),
		}, Cloud: cloud})
	}
	if !sameInt(cur.Brightness, next.Brightness) || !sameInt(cur.Warmth, next.Warmth) {
		updates = append(updates, reading.Update{ID: id, Level: &reading.Level{
			Brightness: cloneInt(next.Brightness),
			Warmth:     cloneInt(next.Warmth),
		}, Cloud: cloud})
	}
	return updates
}

func powerOf(m ewelink.Meter) *reading.Power {
	return &reading.Power{
		Watts: cloneFloat(m.Watts),
		Volts: cloneFloat(m.Volts),
		Amps:  cloneFloat(m.Amps),
	}
}

func meterOne(a, b ewelink.Meter) bool {
	return sameFloat(a.Watts, b.Watts) && sameFloat(a.Volts, b.Volts) &&
		sameFloat(a.Amps, b.Amps) && sameFloat(a.Wh, b.Wh)
}

func noteAddress(d *ewelink.Device, f ewelink.Found) {
	if d == nil || f.IP == "" {
		return
	}
	if d.Route == ewelink.RouteButton || d.Route == ewelink.RouteVirtual {
		return
	}
	d.IP = f.IP
	d.Port = ewelink.ListenPort(f.Port)
	d.Route = ewelink.RouteLAN
}

// meterMark is one watt report Home has already been given.
type meterMark struct {
	at time.Time
	m  ewelink.Meter
}

// meterDue reports whether this outlet may tell Home now. A step of
// wattStep or more goes at once. Smaller jitter waits out meterQuiet.
// An unchanged reading is not drawn again.
func (b *bridge) meterDue(id string, outlet int) bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var cur ewelink.Meter
	if dev, ok := deviceByID(b.store.Devices, id); ok {
		cur = dev.Meter(outlet)
	}
	key := "p/" + id + "/" + itoa(outlet)
	if b.reported == nil {
		b.reported = map[string]meterMark{}
	}
	prev, seen := b.reported[key]
	now := time.Now()
	if seen && (meterOne(prev.m, cur) || (now.Sub(prev.at) < meterQuiet && !meterStep(prev.m, cur))) {
		return false
	}
	b.reported[key] = meterMark{at: now, m: cur}
	return true
}

// meterStep is a change large enough to draw at once.
func meterStep(a, b ewelink.Meter) bool {
	return floatStep(a.Watts, b.Watts, wattStep) ||
		floatStep(a.Volts, b.Volts, voltStep) ||
		floatStep(a.Amps, b.Amps, ampStep) ||
		floatStep(a.Wh, b.Wh, whStep)
}

// powerStep is meterStep for a GX tile, which has no watt-hour counter.
func powerStep(a, b reading.Power) bool {
	return floatStep(a.Watts, b.Watts, wattStep) ||
		floatStep(a.Volts, b.Volts, voltStep) ||
		floatStep(a.Amps, b.Amps, ampStep)
}

func floatStep(a, b *float64, step float64) bool {
	if a == nil || b == nil {
		return a != b
	}
	d := *a - *b
	if d < 0 {
		d = -d
	}
	return d >= step
}

// climateMark is the climate Home was last told, and when.
type climateMark struct {
	at time.Time
	c  reading.Climate
}

// climateDue reports whether this probe may tell Home now. Any move inside
// meterQuiet waits, and is drawn once the window has passed. An unchanged
// reading is not drawn again.
func (b *bridge) climateDue(id string) bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	dev, ok := deviceByID(b.store.Devices, id)
	if !ok {
		return false
	}
	cur := reading.Climate{Celsius: cloneFloat(dev.Celsius), Humidity: cloneFloat(dev.Humidity)}
	key := "c/" + id
	if b.climates == nil {
		b.climates = map[string]climateMark{}
	}
	prev, seen := b.climates[key]
	now := time.Now()
	if seen && (sameClimate(prev.c, cur) || now.Sub(prev.at) < meterQuiet) {
		return false
	}
	b.climates[key] = climateMark{at: now, c: cur}
	return true
}

func sameClimate(a, b reading.Climate) bool {
	return sameFloat(a.Celsius, b.Celsius) && sameFloat(a.Humidity, b.Humidity)
}

// noteCarry records a quantity this LAN body actually carried. A later
// advertisement that omits the quantity leaves the earlier time in place.
func (b *bridge) noteCarry(id, plain string) {
	now := time.Now()
	if carriesMeter(plain) {
		if b.lanMeter == nil {
			b.lanMeter = map[string]time.Time{}
		}
		b.lanMeter[id] = now
	}
	if carriesClimate(plain) {
		if b.lanClimate == nil {
			b.lanClimate = map[string]time.Time{}
		}
		b.lanClimate[id] = now
	}
	if carriesLevel(plain) {
		if b.lanLevel == nil {
			b.lanLevel = map[string]time.Time{}
		}
		b.lanLevel[id] = now
	}
}

// noteStored records a meter or climate commit from the LAN or a socket
// push. at is the socket time when that push has one. A list snap from
// before this time is left alone.
func (b *bridge) noteStored(id string, at time.Time, updates []reading.Update) {
	if at.IsZero() {
		at = time.Now()
	}
	for _, u := range updates {
		if u.Power != nil {
			if b.storedMeter == nil {
				b.storedMeter = map[string]time.Time{}
			}
			b.storedMeter[id] = at
		}
		if u.Climate != nil {
			if b.storedClimate == nil {
				b.storedClimate = map[string]time.Time{}
			}
			b.storedClimate[id] = at
		}
	}
}

func (b *bridge) touchLAN(id string) {
	if b.lanAt == nil {
		b.lanAt = map[string]time.Time{}
	}
	b.lanAt[id] = time.Now()
}

func (b *bridge) heardOnLAN(id string, now time.Time) bool {
	if b == nil || b.lanAt == nil {
		return false
	}
	t, ok := b.lanAt[id]
	return ok && now.Sub(t) < lanFreshFor
}

func deviceIndex(devices []ewelink.Device, id string) int {
	for i := range devices {
		if devices[i].ID == id {
			return i
		}
	}
	return -1
}

func cloneDevice(d ewelink.Device) ewelink.Device {
	d.Meters = cloneMeters(d.Meters)
	d.Switches = slices.Clone(d.Switches)
	d.Names = slices.Clone(d.Names)
	d.Traits = slices.Clone(d.Traits)
	d.Celsius = cloneFloat(d.Celsius)
	d.Humidity = cloneFloat(d.Humidity)
	d.Brightness = cloneInt(d.Brightness)
	d.Warmth = cloneInt(d.Warmth)
	return d
}

func cloneMeters(in []ewelink.Meter) []ewelink.Meter {
	if in == nil {
		return nil
	}
	out := make([]ewelink.Meter, len(in))
	for i, m := range in {
		out[i] = ewelink.Meter{
			Watts: cloneFloat(m.Watts),
			Volts: cloneFloat(m.Volts),
			Amps:  cloneFloat(m.Amps),
			Wh:    cloneFloat(m.Wh),
		}
	}
	return out
}

func cloneDevices(in []ewelink.Device) []ewelink.Device {
	if in == nil {
		return nil
	}
	out := make([]ewelink.Device, len(in))
	for i := range in {
		out[i] = cloneDevice(in[i])
	}
	return out
}

// snapshotStore is a copy marshal can read without b.mu. Switches are
// mutated in place under that lock; a shallow device copy shares the array.
func snapshotStore(s ewelink.Store) ewelink.Store {
	s.Devices = cloneDevices(s.Devices)
	return s
}

func carriesMeter(plain string) bool {
	m, ok := plainObject(plain)
	if !ok {
		return false
	}
	for k := range m {
		switch k {
		case "power", "voltage", "current", "totalKwh", "oneKwh", "kwh",
			"monthKwh", "dayKwh", "weekKwh", "yearKwh":
			return true
		}
		if strings.HasPrefix(k, "actPow_") || strings.HasPrefix(k, "power_") ||
			strings.HasPrefix(k, "voltage_") || strings.HasPrefix(k, "current_") ||
			strings.HasPrefix(k, "kwh_") {
			return true
		}
	}
	return false
}

func carriesClimate(plain string) bool {
	m, ok := plainObject(plain)
	if !ok {
		return false
	}
	_, temp := m["currentTemperature"]
	_, hum := m["currentHumidity"]
	return temp || hum
}

func carriesLevel(plain string) bool {
	m, ok := plainObject(plain)
	if !ok {
		return false
	}
	if _, ok := m["ltype"]; ok {
		return true
	}
	_, ok = m["white"]
	return ok
}

func plainObject(plain string) (map[string]json.RawMessage, bool) {
	if plain == "" {
		return nil, false
	}
	var m map[string]json.RawMessage
	if json.Unmarshal([]byte(plain), &m) != nil {
		return nil, false
	}
	return m, true
}

func sameWords(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func metersEqual(a, b []ewelink.Meter) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !sameFloat(a[i].Watts, b[i].Watts) || !sameFloat(a[i].Volts, b[i].Volts) ||
			!sameFloat(a[i].Amps, b[i].Amps) || !sameFloat(a[i].Wh, b[i].Wh) {
			return false
		}
	}
	return true
}

func sameFloat(a, b *float64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func sameInt(a, b *int) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}
