package matter

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"time"

	"thingfabric.dev/go-fabric/contract"
	"thingfabric.dev/go-fabric/device"

	"keep/internal/ewelink"
	"keep/internal/reading"
)

const (
	// switchQuiet is how long a Home tap keeps an outside reading from
	// writing that device's switch back. The outside copy can still show
	// the old position after the plug has already moved.
	switchQuiet = 20 * time.Second
	// listEvery is how often the thing list is read again. The socket
	// carries a change. This call is only to notice that the monthly
	// quota is back, and to pick up a device added since startup.
	// One home is two HTTP calls. Every 15 minutes stays near 6,000 a
	// month, inside the free app's 50,000.
	listEvery = 15 * time.Minute
)

func openTemperature(ctx context.Context, b *bridge, a accessory) (*device.Device, error) {
	c := &climate{b: b, id: a.Device.ID, class: contract.MeasurementTemperature}
	d, err := device.NewTemperatureSensor(ctx, accessoryOptions(a), device.Measurement(c), basicInfo(a))
	if err != nil {
		return nil, err
	}
	if b != nil {
		b.probes = append(b.probes, c)
	}
	return d.Device, nil
}

func openHumidity(ctx context.Context, b *bridge, a accessory) (*device.Device, error) {
	c := &climate{b: b, id: a.Device.ID, class: contract.MeasurementHumidity}
	d, err := device.NewHumiditySensor(ctx, accessoryOptions(a), device.Measurement(c), basicInfo(a))
	if err != nil {
		return nil, err
	}
	if b != nil {
		b.probes = append(b.probes, c)
	}
	return d.Device, nil
}

// climate is one probe. Temperature is degrees Celsius. Humidity is
// percent relative humidity. The library scales both.
type climate struct {
	listeners
	b     *bridge
	id    string
	class contract.MeasurementClass
}

func (c *climate) MatterMeasurementClass() contract.MeasurementClass {
	if c == nil {
		return contract.MeasurementNone
	}
	return c.class
}

func (c *climate) MatterFloatValue() (float64, bool) {
	if c == nil || c.b == nil {
		return 0, false
	}
	c.b.mu.Lock()
	defer c.b.mu.Unlock()
	dev, ok := deviceByID(c.b.store.Devices, c.id)
	if !ok {
		return 0, false
	}
	v := dev.Celsius
	if c.class == contract.MeasurementHumidity {
		v = dev.Humidity
	}
	if v == nil {
		return 0, false
	}
	return *v, true
}

// listeners is the subscription list for one reading. poke calls them
// with no lock held: a callback may take the bridge lock, and a reading
// takes that lock.
type listeners struct {
	mu   sync.Mutex
	subs []func()
}

func (l *listeners) OnMatterValueChanged(cb func()) func() {
	if cb == nil {
		return func() {}
	}
	l.mu.Lock()
	l.subs = append(l.subs, cb)
	i := len(l.subs) - 1
	l.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			if i < len(l.subs) {
				l.subs[i] = nil
			}
			l.mu.Unlock()
		})
	}
}

func (l *listeners) poke() {
	l.mu.Lock()
	subs := slices.Clone(l.subs)
	l.mu.Unlock()
	for _, cb := range subs {
		if cb != nil {
			cb()
		}
	}
}

// plugMeter is one channel's electrical reading. Home reads it on the
// plug. Watts, volts and watt-hours are the ordinary units. Current is
// milliamps, which is the unit the power cluster expects.
type plugMeter struct {
	listeners
	b      *bridge
	id     string
	outlet int
	// hasEnergy is fixed at construction from a watt-hour reading. The
	// energy cluster cannot be added on a later poll.
	hasEnergy bool
}

func (m *plugMeter) reading() ewelink.Meter {
	if m == nil || m.b == nil {
		return ewelink.Meter{}
	}
	m.b.mu.Lock()
	defer m.b.mu.Unlock()
	dev, ok := deviceByID(m.b.store.Devices, m.id)
	if !ok {
		return ewelink.Meter{}
	}
	return dev.Meter(m.outlet)
}

func (m *plugMeter) MatterFloatValue() (float64, bool) {
	r := m.reading()
	if r.Watts == nil {
		return 0, false
	}
	return *r.Watts, true
}

func (m *plugMeter) ActivePower() (float64, bool) { return m.MatterFloatValue() }

func (m *plugMeter) Voltage() (float64, bool) {
	r := m.reading()
	if r.Volts == nil {
		return 0, false
	}
	return *r.Volts, true
}

func (m *plugMeter) Current() (float64, bool) {
	r := m.reading()
	if r.Amps == nil {
		return 0, false
	}
	return *r.Amps * 1000, true
}

func (m *plugMeter) Frequency() (float64, bool) { return 0, false }

func (m *plugMeter) Energy() (float64, bool) {
	r := m.reading()
	if r.Wh == nil {
		return 0, false
	}
	return *r.Wh, true
}

func (m *plugMeter) HasEnergy() bool { return m.hasEnergy }

// watch follows the cloud socket and retries the thing list slowly.
// The socket pushes a change. The list is what fails while the monthly
// quota is used up, and what brings a new device in once the quota returns.
func (b *bridge) watch(ctx context.Context, out chan<- reading.Update) {
	if b == nil || b.store.AT == "" {
		return
	}
	b.mu.Lock()
	idle := len(b.meters) == 0 && len(b.probes) == 0 && len(b.switches) == 0
	b.mu.Unlock()
	if idle {
		return
	}
	pushes := make(chan ewelink.CloudPush, 32)
	go func() {
		b.cloudLoop(ctx, pushes)
		close(pushes)
	}()
	go b.listLoop(ctx, out)
	for {
		select {
		case <-ctx.Done():
			return
		case p, ok := <-pushes:
			if !ok {
				return
			}
			if !b.sendReadings(ctx, out, b.absorbCloud(p)) {
				return
			}
		}
	}
}

func (b *bridge) cloudLoop(ctx context.Context, out chan<- ewelink.CloudPush) {
	var wait time.Duration
	var logged string
	var announced bool
	var refreshed time.Time
	for {
		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		// The list retry may have replaced devices or the account key
		// since the last handshake. Read them again for this attempt.
		b.mu.Lock()
		s := b.store
		s.Devices = slices.Clone(b.store.Devices)
		b.mu.Unlock()
		started := time.Now()
		err := ewelink.DialCloud(ctx, &s, func() {
			if announced {
				return
			}
			announced = true
			fmt.Println("Listening for cloud updates.")
		}, out)
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) >= time.Minute {
			wait = 15 * time.Second
			logged = ""
		} else if wait < 15*time.Second {
			wait = 15 * time.Second
		} else if wait < 5*time.Minute {
			wait *= 2
		}
		if errors.Is(err, ewelink.ErrToken) && time.Since(refreshed) > 30*time.Minute {
			refreshed = time.Now()
			next, rerr := ewelink.RefreshToken(s)
			if rerr == nil {
				s.AT = next.AT
				s.RT = next.RT
				b.keepToken(next.AT, next.RT)
				wait = 0
				logged = ""
				continue
			}
			err = rerr
		}
		if err == nil {
			err = fmt.Errorf("eWeLink websocket: closed")
		}
		msg := err.Error()
		if msg != logged {
			fmt.Fprintf(os.Stderr, "cloud: %v\n", err)
			logged = msg
		}
	}
}

// listLoop reads the thing list on a slow timer. A failure is reported
// once. The next success is reported once, which is the quota coming back.
func (b *bridge) listLoop(ctx context.Context, out chan<- reading.Update) {
	t := time.NewTicker(listEvery)
	defer t.Stop()
	var logged string
	down := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			updates, err := b.refreshList()
			if err != nil {
				down = true
				msg := err.Error()
				if msg != logged {
					fmt.Fprintf(os.Stderr, "cloud list: %v\n", err)
					logged = msg
				}
				continue
			}
			logged = ""
			if down {
				fmt.Fprintln(os.Stderr, "cloud list updated")
				down = false
			}
			if !b.sendReadings(ctx, out, updates) {
				return
			}
		}
	}
}

func (b *bridge) refreshList() ([]reading.Update, error) {
	b.mu.Lock()
	snap := b.store
	snap.Devices = slices.Clone(b.store.Devices)
	b.mu.Unlock()
	next, err := ewelink.RefreshDevices(snap)
	if err != nil {
		return nil, err
	}
	return b.installList(next), nil
}

// installList folds a thing list into the running store. Routes, addresses,
// and switches stay as this process learned them. Readings are drawn by
// cloudUpdates, which leaves a device heard on the LAN lately alone.
// A device the list has and the store does not is appended. Home shows it
// on the next start.
func (b *bridge) installList(next ewelink.Store) []reading.Update {
	b.mu.Lock()
	if next.APIKey != "" {
		b.store.APIKey = next.APIKey
	}
	index := map[string]int{}
	for i := range b.store.Devices {
		index[b.store.Devices[i].ID] = i
	}
	for _, d := range next.Devices {
		i, ok := index[d.ID]
		if !ok {
			b.store.Devices = append(b.store.Devices, d)
			continue
		}
		cur := &b.store.Devices[i]
		cur.Name = d.Name
		cur.Home = d.Home
		cur.Online = d.Online
		cur.Model = d.Model
		cur.Product = d.Product
		cur.UIID = d.UIID
		if d.Key != "" {
			cur.Key = d.Key
		}
		if d.APIKey != "" {
			cur.APIKey = d.APIKey
		}
	}
	b.mu.Unlock()
	updates := b.cloudUpdates(next.Devices)
	b.mu.Lock()
	save := b.store
	save.Devices = slices.Clone(b.store.Devices)
	b.mu.Unlock()
	if err := ewelink.SaveStore(save); err != nil {
		fmt.Fprintf(os.Stderr, "cloud list: %v\n", err)
	}
	return updates
}

func (b *bridge) keepToken(at, rt string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.store.AT = at
	if rt != "" {
		b.store.RT = rt
	}
	if err := ewelink.SaveStore(b.store); err != nil {
		fmt.Fprintf(os.Stderr, "cloud token: %v\n", err)
	}
}

// absorbCloud folds one socket report into the store. A device heard on
// the LAN recently keeps that advertisement: the socket is the path for
// a plug this subnet is not talking to.
func (b *bridge) absorbCloud(p ewelink.CloudPush) []reading.Update {
	if b == nil || p.ID == "" {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	i := deviceIndex(b.store.Devices, p.ID)
	if i < 0 {
		return nil
	}
	cur := &b.store.Devices[i]
	if p.Online != nil {
		cur.Online = *p.Online
	}
	taken := time.Now()
	if b.heardOnLAN(p.ID, taken) {
		return nil
	}
	if len(p.Params) == 0 || p.Params[0] != '{' {
		return nil
	}
	next := cloneDevice(*cur)
	ewelink.ApplyAdvertised(&next, string(p.Params))
	return changedReadings(p.ID, cur, &next, taken)
}

// takeCloud copies a cloud snapshot onto devices this subnet has not
// announced lately, then draws the changes. A failed refresh never
// reaches here, so a LAN reading stays while the internet is down.
func (b *bridge) takeCloud(fresh []ewelink.Device) {
	b.applyReadings(b.cloudUpdates(fresh))
}

// cloudUpdates copies a cloud snapshot onto devices this subnet has not
// announced lately. It does not touch Home; the readings channel does.
func (b *bridge) cloudUpdates(fresh []ewelink.Device) []reading.Update {
	b.mu.Lock()
	now := time.Now()
	taken := now
	kept := map[string]ewelink.Device{}
	before := map[string]storedLight{}
	for _, d := range b.store.Devices {
		if b.heardOnLAN(d.ID, now) {
			kept[d.ID] = cloneReadings(d)
			continue
		}
		before[d.ID] = storedLight{br: cloneInt(d.Brightness), ct: cloneInt(d.Warmth)}
	}
	ewelink.CopyReadings(b.store.Devices, fresh)
	for i := range b.store.Devices {
		prev, ok := kept[b.store.Devices[i].ID]
		if !ok {
			continue
		}
		restoreReadings(&b.store.Devices[i], prev)
	}
	var lights []string
	for i := range b.store.Devices {
		id := b.store.Devices[i].ID
		prev, ok := before[id]
		if !ok {
			continue
		}
		if !sameInt(prev.br, b.store.Devices[i].Brightness) || !sameInt(prev.ct, b.store.Devices[i].Warmth) {
			lights = append(lights, id)
		}
	}
	meters := make([]*plugMeter, 0, len(b.meters))
	for _, m := range b.meters {
		if _, ok := kept[m.id]; !ok {
			meters = append(meters, m)
		}
	}
	probes := make([]*climate, 0, len(b.probes))
	for _, p := range b.probes {
		if _, ok := kept[p.id]; !ok {
			probes = append(probes, p)
		}
	}
	now = time.Now()
	cloud := make([]ewelink.Device, 0, len(fresh))
	for _, d := range fresh {
		if b.heardOnLAN(d.ID, now) {
			continue
		}
		cloud = append(cloud, d)
	}
	var updates []reading.Update
	for _, d := range cloud {
		for i, word := range d.Switches {
			if word != "on" && word != "off" {
				continue
			}
			on := word == "on"
			updates = append(updates, reading.Update{ID: d.ID, Outlet: i, Switch: &on, Cloud: taken})
		}
	}
	for _, id := range lights {
		dev, ok := deviceByID(b.store.Devices, id)
		if !ok {
			continue
		}
		updates = append(updates, reading.Update{ID: id, Level: &reading.Level{
			Brightness: cloneInt(dev.Brightness),
			Warmth:     cloneInt(dev.Warmth),
		}, Cloud: taken})
	}
	for _, m := range meters {
		if m == nil {
			continue
		}
		p := &reading.Power{}
		if dev, ok := deviceByID(b.store.Devices, m.id); ok {
			p = powerOf(dev.Meter(m.outlet))
		}
		updates = append(updates, reading.Update{ID: m.id, Outlet: m.outlet, Power: p, Cloud: taken})
	}
	seen := map[string]struct{}{}
	for _, p := range probes {
		if p == nil {
			continue
		}
		if _, ok := seen[p.id]; ok {
			continue
		}
		seen[p.id] = struct{}{}
		c := &reading.Climate{}
		if dev, ok := deviceByID(b.store.Devices, p.id); ok {
			c.Celsius = cloneFloat(dev.Celsius)
			c.Humidity = cloneFloat(dev.Humidity)
		}
		updates = append(updates, reading.Update{ID: p.id, Climate: c, Cloud: taken})
	}
	b.mu.Unlock()
	return updates
}

type storedLight struct {
	br *int
	ct *int
}

func cloneInt(v *int) *int {
	if v == nil {
		return nil
	}
	n := *v
	return &n
}

func cloneFloat(v *float64) *float64 {
	if v == nil {
		return nil
	}
	n := *v
	return &n
}

// adoptSwitches copies a switch that moved outside Home onto the tile.
// The OnOff server is told with Set, which reports the value and does
// not send it back to the plug. A Home tap holds the device quiet so a
// stale reading cannot undo it.
func (b *bridge) adoptSwitches(fresh []ewelink.Device) {
	if b == nil || len(fresh) == 0 {
		return
	}
	byID := make(map[string]ewelink.Device, len(fresh))
	for _, d := range fresh {
		byID[d.ID] = d
	}
	type step struct {
		view switchView
		on   bool
	}
	var steps []step
	b.mu.Lock()
	now := time.Now()
	for _, view := range b.switches {
		if b.switchHeld(view.id, now) {
			continue
		}
		n, ok := byID[view.id]
		if !ok || view.outlet < 0 || view.outlet >= len(n.Switches) {
			continue
		}
		word := n.Switches[view.outlet]
		if word != "on" && word != "off" {
			continue
		}
		on := word == "on"
		if view.srv.OnOff() == on && b.storedOn(view.id, view.outlet) == on {
			continue
		}
		steps = append(steps, step{view: view, on: on})
	}
	b.mu.Unlock()
	for _, step := range steps {
		order := b.deviceOrder(step.view.id)
		if !order.TryLock() {
			continue
		}
		b.mu.Lock()
		if b.switchHeld(step.view.id, time.Now()) {
			b.mu.Unlock()
			order.Unlock()
			continue
		}
		b.setStoredSwitch(step.view.id, step.view.outlet, step.on)
		b.mu.Unlock()
		if step.view.srv.OnOff() != step.on {
			step.view.srv.Set(step.on)
		}
		order.Unlock()
	}
}

func (b *bridge) switchHeld(id string, now time.Time) bool {
	until, ok := b.quiet[id]
	return ok && now.Before(until)
}

func (b *bridge) holdSwitch(id string) {
	if b.quiet == nil {
		b.quiet = map[string]time.Time{}
	}
	b.quiet[id] = time.Now().Add(switchQuiet)
}

func (b *bridge) storedOn(id string, outlet int) bool {
	dev, ok := deviceByID(b.store.Devices, id)
	if !ok || outlet < 0 || outlet >= len(dev.Switches) {
		return false
	}
	return dev.Switches[outlet] == "on"
}

func (b *bridge) setStoredSwitch(id string, outlet int, on bool) {
	word := "off"
	if on {
		word = "on"
	}
	for i := range b.store.Devices {
		if b.store.Devices[i].ID != id {
			continue
		}
		d := &b.store.Devices[i]
		for len(d.Switches) <= outlet {
			d.Switches = append(d.Switches, "off")
		}
		d.Switches[outlet] = word
		return
	}
}

func deviceByID(devices []ewelink.Device, id string) (ewelink.Device, bool) {
	for _, d := range devices {
		if d.ID == id {
			return d, true
		}
	}
	return ewelink.Device{}, false
}
