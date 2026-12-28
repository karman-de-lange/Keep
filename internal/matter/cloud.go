package matter

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"keep/internal/ewelink"
	"keep/internal/reading"
)

const (
	// listEvery is the quota check. The socket carries a change; this call only notices the quota is back.
	listEvery = 15 * time.Minute
)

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
	var flip []presence
	for _, d := range next.Devices {
		i, ok := index[d.ID]
		if !ok {
			b.store.Devices = append(b.store.Devices, d)
			continue
		}
		cur := &b.store.Devices[i]
		cur.Name = d.Name
		cur.Home = d.Home
		if cur.Online != d.Online {
			flip = append(flip, presence{id: d.ID, on: d.Online})
		}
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
	b.showOnline(flip)
	updates := b.cloudUpdates(next.Devices)
	b.commitListed(updates)
	b.mu.Lock()
	save := snapshotStore(b.store)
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
	i := deviceIndex(b.store.Devices, p.ID)
	if i < 0 {
		b.mu.Unlock()
		return nil
	}
	cur := &b.store.Devices[i]
	var flip []presence
	taken := time.Now()
	if p.Online != nil {
		if cur.Online != *p.Online {
			cur.Online = *p.Online
		}
		// A plug that just spoke on this subnet is still there when the
		// cloud calls it offline.
		flip = []presence{{id: p.ID, on: *p.Online || b.heardOnLAN(p.ID, taken)}}
	}
	if b.heardOnLAN(p.ID, taken) || len(p.Params) == 0 || p.Params[0] != '{' {
		b.mu.Unlock()
		b.showOnline(flip)
		return nil
	}
	next := cloneDevice(*cur)
	ewelink.ApplyAdvertised(&next, string(p.Params))
	updates := changedReadings(p.ID, cur, &next, taken, true)
	b.noteStored(p.ID, taken, updates)
	b.mu.Unlock()
	b.showOnline(flip)
	return updates
}

// takeCloud copies a cloud snapshot onto devices this subnet has not
// announced lately, then draws the changes. A failed refresh never
// reaches here, so a LAN reading stays while the internet is down.
func (b *bridge) takeCloud(fresh []ewelink.Device) {
	b.applyReadings(b.cloudUpdates(fresh))
}

// cloudUpdates reports what a list changed on a device this subnet has not
// announced lately. The store is not written here. applyReading commits
// meters and climate when the snapshot is still newer than the LAN, and
// adoptSwitches takes the switch.
func (b *bridge) cloudUpdates(fresh []ewelink.Device) []reading.Update {
	if b == nil || len(fresh) == 0 {
		return nil
	}
	taken := time.Now()
	var updates []reading.Update
	for i := range fresh {
		id := fresh[i].ID
		if id == "" {
			continue
		}
		b.mu.Lock()
		if b.heardOnLAN(id, taken) {
			b.mu.Unlock()
			continue
		}
		idx := deviceIndex(b.store.Devices, id)
		if idx < 0 {
			b.mu.Unlock()
			continue
		}
		cur := &b.store.Devices[idx]
		next := cloneDevice(*cur)
		overlayCarried(&next, &fresh[i])
		part := changedReadings(id, cur, &next, taken, false)
		if len(part) > 0 {
			b.noteSnapLocked(id, taken, &next)
		}
		b.mu.Unlock()
		updates = append(updates, part...)
	}
	return updates
}

// commitListed writes a list's meters and climate while the LAN has not
// been heard, so the saved account matches. applyReading commits again
// only when that snapshot is still newer than the LAN. Level waits for
// showLight.
func (b *bridge) commitListed(updates []reading.Update) {
	if b == nil || len(updates) == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	seen := map[string]struct{}{}
	now := time.Now()
	for _, u := range updates {
		if u.ID == "" || u.Cloud.IsZero() {
			continue
		}
		if _, ok := seen[u.ID]; ok || b.heardOnLAN(u.ID, now) {
			continue
		}
		seen[u.ID] = struct{}{}
		b.writeSnapLocked(u.ID, u.Cloud, true, true)
	}
}

// cloudSnap is one list row waiting for apply. Meters and climate are
// copied so the live store can change before the readings channel runs.
type cloudSnap struct {
	at       time.Time
	meters   []ewelink.Meter
	celsius  *float64
	humidity *float64
	temp     string
	hum      string
}

func (b *bridge) noteSnapLocked(id string, at time.Time, d *ewelink.Device) {
	if b.snaps == nil {
		b.snaps = map[string]cloudSnap{}
	}
	b.snaps[id] = cloudSnap{
		at:       at,
		meters:   cloneMeters(d.Meters),
		celsius:  cloneFloat(d.Celsius),
		humidity: cloneFloat(d.Humidity),
		temp:     d.Temp,
		hum:      d.Hum,
	}
}

func (b *bridge) writeSnap(id string, at time.Time, meters, climate bool) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.writeSnapLocked(id, at, meters, climate)
}

func (b *bridge) writeSnapLocked(id string, at time.Time, meters, climate bool) {
	snap, ok := b.snaps[id]
	if !ok || !snap.at.Equal(at) {
		return
	}
	i := deviceIndex(b.store.Devices, id)
	if i < 0 {
		return
	}
	cur := &b.store.Devices[i]
	// A LAN body or a socket push after this snapshot already stored the
	// quantity. The list row is older and must not replace it.
	if meters && !b.lanMeter[id].After(snap.at) && !b.storedMeter[id].After(snap.at) {
		cur.Meters = cloneMeters(snap.meters)
	}
	if climate && !b.lanClimate[id].After(snap.at) && !b.storedClimate[id].After(snap.at) {
		cur.Celsius = cloneFloat(snap.celsius)
		cur.Humidity = cloneFloat(snap.humidity)
		cur.Temp = snap.temp
		cur.Hum = snap.hum
	}
}

// overlayCarried copies quantities the list actually sent. A nil meter
// slice, or a nil volt on a row that only sent watts, leaves the live value.
func overlayCarried(dst, src *ewelink.Device) {
	if dst == nil || src == nil {
		return
	}
	if src.Celsius != nil {
		dst.Celsius = cloneFloat(src.Celsius)
		dst.Temp = src.Temp
	}
	if src.Humidity != nil {
		dst.Humidity = cloneFloat(src.Humidity)
		dst.Hum = src.Hum
	}
	if src.Brightness != nil {
		dst.Brightness = cloneInt(src.Brightness)
	}
	if src.Warmth != nil {
		dst.Warmth = cloneInt(src.Warmth)
	}
	for i, m := range src.Meters {
		for len(dst.Meters) <= i {
			dst.Meters = append(dst.Meters, ewelink.Meter{})
		}
		if m.Watts != nil {
			dst.Meters[i].Watts = cloneFloat(m.Watts)
		}
		if m.Volts != nil {
			dst.Meters[i].Volts = cloneFloat(m.Volts)
		}
		if m.Amps != nil {
			dst.Meters[i].Amps = cloneFloat(m.Amps)
		}
		if m.Wh != nil {
			dst.Meters[i].Wh = cloneFloat(m.Wh)
		}
	}
	if len(src.Switches) > 0 {
		dst.Switches = slices.Clone(src.Switches)
	}
}
