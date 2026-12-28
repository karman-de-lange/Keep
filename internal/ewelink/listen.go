package ewelink

import (
	"context"
	"net"
	"time"
)

// ListenLAN reads stock eWeLink announcements on 224.0.0.251:5353 until
// ctx is cancelled. Each device in a packet is sent on out. The caller
// owns out. started is closed once the socket is open; it may be nil.
// A bind failure returns before any read. Asking with ScanLAN does not
// need this port, so a house can still be queried when the bind fails.
func ListenLAN(ctx context.Context, out chan<- Sighting, started chan<- struct{}) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	addr := &net.UDPAddr{IP: net.ParseIP("224.0.0.251"), Port: 5353}
	conn, err := net.ListenMulticastUDP("udp4", nil, addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetReadBuffer(1 << 20)
	if started != nil {
		close(started)
	}
	buf := make([]byte, 9000)
	for {
		if ctx.Err() != nil {
			return nil
		}
		// The deadline only notices shutdown. A real packet wakes the read.
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				continue
			}
			return err
		}
		if !mentionsEWeLink(buf[:n]) {
			continue
		}
		for id, f := range parseMDNS(buf[:n]) {
			if id == "" {
				continue
			}
			select {
			case <-ctx.Done():
				return nil
			case out <- Sighting{ID: id, Found: f}:
			}
		}
	}
}
