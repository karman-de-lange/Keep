package victron

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"strings"
	"syscall"
	"time"
)

// lookupAddr turns a host:port into an address Dial can use. An IP is
// returned as it was given. A .local name is asked for on the LAN,
// because the process resolver is Tailscale and does not know the GX.
func lookupAddr(ctx context.Context, addr string) (string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", err
	}
	if net.ParseIP(host) != nil || !strings.HasSuffix(strings.ToLower(host), ".local") {
		return addr, nil
	}
	ip, err := lookupMDNS(ctx, host)
	if err != nil {
		return "", fmt.Errorf("lookup %s: %w", host, err)
	}
	return net.JoinHostPort(ip.String(), port), nil
}

// lookupMDNS asks each LAN interface for an A record. The first answer
// is the address. The query uses the QU bit so the answer comes back
// to this socket.
func lookupMDNS(ctx context.Context, host string) (net.IP, error) {
	q, id, err := mdnsQuery(host)
	if err != nil {
		return nil, err
	}
	ifaces := lanIPv4()
	if len(ifaces) == 0 {
		ifaces = []net.IP{nil}
	}
	var last error
	for _, iface := range ifaces {
		ip, err := mdnsAsk(ctx, q, id, host, iface)
		if err == nil {
			return ip, nil
		}
		last = err
	}
	if last == nil {
		last = fmt.Errorf("no answer")
	}
	return nil, last
}

func mdnsAsk(ctx context.Context, query []byte, id uint16, host string, iface net.IP) (net.IP, error) {
	lc := net.ListenConfig{Control: func(_, _ string, c syscall.RawConn) error {
		var out error
		err := c.Control(func(fd uintptr) {
			out = mdnsSocket(int(fd), iface)
		})
		if err != nil {
			return err
		}
		return out
	}}
	packet, err := lc.ListenPacket(ctx, "udp4", "0.0.0.0:0")
	if err != nil {
		return nil, err
	}
	defer packet.Close()
	deadline := time.Now().Add(time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err := packet.SetDeadline(deadline); err != nil {
		return nil, err
	}
	dst := &net.UDPAddr{IP: net.IPv4(224, 0, 0, 251), Port: 5353}
	if _, err := packet.WriteTo(query, dst); err != nil {
		return nil, err
	}
	buf := make([]byte, 1500)
	for {
		n, _, err := packet.ReadFrom(buf)
		if err != nil {
			return nil, err
		}
		if ip, ok := mdnsA(buf[:n], id, host); ok {
			return ip, nil
		}
	}
}

func mdnsSocket(fd int, iface net.IP) error {
	if err := syscall.SetsockoptInt(fd, syscall.IPPROTO_IP, syscall.IP_MULTICAST_TTL, 255); err != nil {
		return err
	}
	if iface == nil {
		return nil
	}
	v4 := iface.To4()
	if v4 == nil {
		return nil
	}
	var raw [4]byte
	copy(raw[:], v4)
	if err := syscall.SetsockoptInet4Addr(fd, syscall.IPPROTO_IP, syscall.IP_MULTICAST_IF, raw); err != nil {
		return err
	}
	mreq := &syscall.IPMreq{Multiaddr: [4]byte{224, 0, 0, 251}, Interface: raw}
	return syscall.SetsockoptIPMreq(fd, syscall.IPPROTO_IP, syscall.IP_ADD_MEMBERSHIP, mreq)
}

// lanIPv4 is the IPv4 address of each interface that can see the GX.
// Tailscale and bridges are left out. Their multicast does not reach it.
func lanIPv4() []net.IP {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var out []net.IP
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagMulticast == 0 {
			continue
		}
		if skipIface(iface.Name) {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, addr := range addrs {
			ipnet, ok := addr.(*net.IPNet)
			if !ok {
				continue
			}
			ip := ipnet.IP.To4()
			if ip == nil || !lanIP(ip) {
				continue
			}
			out = append(out, ip)
		}
	}
	return out
}

func skipIface(name string) bool {
	switch {
	case name == "lo", strings.HasPrefix(name, "docker"), strings.HasPrefix(name, "br-"),
		strings.HasPrefix(name, "veth"), strings.HasPrefix(name, "tailscale"),
		strings.HasPrefix(name, "zt"), strings.HasPrefix(name, "tun"),
		strings.HasPrefix(name, "wg"), strings.HasPrefix(name, "virbr"):
		return true
	default:
		return false
	}
}

func lanIP(ip net.IP) bool {
	if ip.IsLoopback() || ip.IsLinkLocalUnicast() {
		return false
	}
	// 100.64.0.0/10 is Tailscale.
	return !(ip[0] == 100 && ip[1] >= 64 && ip[1] <= 127)
}

// mdnsQuery builds a query for host's A record. id is the header id the
// answer has to carry.
func mdnsQuery(host string) ([]byte, uint16, error) {
	labels := strings.Split(strings.TrimSuffix(host, "."), ".")
	n := 12
	for _, label := range labels {
		if label == "" || len(label) > 63 {
			return nil, 0, fmt.Errorf("bad name %q", host)
		}
		n += 1 + len(label)
	}
	n += 1 + 4
	buf := make([]byte, 0, n)
	id := uint16(time.Now().UnixNano())
	var hdr [12]byte
	binary.BigEndian.PutUint16(hdr[0:2], id)
	binary.BigEndian.PutUint16(hdr[4:6], 1)
	buf = append(buf, hdr[:]...)
	for _, label := range labels {
		buf = append(buf, byte(len(label)))
		buf = append(buf, label...)
	}
	buf = append(buf, 0)
	var tail [4]byte
	binary.BigEndian.PutUint16(tail[0:2], 1)
	binary.BigEndian.PutUint16(tail[2:4], 0x8001)
	buf = append(buf, tail[:]...)
	return buf, id, nil
}

// mdnsA returns the A record for host in a response to id. Another name
// on the multicast socket, even with this id, is not this host.
func mdnsA(msg []byte, id uint16, host string) (net.IP, bool) {
	if len(msg) < 12 || binary.BigEndian.Uint16(msg[0:2]) != id {
		return nil, false
	}
	if msg[2]&0x80 == 0 {
		return nil, false
	}
	qd := int(binary.BigEndian.Uint16(msg[4:6]))
	an := int(binary.BigEndian.Uint16(msg[6:8]))
	off := 12
	for range qd {
		next, ok := skipName(msg, off)
		if !ok || next+4 > len(msg) {
			return nil, false
		}
		off = next + 4
	}
	for range an {
		name, next, ok := readName(msg, off)
		if !ok || next+10 > len(msg) {
			return nil, false
		}
		typ := binary.BigEndian.Uint16(msg[next : next+2])
		rdlen := int(binary.BigEndian.Uint16(msg[next+8 : next+10]))
		data := next + 10
		if data+rdlen > len(msg) {
			return nil, false
		}
		if typ == 1 && rdlen == 4 && dnsEqual(name, host) {
			return net.IPv4(msg[data], msg[data+1], msg[data+2], msg[data+3]), true
		}
		off = data + rdlen
	}
	return nil, false
}

func dnsEqual(a, b string) bool {
	a = strings.TrimSuffix(strings.ToLower(a), ".")
	b = strings.TrimSuffix(strings.ToLower(b), ".")
	return a != "" && a == b
}

func readName(msg []byte, off int) (string, int, bool) {
	var labels []string
	jumped := false
	end := off
	for jumps := 0; jumps < 16; jumps++ {
		if off >= len(msg) {
			return "", 0, false
		}
		n := int(msg[off])
		if n == 0 {
			if !jumped {
				end = off + 1
			}
			return strings.Join(labels, "."), end, true
		}
		if n&0xC0 == 0xC0 {
			if off+1 >= len(msg) {
				return "", 0, false
			}
			if !jumped {
				end = off + 2
				jumped = true
			}
			off = int(binary.BigEndian.Uint16(msg[off:off+2]) & 0x3FFF)
			continue
		}
		if n&0xC0 != 0 || off+1+n > len(msg) {
			return "", 0, false
		}
		labels = append(labels, string(msg[off+1:off+1+n]))
		off += 1 + n
	}
	return "", 0, false
}

func skipName(msg []byte, off int) (int, bool) {
	for jumps := 0; jumps < 16; jumps++ {
		if off >= len(msg) {
			return 0, false
		}
		n := int(msg[off])
		if n == 0 {
			return off + 1, true
		}
		if n&0xC0 == 0xC0 {
			if off+1 >= len(msg) {
				return 0, false
			}
			return off + 2, true
		}
		if n&0xC0 != 0 || off+1+n > len(msg) {
			return 0, false
		}
		off += 1 + n
	}
	return 0, false
}
