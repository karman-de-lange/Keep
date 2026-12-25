package matter

import (
	"net"
	"strings"
)

// lanInterfaces names the links whose addresses Home can reach.
// Apple walks every address in the mDNS record and stops at the first
// one it cannot route. This machine also has Tailscale and bridge
// addresses, so a link is kept only when it is up and has a private IPv4
// address.
func lanInterfaces() []string {
	list, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var names []string
	for _, ifi := range list {
		if ifi.Flags&net.FlagUp == 0 || ifi.Flags&net.FlagLoopback != 0 || skippedIface(ifi.Name) {
			continue
		}
		addrs, err := ifi.Addrs()
		if err != nil || !hasPrivate4(addrs) {
			continue
		}
		names = append(names, ifi.Name)
	}
	return names
}

func skippedIface(name string) bool {
	for _, p := range []string{
		"docker", "br-", "veth", "hassio", "virbr", "cni", "flannel",
		"cali", "kube", "podman", "tailscale", "tun", "tap", "wg", "zt",
	} {
		if strings.HasPrefix(name, p) {
			return true
		}
	}
	return name == "lo"
}

func hasPrivate4(addrs []net.Addr) bool {
	for _, a := range addrs {
		var ip net.IP
		switch v := a.(type) {
		case *net.IPNet:
			ip = v.IP
		case *net.IPAddr:
			ip = v.IP
		}
		ip = ip.To4()
		if ip == nil || !ip.IsPrivate() {
			continue
		}
		return true
	}
	return false
}
