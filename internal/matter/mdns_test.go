package matter

import (
	"net"
	"testing"
)

func TestHasPrivate4KeepsTheLAN(t *testing.T) {
	lan := &net.IPNet{IP: net.IPv4(10, 3, 1, 130), Mask: net.CIDRMask(24, 32)}
	tail := &net.IPNet{IP: net.IPv4(100, 100, 44, 45), Mask: net.CIDRMask(32, 32)}
	if !hasPrivate4([]net.Addr{lan}) {
		t.Fatal("10.3.1.130")
	}
	if hasPrivate4([]net.Addr{tail}) {
		t.Fatal("tailscale address counted as LAN")
	}
	if !skippedIface("tailscale0") || !skippedIface("br-edd4fdd959e2") || !skippedIface("docker0") {
		t.Fatal("overlay interface was kept")
	}
	if skippedIface("wlp2s0") || skippedIface("en0") {
		t.Fatal("LAN interface was skipped")
	}
}
