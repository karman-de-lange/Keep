package victron

import (
	"context"
	"encoding/binary"
	"net"
	"strings"
	"testing"
)

func TestLookupAddrLeavesAnIP(t *testing.T) {
	got, err := lookupAddr(context.Background(), "10.3.1.112:502")
	if err != nil || got != "10.3.1.112:502" {
		t.Fatalf("lookup %q %v", got, err)
	}
}

func TestMDNSQueryAndAnswer(t *testing.T) {
	q, id, err := mdnsQuery("venus.local")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := mdnsA(q, id, "venus.local"); ok {
		t.Fatal("the query parsed as an answer")
	}
	full := append([]byte{}, q...)
	full[2] = 0x84
	binary.BigEndian.PutUint16(full[6:8], 1)
	ans := make([]byte, 2+10+4)
	ans[0] = 0xC0
	ans[1] = 12
	binary.BigEndian.PutUint16(ans[2:4], 1)
	binary.BigEndian.PutUint16(ans[4:6], 1)
	binary.BigEndian.PutUint16(ans[10:12], 4)
	copy(ans[12:], []byte{10, 3, 1, 112})
	full = append(full, ans...)
	ip, ok := mdnsA(full, id, "venus.local")
	if !ok || !ip.Equal(net.IPv4(10, 3, 1, 112)) {
		t.Fatalf("answer %v %v", ip, ok)
	}
	if _, ok := mdnsA(full, id+1, "venus.local"); ok {
		t.Fatal("a different query id was accepted")
	}
	if _, ok := mdnsA(full, id, "other.local"); ok {
		t.Fatal("an A record for a different name was accepted")
	}
}

func TestMDNSAnswerSkipsADifferentName(t *testing.T) {
	q, id, err := mdnsQuery("venus.local")
	if err != nil {
		t.Fatal(err)
	}
	msg := append([]byte{}, q...)
	msg[2] = 0x84
	binary.BigEndian.PutUint16(msg[6:8], 2)
	msg = append(msg, mdnsARecord(mdnsName("other.local"), []byte{1, 2, 3, 4})...)
	msg = append(msg, mdnsARecord([]byte{0xC0, 12}, []byte{10, 3, 1, 112})...)
	ip, ok := mdnsA(msg, id, "venus.local")
	if !ok || !ip.Equal(net.IPv4(10, 3, 1, 112)) {
		t.Fatalf("answer %v %v", ip, ok)
	}
	ip, ok = mdnsA(msg, id, "other.local")
	if !ok || !ip.Equal(net.IPv4(1, 2, 3, 4)) {
		t.Fatalf("other %v %v", ip, ok)
	}
}

func mdnsName(host string) []byte {
	var b []byte
	for _, label := range strings.Split(host, ".") {
		b = append(b, byte(len(label)))
		b = append(b, label...)
	}
	return append(b, 0)
}

func mdnsARecord(name, ip []byte) []byte {
	rec := append([]byte{}, name...)
	tail := make([]byte, 10+len(ip))
	binary.BigEndian.PutUint16(tail[0:2], 1)
	binary.BigEndian.PutUint16(tail[2:4], 1)
	binary.BigEndian.PutUint16(tail[8:10], uint16(len(ip)))
	copy(tail[10:], ip)
	return append(rec, tail...)
}
