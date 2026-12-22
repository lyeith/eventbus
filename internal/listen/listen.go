// Package listen owns which address a command's listeners bind and the origin
// that reaches them, so the two cannot disagree.
package listen

import (
	"errors"
	"net"
	"net/netip"
	"net/url"
	"strconv"
)

// Usage describes the -host flag of every command that has one.
const Usage = "IP `address` to listen on, such as 127.0.0.1 or ::1 (default every address)"

// Host is the value of a -host flag. The zero value, for a flag that was left
// out, listens on every address.
type Host struct{ address netip.Addr }

// Loopback is the address of listeners that are never public.
var Loopback = Host{netip.AddrFrom4([4]byte{127, 0, 0, 1})}

// Set accepts one address. A name can resolve to several, of which a listener
// would bind only one.
func (h *Host) Set(text string) error {
	address, err := netip.ParseAddr(text)
	if err != nil {
		return errors.New("must be an IP address, such as 127.0.0.1 or ::1")
	}
	address = address.Unmap()
	if address.IsUnspecified() {
		return errors.New("leave the flag out to listen on every address")
	}
	h.address = address
	return nil
}

// IsSet reports whether one address was selected.
func (h Host) IsSet() bool { return h.address.IsValid() }

func (h Host) String() string {
	if !h.IsSet() {
		return ""
	}
	return h.address.String()
}

// Listen binds port on the host; port 0 takes one that is free there.
func (h Host) Listen(port int) (net.Listener, error) {
	return net.Listen("tcp", net.JoinHostPort(h.String(), strconv.Itoa(port)))
}

// Origin is the base URL of a listener on port. It names a selected address
// itself: localhost can resolve to another one, where another program listens.
func (h Host) Origin(port int) string {
	name := "localhost"
	if h.IsSet() {
		name = h.String()
	}
	origin := url.URL{Scheme: "http", Host: net.JoinHostPort(name, strconv.Itoa(port))}
	return origin.String()
}
