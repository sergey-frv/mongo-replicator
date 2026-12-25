// Package traffic counts bytes through the sockets of the driver clients (their dialers).
package traffic

import (
	"context"
	"net"
	"sync/atomic"

	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Counters are the byte counters of the driver sockets: In is received, Out is sent.
// They count the actual bytes on the network (after TLS and compression), including heartbeat, RTT
// monitoring and authentication; TCP/IP headers, retransmissions and DNS are not counted.
type Counters struct{ SrcIn, SrcOut, DstIn, DstOut atomic.Uint64 }

// Info is a snapshot of Counters.
type Info struct {
	SrcIn  uint64 `json:"src_in"`
	SrcOut uint64 `json:"src_out"`
	DstIn  uint64 `json:"dst_in"`
	DstOut uint64 `json:"dst_out"`
}

// SrcDialer is the dialer of the source client: options.ClientOptions.SetDialer before connecting.
func (t *Counters) SrcDialer() options.ContextDialer {
	return countingDialer{in: &t.SrcIn, out: &t.SrcOut}
}

// DstDialer is the dialer of the target client.
func (t *Counters) DstDialer() options.ContextDialer {
	return countingDialer{in: &t.DstIn, out: &t.DstOut}
}

// Snapshot returns the current values; for nil, zeros.
func (t *Counters) Snapshot() Info {
	if t == nil {
		return Info{}
	}
	return Info{SrcIn: t.SrcIn.Load(), SrcOut: t.SrcOut.Load(), DstIn: t.DstIn.Load(), DstOut: t.DstOut.Load()}
}

// Add returns the sum of the counters.
func (t Info) Add(o Info) Info {
	return Info{SrcIn: t.SrcIn + o.SrcIn, SrcOut: t.SrcOut + o.SrcOut,
		DstIn: t.DstIn + o.DstIn, DstOut: t.DstOut + o.DstOut}
}

// Sub returns the difference of the counters; o is an earlier snapshot of the same Counters, so no
// field goes below zero.
func (t Info) Sub(o Info) Info {
	return Info{SrcIn: t.SrcIn - o.SrcIn, SrcOut: t.SrcOut - o.SrcOut,
		DstIn: t.DstIn - o.DstIn, DstOut: t.DstOut - o.DstOut}
}

// countingDialer is like the default dialer of the driver (a zero net.Dialer), but its connections
// count bytes.
type countingDialer struct{ in, out *atomic.Uint64 }

func (d countingDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	var nd net.Dialer
	c, err := nd.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	return &countingConn{Conn: c, in: d.in, out: d.out}, nil
}

// countingConn counts the transferred bytes, also on an error; it does not wrap errors: the driver
// recognizes timeouts through net.Error.
type countingConn struct {
	net.Conn
	in, out *atomic.Uint64
}

func (c *countingConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.in.Add(uint64(n)) //nolint:gosec // n from Read is not negative
	return n, err
}

func (c *countingConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	c.out.Add(uint64(n)) //nolint:gosec // n from Write is not negative
	return n, err
}
