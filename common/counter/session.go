package counter

import (
	"io"
	"net"
	"sync"
	"sync/atomic"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/common/network"
)

// SessionConn tracks one accepted stream while retaining the aggregate user
// counter used by the existing traffic reporting code.
type SessionConn struct {
	network.ExtendedConn
	aggregate *TrafficStorage
	up        atomic.Int64
	down      atomic.Int64
	onClose   func(up, down int64)
	once      sync.Once
}

func NewSessionConn(conn net.Conn, aggregate *TrafficStorage, onClose func(up, down int64)) net.Conn {
	return &SessionConn{
		ExtendedConn: networkConn(conn),
		aggregate:    aggregate,
		onClose:      onClose,
	}
}

// networkConn makes the extended sing connection interface available for
// connections that only implement net.Conn.
func networkConn(conn net.Conn) network.ExtendedConn {
	if extended, ok := conn.(network.ExtendedConn); ok {
		return extended
	}
	return &extendedConnAdapter{Conn: conn}
}

type extendedConnAdapter struct{ net.Conn }

func (c *extendedConnAdapter) ReadBuffer(buffer *buf.Buffer) error {
	n, err := c.Read(buffer.FreeBytes())
	buffer.Truncate(n)
	if n > 0 && err == io.EOF {
		return nil
	}
	return err
}

func (c *extendedConnAdapter) WriteBuffer(buffer *buf.Buffer) error {
	data := buffer.Bytes()
	for len(data) > 0 {
		n, err := c.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func (c *SessionConn) Read(b []byte) (int, error) {
	n, err := c.ExtendedConn.Read(b)
	if n > 0 {
		c.up.Add(int64(n))
		if c.aggregate != nil {
			c.aggregate.UpCounter.Add(int64(n))
		}
	}
	return n, err
}

func (c *SessionConn) Write(b []byte) (int, error) {
	n, err := c.ExtendedConn.Write(b)
	if n > 0 {
		c.down.Add(int64(n))
		if c.aggregate != nil {
			c.aggregate.DownCounter.Add(int64(n))
		}
	}
	return n, err
}

func (c *SessionConn) ReadBuffer(buffer *buf.Buffer) error {
	before := buffer.Len()
	err := c.ExtendedConn.ReadBuffer(buffer)
	n := buffer.Len() - before
	if n > 0 {
		c.up.Add(int64(n))
		if c.aggregate != nil {
			c.aggregate.UpCounter.Add(int64(n))
		}
	}
	return err
}

func (c *SessionConn) WriteBuffer(buffer *buf.Buffer) error {
	n := buffer.Len()
	err := c.ExtendedConn.WriteBuffer(buffer)
	if err == nil && n > 0 {
		c.down.Add(int64(n))
		if c.aggregate != nil {
			c.aggregate.DownCounter.Add(int64(n))
		}
	}
	return err
}

func (c *SessionConn) Close() error {
	err := c.ExtendedConn.Close()
	c.once.Do(func() {
		if c.onClose != nil {
			c.onClose(c.up.Load(), c.down.Load())
		}
	})
	return err
}

func (c *SessionConn) UnwrapReader() (io.Reader, []network.CountFunc) {
	return c.ExtendedConn, []network.CountFunc{func(n int64) {
		if n > 0 {
			c.up.Add(n)
			if c.aggregate != nil {
				c.aggregate.UpCounter.Add(n)
			}
		}
	}}
}

func (c *SessionConn) UnwrapWriter() (io.Writer, []network.CountFunc) {
	return c.ExtendedConn, []network.CountFunc{func(n int64) {
		if n > 0 {
			c.down.Add(n)
			if c.aggregate != nil {
				c.aggregate.DownCounter.Add(n)
			}
		}
	}}
}

type SessionPacketConn struct {
	network.PacketConn
	aggregate *TrafficStorage
	up        atomic.Int64
	down      atomic.Int64
	onClose   func(up, down int64)
	once      sync.Once
}

func NewSessionPacketConn(conn network.PacketConn, aggregate *TrafficStorage, onClose func(up, down int64)) network.PacketConn {
	return &SessionPacketConn{PacketConn: conn, aggregate: aggregate, onClose: onClose}
}

// Upstream exposes the underlying connection's packet headroom requirements.
func (c *SessionPacketConn) Upstream() any {
	return c.PacketConn
}

func (c *SessionPacketConn) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	destination, err := c.PacketConn.ReadPacket(buffer)
	if err == nil && buffer.Len() > 0 {
		n := int64(buffer.Len())
		c.up.Add(n)
		if c.aggregate != nil {
			c.aggregate.UpCounter.Add(n)
		}
	}
	return destination, err
}

func (c *SessionPacketConn) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	n := int64(buffer.Len())
	err := c.PacketConn.WritePacket(buffer, destination)
	if err == nil && n > 0 {
		c.down.Add(n)
		if c.aggregate != nil {
			c.aggregate.DownCounter.Add(n)
		}
	}
	return err
}

func (c *SessionPacketConn) Close() error {
	err := c.PacketConn.Close()
	c.once.Do(func() {
		if c.onClose != nil {
			c.onClose(c.up.Load(), c.down.Load())
		}
	})
	return err
}

func (c *SessionPacketConn) UnwrapPacketReader() (network.PacketReader, []network.CountFunc) {
	return c.PacketConn, []network.CountFunc{func(n int64) {
		if n > 0 {
			c.up.Add(n)
			if c.aggregate != nil {
				c.aggregate.UpCounter.Add(n)
			}
		}
	}}
}

func (c *SessionPacketConn) UnwrapPacketWriter() (network.PacketWriter, []network.CountFunc) {
	return c.PacketConn, []network.CountFunc{func(n int64) {
		if n > 0 {
			c.down.Add(n)
			if c.aggregate != nil {
				c.aggregate.DownCounter.Add(n)
			}
		}
	}}
}
