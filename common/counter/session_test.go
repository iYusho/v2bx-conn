package counter

import (
	"testing"

	"github.com/sagernet/sing/common/canceler"
	"github.com/sagernet/sing/common/network"
)

func TestSessionPacketConnPreservesFrontHeadroom(t *testing.T) {
	const want = 32
	conn := NewSessionPacketConn(&packetConnWithHeadroom{front: want}, nil, nil)
	wrapped := &canceler.TimerPacketConn{PacketConn: conn}

	if got := network.NewReadWaitOptions(nil, wrapped).FrontHeadroom; got != want {
		t.Fatalf("packet read-wait front headroom = %d, want %d", got, want)
	}
}

type packetConnWithHeadroom struct {
	network.PacketConn
	front int
}

func (c *packetConnWithHeadroom) FrontHeadroom() int { return c.front }
