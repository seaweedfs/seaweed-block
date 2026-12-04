// Package nvmeclient is the smallest NVMe/TCP host sw-block needs to write
// and read a volume without the kernel: one admin and one I/O queue, and
// Write, Flush and Read of namespace 1 in 4 KiB blocks. It runs in the
// calling process, so it needs neither root nor the nvme_tcp module.
package nvmeclient

import (
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

// BlockSize is the logical block size the client addresses.
const BlockSize = 4096

// maxTransfer bounds one command's data; a larger Write or Read is split.
const maxTransfer = 64 << 10

// maxRetries is the Linux NVMe host's default retry count for a completion
// whose status has Do Not Retry clear (nvme_core max_retries).
const maxRetries = 5

// IODeadline bounds each command: set at dial and renewed before every
// command, so a long transfer is not bounded as a whole.
var IODeadline = 60 * time.Second

// StatusError is a completion with a non-zero status. Bit 15 is Do Not Retry.
type StatusError struct {
	Op     string
	Status uint16
}

func (e *StatusError) Error() string { return fmt.Sprintf("nvme %s status 0x%04x", e.Op, e.Status) }

func (e *StatusError) retryable() bool { return e.Status&0x8000 == 0 }

// Client is one connection to a subsystem: an admin queue and one I/O queue.
type Client struct {
	admin, io net.Conn
	r         *nvme.Reader
	w         *nvme.Writer
	cid       uint16
}

// Dial connects to the subsystem subNQN at addr as host hostNQN.
func Dial(addr, subNQN, hostNQN string) (*Client, error) {
	c := &Client{}
	cd := nvme.ConnectData{HostID: [16]byte{0x5e, 0xa1}, SubNQN: subNQN, HostNQN: hostNQN}
	var cntlID uint16
	for qid := uint32(0); qid <= 1; qid++ {
		conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			c.Close()
			return nil, fmt.Errorf("nvme dial %s: %w", addr, err)
		}
		_ = conn.SetDeadline(time.Now().Add(IODeadline))
		r, w := nvme.NewReader(conn), nvme.NewWriter(conn)
		resp, err := connectQueue(r, w, &cd, qid, cntlID, &c.cid)
		if err != nil {
			conn.Close()
			c.Close()
			return nil, err
		}
		if qid == 0 {
			c.admin, cntlID = conn, uint16(resp.DW0&0xFFFF)
		} else {
			c.io, c.r, c.w = conn, r, w
		}
	}
	return c, nil
}

// connectQueue runs ICReq/ICResp and Connect for one queue: the admin queue
// asks for a controller (0xFFFF), the I/O queue names it.
func connectQueue(r *nvme.Reader, w *nvme.Writer, cd *nvme.ConnectData, qid uint32, cntlID uint16, cid *uint16) (nvme.CapsuleResponse, error) {
	var resp nvme.CapsuleResponse
	if err := w.SendHeaderOnly(0x0, &nvme.ICRequest{PDUMaxR2T: 1}, 120); err != nil {
		return resp, fmt.Errorf("nvme ICReq: %w", err)
	}
	if ch, err := r.Dequeue(); err != nil || ch.Type != 0x1 {
		return resp, fmt.Errorf("nvme ICResp: type %v err %v", ch, err)
	}
	if err := r.Receive(&nvme.ICResponse{}); err != nil {
		return resp, fmt.Errorf("nvme ICResp body: %w", err)
	}
	cd.CNTLID = 0xFFFF
	if qid == 1 {
		cd.CNTLID = cntlID
	}
	buf := make([]byte, 1024)
	cd.Marshal(buf)
	*cid++
	cmd := nvme.CapsuleCommand{OpCode: 0x7F, FCType: 0x01, CID: *cid, D10: qid << 16}
	if err := w.SendWithData(0x4, 0, &cmd, 64, buf); err != nil {
		return resp, fmt.Errorf("nvme Connect qid %d: %w", qid, err)
	}
	ch, err := r.Dequeue()
	if err != nil || ch.Type != 0x5 {
		return resp, fmt.Errorf("nvme Connect qid %d response: type %v err %v", qid, ch, err)
	}
	if err := r.Receive(&resp); err != nil {
		return resp, fmt.Errorf("nvme Connect qid %d response body: %w", qid, err)
	}
	if resp.Status != 0 {
		return resp, &StatusError{Op: fmt.Sprintf("Connect qid %d", qid), Status: resp.Status}
	}
	return resp, nil
}

// Close closes both queues.
func (c *Client) Close() {
	for _, conn := range []net.Conn{c.io, c.admin} {
		if conn != nil {
			_ = conn.Close()
		}
	}
}

// Write writes data (a whole number of blocks) at lba.
func (c *Client) Write(lba uint64, data []byte) error {
	if len(data) == 0 || len(data)%BlockSize != 0 {
		return fmt.Errorf("nvme Write: %d bytes is not a whole number of %d-byte blocks", len(data), BlockSize)
	}
	for off := 0; off < len(data); off += maxTransfer {
		part := data[off:min(off+maxTransfer, len(data))]
		at := lba + uint64(off/BlockSize)
		if err := retryLikeHost(func() error { return c.tryWrite(at, part) }); err != nil {
			return err
		}
	}
	return nil
}

// Flush makes every completed write durable.
func (c *Client) Flush() error { return retryLikeHost(c.tryFlush) }

// Read reads n bytes (a whole number of blocks) at lba.
func (c *Client) Read(lba uint64, n int) ([]byte, error) {
	if n <= 0 || n%BlockSize != 0 {
		return nil, fmt.Errorf("nvme Read: %d bytes is not a whole number of %d-byte blocks", n, BlockSize)
	}
	out := make([]byte, 0, n)
	for off := 0; off < n; off += maxTransfer {
		size := min(maxTransfer, n-off)
		at := lba + uint64(off/BlockSize)
		var part []byte
		if err := retryLikeHost(func() (err error) { part, err = c.tryRead(at, size); return err }); err != nil {
			return nil, err
		}
		out = append(out, part...)
	}
	return out, nil
}

// retryLikeHost retries a completion whose status has Do Not Retry clear at
// most maxRetries times, as the Linux host does; any other error returns at once.
func retryLikeHost(op func() error) error {
	for refused := 0; ; refused++ {
		err := op()
		var se *StatusError
		if err == nil || !errors.As(err, &se) || !se.retryable() || refused == maxRetries {
			return err
		}
	}
}

func (c *Client) ioCmd(op uint8, lba uint64, blocks int) nvme.CapsuleCommand {
	_ = c.io.SetDeadline(time.Now().Add(IODeadline))
	c.cid++
	cmd := nvme.CapsuleCommand{OpCode: op, CID: c.cid, NSID: 1}
	if blocks > 0 {
		cmd.D10, cmd.D11, cmd.D12 = uint32(lba), uint32(lba>>32), uint32(blocks-1)
	}
	return cmd
}

func (c *Client) tryWrite(lba uint64, data []byte) error {
	cmd := c.ioCmd(0x01, lba, len(data)/BlockSize)
	if err := c.w.SendHeaderOnly(0x4, &cmd, 64); err != nil {
		return fmt.Errorf("nvme Write: %w", err)
	}
	ch, err := c.r.Dequeue()
	if err != nil {
		return fmt.Errorf("nvme Write: want R2T: %w", err)
	}
	if ch.Type != 0x9 {
		return fmt.Errorf("nvme Write: want R2T, got PDU type 0x%x", ch.Type)
	}
	var r2t nvme.R2THeader
	if err := c.r.Receive(&r2t); err != nil {
		return fmt.Errorf("nvme R2T: %w", err)
	}
	h2c := nvme.H2CDataHeader{CCCID: cmd.CID, TAG: r2t.TAG, DATAL: uint32(len(data))}
	if err := c.w.SendWithData(0x6, 0, &h2c, 16, data); err != nil {
		return fmt.Errorf("nvme H2CData: %w", err)
	}
	return c.status("Write")
}

func (c *Client) tryFlush() error {
	cmd := c.ioCmd(0x00, 0, 0)
	if err := c.w.SendHeaderOnly(0x4, &cmd, 64); err != nil {
		return fmt.Errorf("nvme Flush: %w", err)
	}
	return c.status("Flush")
}

func (c *Client) tryRead(lba uint64, n int) ([]byte, error) {
	cmd := c.ioCmd(0x02, lba, n/BlockSize)
	if err := c.w.SendHeaderOnly(0x4, &cmd, 64); err != nil {
		return nil, fmt.Errorf("nvme Read: %w", err)
	}
	var data []byte
	for {
		ch, err := c.r.Dequeue()
		if err != nil {
			return nil, fmt.Errorf("nvme Read: %w", err)
		}
		if ch.Type == 0x5 {
			if err := c.response("Read"); err != nil {
				return nil, err
			}
			break
		}
		if ch.Type != 0x7 {
			return nil, fmt.Errorf("nvme Read: unexpected PDU type 0x%x", ch.Type)
		}
		var dh nvme.C2HDataHeader
		if err := c.r.Receive(&dh); err != nil {
			return nil, fmt.Errorf("nvme C2HData: %w", err)
		}
		part := make([]byte, c.r.Length())
		if err := c.r.ReceiveData(part); err != nil {
			return nil, fmt.Errorf("nvme C2HData payload: %w", err)
		}
		data = append(data, part...)
	}
	if len(data) != n {
		return nil, fmt.Errorf("nvme Read returned %d bytes; want %d", len(data), n)
	}
	return data, nil
}

// status reads one command's response capsule.
func (c *Client) status(op string) error {
	ch, err := c.r.Dequeue()
	if err != nil {
		return fmt.Errorf("nvme %s response: %w", op, err)
	}
	if ch.Type != 0x5 {
		return fmt.Errorf("nvme %s response: PDU type 0x%x", op, ch.Type)
	}
	return c.response(op)
}

// response receives the body of a response capsule already dequeued.
func (c *Client) response(op string) error {
	var resp nvme.CapsuleResponse
	if err := c.r.Receive(&resp); err != nil {
		return fmt.Errorf("nvme %s response body: %w", op, err)
	}
	if resp.Status != 0 {
		return &StatusError{Op: op, Status: resp.Status}
	}
	return nil
}
