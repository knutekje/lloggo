// Package protocol implements the lloggo wire format: length-prefixed binary
// frames carrying a command, a correlation id and a command-specific body.
//
// Frame layout (big endian):
//
//	+----------------+---------+----------------+----------------+
//	| length uint32  | cmd u8  | id uint32      | body ...       |
//	+----------------+---------+----------------+----------------+
//
// length counts every byte after the length field itself (cmd + id + body).
package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
)

// Command identifies the kind of a frame. Values below 0x80 are requests sent
// by clients, values from 0x80 are responses and server pushes.
type Command uint8

const (
	CmdSubscribe   Command = 0x01
	CmdPublish     Command = 0x02
	CmdUnsubscribe Command = 0x03
	CmdPing        Command = 0x04

	CmdOK      Command = 0x80
	CmdErr     Command = 0x81
	CmdMessage Command = 0x82
	CmdPong    Command = 0x83
)

// RequestCommands lists every command a client may send. The server test
// suite iterates over it, so adding a command here without handling it in the
// server fails CI.
func RequestCommands() []Command {
	return []Command{CmdSubscribe, CmdPublish, CmdUnsubscribe, CmdPing}
}

func (c Command) String() string {
	switch c {
	case CmdSubscribe:
		return "SUBSCRIBE"
	case CmdPublish:
		return "PUBLISH"
	case CmdUnsubscribe:
		return "UNSUBSCRIBE"
	case CmdPing:
		return "PING"
	case CmdOK:
		return "OK"
	case CmdErr:
		return "ERR"
	case CmdMessage:
		return "MESSAGE"
	case CmdPong:
		return "PONG"
	default:
		return fmt.Sprintf("CMD(0x%02x)", uint8(c))
	}
}

const (
	// HeaderSize is the number of bytes of cmd + id that follow the length.
	HeaderSize = 1 + 4
	// DefaultMaxFrame is the default limit for the length field.
	DefaultMaxFrame uint32 = 1 << 20
)

var (
	ErrFrameTooLarge = errors.New("protocol: frame too large")
	ErrFrameTooShort = errors.New("protocol: frame too short")
)

// Frame is one decoded protocol frame.
type Frame struct {
	Cmd  Command
	ID   uint32
	Body []byte
}

// ReadFrame reads one frame from r. maxFrame bounds the length field, so a
// misbehaving peer cannot make us allocate more than maxFrame bytes.
//
// It returns io.EOF only if the stream ended cleanly before the first byte of
// a frame; a stream that ends mid-frame yields io.ErrUnexpectedEOF.
func ReadFrame(r io.Reader, maxFrame uint32) (Frame, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return Frame{}, err
	}
	n := binary.BigEndian.Uint32(lenBuf[:])
	if n < HeaderSize {
		return Frame{}, fmt.Errorf("%w: length %d", ErrFrameTooShort, n)
	}
	if n > maxFrame {
		return Frame{}, fmt.Errorf("%w: length %d exceeds %d", ErrFrameTooLarge, n, maxFrame)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return Frame{}, err
	}
	return Frame{
		Cmd:  Command(buf[0]),
		ID:   binary.BigEndian.Uint32(buf[1:HeaderSize]),
		Body: buf[HeaderSize:],
	}, nil
}

// AppendFrame appends the wire encoding of f to dst.
func AppendFrame(dst []byte, f Frame) ([]byte, error) {
	n := uint64(HeaderSize) + uint64(len(f.Body))
	if n > math.MaxUint32 {
		return dst, ErrFrameTooLarge
	}
	dst = binary.BigEndian.AppendUint32(dst, uint32(n))
	dst = append(dst, byte(f.Cmd))
	dst = binary.BigEndian.AppendUint32(dst, f.ID)
	return append(dst, f.Body...), nil
}

// WriteFrame writes f to w using a single Write call, so concurrent writers
// that serialise on a mutex never interleave partial frames.
func WriteFrame(w io.Writer, f Frame) error {
	buf, err := AppendFrame(make([]byte, 0, 4+HeaderSize+len(f.Body)), f)
	if err != nil {
		return err
	}
	_, err = w.Write(buf)
	return err
}
