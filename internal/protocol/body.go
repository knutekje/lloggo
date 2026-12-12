package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

var (
	// ErrMalformed means a frame body does not match its command's layout.
	ErrMalformed = errors.New("protocol: malformed body")
	// ErrStringTooLong means a string does not fit its uint16 length prefix.
	ErrStringTooLong = errors.New("protocol: string too long")
)

// ErrCode is carried in ERR frames.
type ErrCode uint16

const (
	ErrCodeMalformed         ErrCode = 1
	ErrCodeInvalidTopic      ErrCode = 2
	ErrCodeUnsupported       ErrCode = 3
	ErrCodeAlreadySubscribed ErrCode = 4
	ErrCodeNotSubscribed     ErrCode = 5
	ErrCodeSlowConsumer      ErrCode = 6
	ErrCodeFrameTooLarge     ErrCode = 7
	ErrCodeInternal          ErrCode = 8
	ErrCodeShuttingDown      ErrCode = 9
	// ErrCodeOutOfRange: the requested offset or time is before the oldest
	// retained record or after the end of the topic.
	ErrCodeOutOfRange ErrCode = 10
	// ErrCodeUnavailable: the server cannot accept the request right now
	// (storage failure or backpressure). Retry later.
	ErrCodeUnavailable ErrCode = 11
)

func (c ErrCode) String() string {
	switch c {
	case ErrCodeMalformed:
		return "malformed"
	case ErrCodeInvalidTopic:
		return "invalid_topic"
	case ErrCodeUnsupported:
		return "unsupported"
	case ErrCodeAlreadySubscribed:
		return "already_subscribed"
	case ErrCodeNotSubscribed:
		return "not_subscribed"
	case ErrCodeSlowConsumer:
		return "slow_consumer"
	case ErrCodeFrameTooLarge:
		return "frame_too_large"
	case ErrCodeInternal:
		return "internal"
	case ErrCodeShuttingDown:
		return "shutting_down"
	case ErrCodeOutOfRange:
		return "out_of_range"
	case ErrCodeUnavailable:
		return "unavailable"
	default:
		return fmt.Sprintf("code(%d)", uint16(c))
	}
}

// StartMode says where a subscription begins in the topic's log.
type StartMode uint8

const (
	StartLatest   StartMode = 0 // only messages published after subscribing
	StartEarliest StartMode = 1 // oldest retained message
	StartOffset   StartMode = 2 // SubscribeBody.Offset is a message offset
	StartTime     StartMode = 3 // SubscribeBody.Offset is unix nanoseconds: first message at or after it
)

// Headers are optional per-message metadata carried on PUBLISH and MESSAGE.
// On the wire: a flags byte (bit 0 content type, bit 1 source time) followed
// by the fields whose flag is set. Unknown flag bits are rejected.
type Headers struct {
	ContentType string // e.g. "application/json"
	SourceTime  int64  // when the value was measured at the source, unix ns; 0 = unset
}

const (
	hdrContentType = 1 << 0
	hdrSourceTime  = 1 << 1
	hdrKnown       = hdrContentType | hdrSourceTime
)

func appendHeaders(dst []byte, h Headers) ([]byte, error) {
	var flags byte
	if h.ContentType != "" {
		flags |= hdrContentType
	}
	if h.SourceTime != 0 {
		flags |= hdrSourceTime
	}
	dst = append(dst, flags)
	var err error
	if flags&hdrContentType != 0 {
		if dst, err = appendString(dst, h.ContentType); err != nil {
			return dst, err
		}
	}
	if flags&hdrSourceTime != 0 {
		dst = binary.BigEndian.AppendUint64(dst, uint64(h.SourceTime))
	}
	return dst, nil
}

func readHeaders(b []byte) (Headers, []byte, error) {
	var h Headers
	if len(b) < 1 {
		return h, nil, ErrMalformed
	}
	flags := b[0]
	b = b[1:]
	if flags&^hdrKnown != 0 {
		return h, nil, ErrMalformed
	}
	var err error
	if flags&hdrContentType != 0 {
		if h.ContentType, b, err = readString(b); err != nil {
			return h, nil, err
		}
	}
	if flags&hdrSourceTime != 0 {
		if len(b) < 8 {
			return h, nil, ErrMalformed
		}
		h.SourceTime = int64(binary.BigEndian.Uint64(b))
		b = b[8:]
	}
	return h, b, nil
}

func appendString(dst []byte, s string) ([]byte, error) {
	if len(s) > math.MaxUint16 {
		return dst, ErrStringTooLong
	}
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(s)))
	return append(dst, s...), nil
}

// readString reads a uint16-prefixed string and returns the remaining bytes.
func readString(b []byte) (string, []byte, error) {
	if len(b) < 2 {
		return "", nil, ErrMalformed
	}
	n := int(binary.BigEndian.Uint16(b))
	b = b[2:]
	if len(b) < n {
		return "", nil, ErrMalformed
	}
	return string(b[:n]), b[n:], nil
}

// PublishBody is the body of a PUBLISH request: topic string, headers, then
// payload.
type PublishBody struct {
	Topic   string
	Headers Headers
	Payload []byte
}

func (p PublishBody) Marshal() ([]byte, error) {
	b, err := appendString(make([]byte, 0, 3+len(p.Topic)+len(p.Payload)), p.Topic)
	if err != nil {
		return nil, err
	}
	if b, err = appendHeaders(b, p.Headers); err != nil {
		return nil, err
	}
	return append(b, p.Payload...), nil
}

// Unmarshal decodes b. Payload aliases b.
func (p *PublishBody) Unmarshal(b []byte) error {
	topic, rest, err := readString(b)
	if err != nil {
		return err
	}
	h, rest, err := readHeaders(rest)
	if err != nil {
		return err
	}
	p.Topic, p.Headers, p.Payload = topic, h, rest
	return nil
}

// SubscribeBody is the body of a SUBSCRIBE request: topic string, start mode
// (u8) and start offset (u64, only meaningful for StartOffset).
type SubscribeBody struct {
	Topic  string
	Start  StartMode
	Offset uint64
}

func (s SubscribeBody) Marshal() ([]byte, error) {
	b, err := appendString(make([]byte, 0, 2+len(s.Topic)+9), s.Topic)
	if err != nil {
		return nil, err
	}
	b = append(b, byte(s.Start))
	return binary.BigEndian.AppendUint64(b, s.Offset), nil
}

func (s *SubscribeBody) Unmarshal(b []byte) error {
	topic, rest, err := readString(b)
	if err != nil {
		return err
	}
	if len(rest) != 9 || StartMode(rest[0]) > StartTime {
		return ErrMalformed
	}
	s.Topic = topic
	s.Start = StartMode(rest[0])
	s.Offset = binary.BigEndian.Uint64(rest[1:])
	return nil
}

// TopicBody is the body of an UNSUBSCRIBE request: just a topic string.
type TopicBody struct {
	Topic string
}

func (t TopicBody) Marshal() ([]byte, error) {
	return appendString(make([]byte, 0, 2+len(t.Topic)), t.Topic)
}

func (t *TopicBody) Unmarshal(b []byte) error {
	topic, rest, err := readString(b)
	if err != nil {
		return err
	}
	if len(rest) != 0 {
		return ErrMalformed
	}
	t.Topic = topic
	return nil
}

// PublishAckBody is the body of the OK reply to PUBLISH: the offset the
// broker assigned to the message.
type PublishAckBody struct {
	Offset uint64
}

func (a PublishAckBody) Marshal() []byte {
	return binary.BigEndian.AppendUint64(make([]byte, 0, 8), a.Offset)
}

func (a *PublishAckBody) Unmarshal(b []byte) error {
	if len(b) != 8 {
		return ErrMalformed
	}
	a.Offset = binary.BigEndian.Uint64(b)
	return nil
}

// SubscribeAckBody is the body of the OK reply to SUBSCRIBE: the offset of the
// first message the subscription will deliver (the resolved start position).
type SubscribeAckBody struct {
	Offset uint64
}

func (a SubscribeAckBody) Marshal() []byte {
	return binary.BigEndian.AppendUint64(make([]byte, 0, 8), a.Offset)
}

func (a *SubscribeAckBody) Unmarshal(b []byte) error {
	if len(b) != 8 {
		return ErrMalformed
	}
	a.Offset = binary.BigEndian.Uint64(b)
	return nil
}

// ErrBody is the body of an ERR frame: code (u16) followed by a free-form
// human readable message that runs to the end of the frame.
type ErrBody struct {
	Code    ErrCode
	Message string
}

func (e ErrBody) Marshal() []byte {
	b := binary.BigEndian.AppendUint16(make([]byte, 0, 2+len(e.Message)), uint16(e.Code))
	return append(b, e.Message...)
}

func (e *ErrBody) Unmarshal(b []byte) error {
	if len(b) < 2 {
		return ErrMalformed
	}
	e.Code = ErrCode(binary.BigEndian.Uint16(b))
	e.Message = string(b[2:])
	return nil
}

// MessageBody is the body of a MESSAGE push: topic string, offset (u64),
// ingest timestamp (i64 unix ns, assigned by the server), headers, then
// payload. The frame id equals the id of the SUBSCRIBE request that created
// the subscription.
type MessageBody struct {
	Topic     string
	Offset    uint64
	Timestamp int64
	Headers   Headers
	Payload   []byte
}

func (m MessageBody) Marshal() ([]byte, error) {
	b, err := appendString(make([]byte, 0, 2+len(m.Topic)+17+len(m.Payload)), m.Topic)
	if err != nil {
		return nil, err
	}
	b = binary.BigEndian.AppendUint64(b, m.Offset)
	b = binary.BigEndian.AppendUint64(b, uint64(m.Timestamp))
	if b, err = appendHeaders(b, m.Headers); err != nil {
		return nil, err
	}
	return append(b, m.Payload...), nil
}

// Unmarshal decodes b. Payload aliases b.
func (m *MessageBody) Unmarshal(b []byte) error {
	topic, rest, err := readString(b)
	if err != nil {
		return err
	}
	if len(rest) < 16 {
		return ErrMalformed
	}
	off := binary.BigEndian.Uint64(rest)
	ts := int64(binary.BigEndian.Uint64(rest[8:]))
	h, rest, err := readHeaders(rest[16:])
	if err != nil {
		return err
	}
	m.Topic, m.Offset, m.Timestamp, m.Headers, m.Payload = topic, off, ts, h, rest
	return nil
}
