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
	default:
		return fmt.Sprintf("code(%d)", uint16(c))
	}
}

// StartMode says where a subscription begins in the topic's log. Only
// StartLatest is served until storage lands (milestone M2/M4); the other
// modes are part of the wire format so clients do not need to change later.
type StartMode uint8

const (
	StartLatest   StartMode = 0
	StartEarliest StartMode = 1
	StartOffset   StartMode = 2
)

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

// PublishBody is the body of a PUBLISH request: topic string, then payload.
type PublishBody struct {
	Topic   string
	Payload []byte
}

func (p PublishBody) Marshal() ([]byte, error) {
	b, err := appendString(make([]byte, 0, 2+len(p.Topic)+len(p.Payload)), p.Topic)
	if err != nil {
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
	p.Topic, p.Payload = topic, rest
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
	if len(rest) != 9 || StartMode(rest[0]) > StartOffset {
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

// MessageBody is the body of a MESSAGE push: topic string, offset (u64), then
// payload. The frame id equals the id of the SUBSCRIBE request that created
// the subscription.
type MessageBody struct {
	Topic   string
	Offset  uint64
	Payload []byte
}

func (m MessageBody) Marshal() ([]byte, error) {
	b, err := appendString(make([]byte, 0, 2+len(m.Topic)+8+len(m.Payload)), m.Topic)
	if err != nil {
		return nil, err
	}
	b = binary.BigEndian.AppendUint64(b, m.Offset)
	return append(b, m.Payload...), nil
}

// Unmarshal decodes b. Payload aliases b.
func (m *MessageBody) Unmarshal(b []byte) error {
	topic, rest, err := readString(b)
	if err != nil {
		return err
	}
	if len(rest) < 8 {
		return ErrMalformed
	}
	m.Topic = topic
	m.Offset = binary.BigEndian.Uint64(rest)
	m.Payload = rest[8:]
	return nil
}
