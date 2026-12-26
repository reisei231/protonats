package protocol

import (
	"errors"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"
)

// Kinds of stream frames, the values of HeaderStream.
const (
	// From the client.
	FrameOpen   = "open"
	FrameAck    = "ack"
	FrameCancel = "cancel"
	// From the server.
	FrameAccept    = "accept"
	FrameData      = "data"
	FrameHeartbeat = "heartbeat"
	FrameEnd       = "end"
)

// Limits of the parameters that a client may ask for.
const (
	MaxStreamWindow = 65536
	MinStreamIdle   = 300 * time.Millisecond
	MaxStreamIdle   = 10 * time.Minute
)

// StreamParams are negotiated when a stream is opened.
type StreamParams struct {
	Window uint64
	Idle   time.Duration
}

// Write sets the parameters in h.
func (p StreamParams) Write(h nats.Header) {
	h.Set(HeaderStreamWindow, strconv.FormatUint(p.Window, 10))
	h.Set(HeaderStreamIdle, FormatTimeout(p.Idle))
}

// ReadStreamParams reads the parameters and moves them into the limits.
func ReadStreamParams(h nats.Header) (StreamParams, error) {
	w, err := strconv.ParseUint(h.Get(HeaderStreamWindow), 10, 32)
	if err != nil || w == 0 {
		return StreamParams{}, errors.New("invalid " + HeaderStreamWindow)
	}
	ms, err := strconv.ParseUint(h.Get(HeaderStreamIdle), 10, 32)
	if err != nil || ms == 0 {
		return StreamParams{}, errors.New("invalid " + HeaderStreamIdle)
	}
	return StreamParams{
		Window: min(w, MaxStreamWindow),
		Idle:   min(max(time.Duration(ms)*time.Millisecond, MinStreamIdle), MaxStreamIdle),
	}, nil
}

// MarkFrame turns h into the header of a server frame. seq is the number of the
// data frame itself, or of the last one sent before another frame.
func MarkFrame(h nats.Header, kind, id string, seq uint64) {
	h.Set(HeaderVersion, Version)
	h.Set(HeaderStream, kind)
	h.Set(HeaderStreamID, id)
	h.Set(HeaderStreamSeq, strconv.FormatUint(seq, 10))
}

// ReadSeq returns the sequence number of a frame.
func ReadSeq(h nats.Header) (uint64, error) {
	n, err := strconv.ParseUint(h.Get(HeaderStreamSeq), 10, 64)
	if err != nil {
		return 0, errors.New("invalid " + HeaderStreamSeq)
	}
	return n, nil
}
