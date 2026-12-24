package livekit

import (
	"errors"
	"fmt"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
)

const (
	DefaultSampleRate = 48000
	DefaultChannels   = 1
)

// NewOpusSampleTrack creates a LocalSampleTrack configured for 48kHz Opus.
// Per RFC 7587 (verified in Spike S2), SDP Channels must be 2 while actual payload may be mono.
func NewOpusSampleTrack() (*lksdk.LocalSampleTrack, error) {
	return lksdk.NewLocalSampleTrack(webrtc.RTPCodecCapability{
		MimeType:  webrtc.MimeTypeOpus,
		ClockRate: DefaultSampleRate,
		Channels:  2,
	})
}

// PublishReliableEvent serializes env and sends it over LiveKit DataChannel in reliable mode.
func PublishReliableEvent(lp *lksdk.LocalParticipant, env Envelope) error {
	if lp == nil {
		return errors.New("local participant is nil")
	}
	raw, err := EncodeEnvelope(env)
	if err != nil {
		return err
	}
	return lp.PublishDataPacket(
		&lksdk.UserDataPacket{Payload: raw},
		lksdk.WithDataPublishReliable(true),
	)
}

// DecodeDataPacket parses an incoming LiveKit DataPacket as a validated Envelope.
func DecodeDataPacket(pkt lksdk.DataPacket) (Envelope, error) {
	udp, ok := pkt.(*lksdk.UserDataPacket)
	if !ok {
		return Envelope{}, fmt.Errorf("unsupported data packet type %T", pkt)
	}
	return DecodeEnvelope(udp.Payload)
}
