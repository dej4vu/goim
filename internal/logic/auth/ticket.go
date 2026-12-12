package auth

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

var (
	ErrInvalidTicket = errors.New("invalid ws ticket")
	ErrExpiredTicket = errors.New("ws ticket expired")
	ErrEmptySecret   = errors.New("ticket secret is empty")
	ErrReplayedTicket = errors.New("ws ticket already used")
)

// Claims represents the verified payload of a short-lived WS Ticket issued by the business backend.
type Claims struct {
	Mid      int64   `json:"mid"`
	RoomID   string  `json:"room_id"`
	Key      string  `json:"key,omitempty"`
	Platform string  `json:"platform,omitempty"`
	Accepts  []int32 `json:"accepts,omitempty"`
	Session  string  `json:"session,omitempty"`
	JTI      string  `json:"jti,omitempty"`
	IssuedAt int64   `json:"iat,omitempty"`
	Expires  int64   `json:"exp"`
}

// ConnectPayload represents the optional JSON envelope sent in OpAuth body.
type ConnectPayload struct {
	Ticket   string  `json:"ticket"`
	Mid      int64   `json:"mid"`
	Key      string  `json:"key"`
	RoomID   string  `json:"room_id"`
	Platform string  `json:"platform"`
	Accepts  []int32 `json:"accepts"`
}

type jwtHeader struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
}

// Verifier signs and verifies HMAC-SHA256 JWT WS tickets.
type Verifier struct {
	secret    []byte
	clockSkew time.Duration
}

// NewVerifier creates a new HS256 WS ticket verifier.
func NewVerifier(secret string, clockSkew time.Duration) (*Verifier, error) {
	if secret == "" {
		return nil, ErrEmptySecret
	}
	if clockSkew < 0 {
		clockSkew = 0
	}
	return &Verifier{
		secret:    []byte(secret),
		clockSkew: clockSkew,
	}, nil
}

// Sign generates a compact HS256 JWT ticket from claims.
func (v *Verifier) Sign(claims *Claims) (string, error) {
	if claims == nil {
		return "", ErrInvalidTicket
	}
	headerBytes, err := json.Marshal(jwtHeader{Alg: "HS256", Typ: "JWT"})
	if err != nil {
		return "", err
	}
	payloadBytes, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	enc := base64.RawURLEncoding
	signingInput := enc.EncodeToString(headerBytes) + "." + enc.EncodeToString(payloadBytes)
	sig := v.signBytes(signingInput)
	return signingInput + "." + enc.EncodeToString(sig), nil
}

// Verify validates the HS256 signature and time window of a ticket string.
func (v *Verifier) Verify(ticket string, now time.Time) (*Claims, error) {
	parts := strings.Split(strings.TrimSpace(ticket), ".")
	if len(parts) != 3 {
		return nil, ErrInvalidTicket
	}
	enc := base64.RawURLEncoding
	headerBytes, err := enc.DecodeString(parts[0])
	if err != nil {
		return nil, fmt.Errorf("%w: decode header", ErrInvalidTicket)
	}
	var hdr jwtHeader
	if err := json.Unmarshal(headerBytes, &hdr); err != nil || hdr.Alg != "HS256" {
		return nil, fmt.Errorf("%w: unsupported alg", ErrInvalidTicket)
	}
	sig, err := enc.DecodeString(parts[2])
	if err != nil {
		return nil, fmt.Errorf("%w: decode signature", ErrInvalidTicket)
	}
	expectedSig := v.signBytes(parts[0] + "." + parts[1])
	if !hmac.Equal(sig, expectedSig) {
		return nil, fmt.Errorf("%w: signature mismatch", ErrInvalidTicket)
	}
	payloadBytes, err := enc.DecodeString(parts[1])
	if err != nil {
		return nil, fmt.Errorf("%w: decode payload", ErrInvalidTicket)
	}
	var claims Claims
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return nil, fmt.Errorf("%w: parse claims", ErrInvalidTicket)
	}
	if claims.Expires <= 0 {
		return nil, fmt.Errorf("%w: missing exp", ErrInvalidTicket)
	}
	nowUnix := now.Unix()
	skew := int64(v.clockSkew.Seconds())
	if nowUnix > claims.Expires+skew {
		return nil, ErrExpiredTicket
	}
	if claims.IssuedAt > 0 && claims.IssuedAt > nowUnix+skew {
		return nil, fmt.Errorf("%w: issued in future", ErrInvalidTicket)
	}
	if claims.Mid <= 0 {
		return nil, fmt.Errorf("%w: invalid mid", ErrInvalidTicket)
	}
	return &claims, nil
}

// VerifyTokenBody extracts a ticket from either a raw JWT string or a JSON envelope
// {"ticket":"...","accepts":[...],"platform":"web"} and verifies it.
// Mid and RoomID always come exclusively from the verified JWT claims.
func (v *Verifier) VerifyTokenBody(raw []byte, now time.Time) (*Claims, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, ErrInvalidTicket
	}
	var (
		ticketStr string
		envelope  ConnectPayload
		hasEnv    bool
	)
	if trimmed[0] == '{' {
		if err := json.Unmarshal(trimmed, &envelope); err != nil {
			return nil, fmt.Errorf("%w: parse envelope", ErrInvalidTicket)
		}
		ticketStr = envelope.Ticket
		hasEnv = true
	} else {
		ticketStr = string(trimmed)
	}
	claims, err := v.Verify(ticketStr, now)
	if err != nil {
		return nil, err
	}
	if hasEnv {
		if len(claims.Accepts) == 0 && len(envelope.Accepts) > 0 {
			claims.Accepts = envelope.Accepts
		}
		if claims.Platform == "" && envelope.Platform != "" {
			claims.Platform = envelope.Platform
		}
	}
	return claims, nil
}

func (v *Verifier) signBytes(input string) []byte {
	mac := hmac.New(sha256.New, v.secret)
	mac.Write([]byte(input))
	return mac.Sum(nil)
}
