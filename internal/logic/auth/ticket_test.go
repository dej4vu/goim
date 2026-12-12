package auth

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTicketSignAndVerify(t *testing.T) {
	v, err := NewVerifier("super-secret-live-key", 5*time.Second)
	require.NoError(t, err)

	now := time.Unix(1700000000, 0)
	token, err := v.Sign(&Claims{
		Mid:      10001,
		RoomID:   "live://room-88",
		Platform: "web",
		Accepts:  []int32{1000, 1001},
		Session:  "sess-1",
		JTI:      "jti-abc",
		IssuedAt: now.Unix(),
		Expires:  now.Add(60 * time.Second).Unix(),
	})
	require.NoError(t, err)

	// Raw token verification
	claims, err := v.VerifyTokenBody([]byte(token), now.Add(10*time.Second))
	require.NoError(t, err)
	assert.Equal(t, int64(10001), claims.Mid)
	assert.Equal(t, "live://room-88", claims.RoomID)
	assert.Equal(t, "jti-abc", claims.JTI)
	assert.Equal(t, []int32{1000, 1001}, claims.Accepts)

	// JSON envelope: untrusted outer mid/room_id must NEVER override verified JWT claims
	envRaw, err := json.Marshal(map[string]any{
		"ticket":  token,
		"mid":     999999,
		"room_id": "live://vip-room-spoofed",
	})
	require.NoError(t, err)
	claims2, err := v.VerifyTokenBody(envRaw, now.Add(10*time.Second))
	require.NoError(t, err)
	assert.Equal(t, int64(10001), claims2.Mid)
	assert.Equal(t, "live://room-88", claims2.RoomID)
}

func TestTicketRejectInvalidAndExpired(t *testing.T) {
	v, err := NewVerifier("secret-a", 5*time.Second)
	require.NoError(t, err)
	other, err := NewVerifier("secret-b", 5*time.Second)
	require.NoError(t, err)

	now := time.Unix(1700000000, 0)
	token, err := v.Sign(&Claims{
		Mid:     42,
		RoomID:  "live://1",
		Expires: now.Add(30 * time.Second).Unix(),
	})
	require.NoError(t, err)

	// Wrong secret rejected
	_, err = other.Verify(token, now)
	assert.ErrorIs(t, err, ErrInvalidTicket)

	// Expired past skew rejected
	_, err = v.Verify(token, now.Add(36*time.Second))
	assert.ErrorIs(t, err, ErrExpiredTicket)

	// Within clock skew accepted
	_, err = v.Verify(token, now.Add(34*time.Second))
	assert.NoError(t, err)

	// Tampered payload rejected
	_, err = v.Verify(token+"tampered", now)
	assert.ErrorIs(t, err, ErrInvalidTicket)
}
