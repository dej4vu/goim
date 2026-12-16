package protocol

import (
	stdbufio "bufio"
	"bytes"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/dej4vu/goim/pkg/bufio"
	"github.com/dej4vu/goim/pkg/encoding/binary"
	"github.com/dej4vu/goim/pkg/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// buildRawHeader builds a 16-byte goim packet header.
func buildRawHeader(packLen int32, headerLen int16, ver int32, op, seq int32) []byte {
	buf := make([]byte, _rawHeaderSize)
	binary.BigEndian.PutInt32(buf[_packOffset:], packLen)
	binary.BigEndian.PutInt16(buf[_headerOffset:], headerLen)
	binary.BigEndian.PutInt16(buf[_verOffset:], int16(ver))
	binary.BigEndian.PutInt32(buf[_opOffset:], op)
	binary.BigEndian.PutInt32(buf[_seqOffset:], seq)
	return buf
}

func TestReadTCPRejectsMalformedLengths(t *testing.T) {
	tests := []struct {
		name    string
		packLen int32
	}{
		{"negative", -1},
		{"below header size", 10},
		{"zero", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			frame := buildRawHeader(tt.packLen, int16(_rawHeaderSize), 1, 10, 1)
			rr := bufio.NewReader(bytes.NewReader(frame))
			p := &Proto{}
			err := p.ReadTCP(rr)
			assert.ErrorIs(t, err, ErrProtoPackLen)
		})
	}
}

func TestReadTCPRejectsInvalidHeaderLen(t *testing.T) {
	frame := buildRawHeader(int32(_rawHeaderSize), 8, 1, 10, 1)
	rr := bufio.NewReader(bytes.NewReader(frame))
	p := &Proto{}
	assert.ErrorIs(t, p.ReadTCP(rr), ErrProtoHeaderLen)
}

func TestReadTCPAcceptsValidPacket(t *testing.T) {
	body := []byte(`{"test":1}`)
	frame := append(buildRawHeader(int32(_rawHeaderSize+len(body)), int16(_rawHeaderSize), 1, 10, 7), body...)
	rr := bufio.NewReader(bytes.NewReader(frame))
	p := &Proto{}
	assert.NoError(t, p.ReadTCP(rr))
	assert.Equal(t, int32(10), p.Op)
	assert.Equal(t, int32(7), p.Seq)
	assert.Equal(t, body, p.Body)
}

func TestReadWebsocketRejectsMalformedLengths(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	result := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			result <- err
			return
		}
		defer conn.Close()
		rd := bufio.NewReader(conn)
		wr := bufio.NewWriter(conn)
		req, err := websocket.ReadRequest(rd)
		if err != nil {
			result <- err
			return
		}
		ws, err := websocket.Upgrade(conn, rd, wr, req)
		if err != nil {
			result <- err
			return
		}
		p := &Proto{}
		result <- p.ReadWebsocket(ws)
	}()

	conn, err := net.Dial("tcp", ln.Addr().String())
	require.NoError(t, err)
	defer conn.Close()
	_, err = fmt.Fprintf(conn, "GET /sub HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n")
	require.NoError(t, err)
	resp, err := http.ReadResponse(stdbufio.NewReader(conn), nil)
	require.NoError(t, err)
	defer resp.Body.Close()
	// A frame declaring packLen=100 while carrying only the 16-byte header used
	// to panic in buf[headerLen:packLen]; it must now return ErrProtoPackLen.
	frame := buildRawHeader(100, int16(_rawHeaderSize), 1, 10, 1)
	_, err = conn.Write(buildBinaryFrame(frame))
	require.NoError(t, err)

	select {
	case err := <-result:
		assert.ErrorIs(t, err, ErrProtoPackLen)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for the server to reject the malformed frame")
	}
}

// buildBinaryFrame returns an unmasked RFC 6455 binary frame.
func buildBinaryFrame(payload []byte) []byte {
	frame := []byte{0x80 | 0x02, byte(len(payload))}
	return append(frame, payload...)
}
