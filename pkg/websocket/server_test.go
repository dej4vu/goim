package websocket

import (
	"bytes"
	"io"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"golang.org/x/net/websocket"

	"github.com/dej4vu/goim/pkg/bufio"
)

// discardWriter absorbs flushed frames without blocking, so the write path can
// be exercised without a real peer draining the socket.
type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }

// buildPingFrame returns an unmasked RFC 6455 ping frame.
func buildPingFrame(payload []byte) []byte {
	frame := []byte{byte(finBit | PingMessage), byte(len(payload))}
	return append(frame, payload...)
}

// TestConcurrentPingAndPushNoRace emulates the production pattern where the
// reader goroutine answers Ping frames while the dispatch goroutine pushes
// application messages through the same bufio.Writer. The race detector flags
// any unsynchronized access to the shared writer.
func TestConcurrentPingAndPushNoRace(t *testing.T) {
	var in bytes.Buffer
	for i := 0; i < 100; i++ {
		in.Write(buildPingFrame([]byte("hb")))
	}
	server := newConn(
		nopConn{},
		bufio.NewReaderSize(&in, 4096),
		bufio.NewWriterSize(discardWriter{}, 4096),
	)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			if err := server.WriteMessage(BinaryMessage, []byte("push")); err != nil {
				return
			}
			_ = server.Flush()
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			if _, _, err := server.ReadMessage(); err != nil {
				return
			}
		}
	}()
	wg.Wait()
}

// nopConn satisfies io.ReadWriteCloser for a Conn that never touches rwc.
type nopConn struct{}

func (nopConn) Read(p []byte) (int, error)  { return 0, io.EOF }
func (nopConn) Write(p []byte) (int, error) { return len(p), nil }
func (nopConn) Close() error                { return nil }

func TestServer(t *testing.T) {
	var (
		data = []byte{0, 1, 2}
	)
	ln, err := net.Listen("tcp", ":8080")
	if err != nil {
		t.FailNow()
	}
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			t.Error(err)
		}
		rd := bufio.NewReader(conn)
		wr := bufio.NewWriter(conn)
		req, err := ReadRequest(rd)
		if err != nil {
			t.Error(err)
		}
		if req.RequestURI != "/sub" {
			t.Error(err)
		}
		ws, err := Upgrade(conn, rd, wr, req)
		if err != nil {
			t.Error(err)
		}
		if err = ws.WriteMessage(BinaryMessage, data); err != nil {
			t.Error(err)
		}
		if err = ws.Flush(); err != nil {
			t.Error(err)
		}
		op, b, err := ws.ReadMessage()
		if err != nil || op != BinaryMessage || !reflect.DeepEqual(b, data) {
			t.Error(err)
		}
	}()
	time.Sleep(time.Millisecond * 100)
	// ws client
	ws, err := websocket.Dial("ws://127.0.0.1:8080/sub", "", "*")
	if err != nil {
		t.FailNow()
	}
	// receive binary frame
	var b []byte
	if err = websocket.Message.Receive(ws, &b); err != nil {
		t.FailNow()
	}
	if !reflect.DeepEqual(b, data) {
		t.FailNow()
	}
	// send binary frame
	if err = websocket.Message.Send(ws, data); err != nil {
		t.FailNow()
	}
}
