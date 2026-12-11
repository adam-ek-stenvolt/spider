package main

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/quic-go/webtransport-go"
)

// msgConn is a message connection to a host or a client: a websocket, or a
// WebTransport session that carries the same messages on one bidirectional stream.
// Writes are safe from several goroutines (writePump, and runClient's close).
// closeWait is how long runClient waits, after its close message, for the peer to
// finish reading and close too, before it drops the connection.
const closeWait = 2 * time.Second

type msgConn interface {
	ReadMessage() ([]byte, error)
	WriteMessage(message []byte) error
	Ping() error       // keep-alive; for WebTransport QUIC does this itself
	WriteClose() error // tell the peer that we close normally
	Close() error
}

var errTooLarge = errors.New("message too large")

// ---- websocket ----

// gorilla/websocket allows one writer at a time, so writes take wmu.
type wsConn struct {
	c         *websocket.Conn
	wmu       sync.Mutex
	closeSent bool
}

func newWsConn(c *websocket.Conn) *wsConn {
	c.SetReadLimit(maxMessageSize)
	c.SetReadDeadline(time.Now().Add(pongWait))
	c.SetPongHandler(func(string) error { c.SetReadDeadline(time.Now().Add(pongWait)); return nil })
	return &wsConn{c: c}
}

func (w *wsConn) ReadMessage() ([]byte, error) {
	_, message, err := w.c.ReadMessage()
	return message, err
}

func (w *wsConn) WriteMessage(message []byte) error {
	w.wmu.Lock()
	defer w.wmu.Unlock()
	w.c.SetWriteDeadline(time.Now().Add(writeWait))
	return w.c.WriteMessage(websocket.BinaryMessage, message)
}

func (w *wsConn) Ping() error {
	w.wmu.Lock()
	defer w.wmu.Unlock()
	w.c.SetWriteDeadline(time.Now().Add(writeWait))
	return w.c.WriteMessage(websocket.PingMessage, nil)
}

func (w *wsConn) WriteClose() error {
	w.wmu.Lock()
	defer w.wmu.Unlock()
	if w.closeSent {
		return nil
	}
	w.closeSent = true
	w.c.SetWriteDeadline(time.Now().Add(writeWait))
	return w.c.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
}

func (w *wsConn) Close() error { return w.c.Close() }

// ---- WebTransport ----
//
// The client opens one bidirectional stream right after the session is set up.
// Each message on it is a frame: a 2-byte big-endian length, then the message.
// Frames of length 0 carry nothing and are skipped: the client sends one first,
// so that the server sees the stream before the client has anything to say.
// (Chromium announces a new stream at once; the webtransport-go client only with
// its first data, so without this a Go host would never get its key.)

type wtConn struct {
	sess      *webtransport.Session
	str       *webtransport.Stream
	maxSize   int // largest message read
	wmu       sync.Mutex
	closeSent bool
}

func (w *wtConn) ReadMessage() ([]byte, error) {
	var hdr [2]byte
	for {
		if _, err := io.ReadFull(w.str, hdr[:]); err != nil {
			var se *webtransport.SessionError
			if errors.As(err, &se) && se.ErrorCode == 0 {
				return nil, io.EOF // the peer closed the session normally
			}
			return nil, err
		}
		n := int(binary.BigEndian.Uint16(hdr[:]))
		if n > w.maxSize {
			return nil, errTooLarge
		}
		if n == 0 {
			continue
		}
		message := make([]byte, n)
		if _, err := io.ReadFull(w.str, message); err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF // the stream ended inside a frame
			}
			return nil, err
		}
		return message, nil
	}
}

func (w *wtConn) WriteMessage(message []byte) error {
	if len(message) > 0xffff {
		return errTooLarge
	}
	frame := make([]byte, 2+len(message))
	binary.BigEndian.PutUint16(frame, uint16(len(message)))
	copy(frame[2:], message)
	w.wmu.Lock()
	defer w.wmu.Unlock()
	w.str.SetWriteDeadline(time.Now().Add(writeWait))
	_, err := w.str.Write(frame)
	return err
}

func (w *wtConn) Ping() error { return nil }

// WriteClose ends the stream after the messages already written; the peer closes
// the session when it has read them. (Closing the session at once would discard
// messages not yet delivered.)
func (w *wtConn) WriteClose() error {
	w.wmu.Lock()
	defer w.wmu.Unlock()
	if w.closeSent {
		return nil
	}
	w.closeSent = true
	return w.str.Close()
}

func (w *wtConn) Close() error { return w.sess.CloseWithError(0, "") }

// streamWait is how long a new WebTransport session may take to open its stream.
const streamWait = 10 * time.Second

// isWebTransport tells a WebTransport request (an HTTP/3 extended CONNECT) from
// a websocket upgrade.
func isWebTransport(r *http.Request) bool {
	return r.ProtoMajor == 3 && r.Method == http.MethodConnect
}

// upgrade turns the request into a msgConn: WebTransport over HTTP/3, a websocket otherwise.
func upgrade(w http.ResponseWriter, r *http.Request, wts *webtransport.Server) (msgConn, error) {
	if !isWebTransport(r) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return nil, err
		}
		return newWsConn(c), nil
	}
	if wts == nil {
		http.Error(w, "WebTransport is not enabled", http.StatusNotImplemented)
		return nil, errors.New("WebTransport is not enabled")
	}
	sess, err := wts.Upgrade(w, r)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return nil, err
	}
	ctx, cancel := context.WithTimeout(sess.Context(), streamWait)
	defer cancel()
	str, err := sess.AcceptStream(ctx)
	if err != nil {
		sess.CloseWithError(1, "no stream")
		return nil, err
	}
	return &wtConn{sess: sess, str: str, maxSize: maxMessageSize}, nil
}
