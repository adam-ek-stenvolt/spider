package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"net"
	"net/http/httptest"
	"runtime/pprof"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/webtransport-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testServer runs the spider on free ports: websockets on plain HTTP and
// WebTransport on HTTP/3 with a self-signed certificate.
type testServer struct {
	wsURL, wtURL string
	wtClient     *webtransport.Transport
	wtUsed       bool // webtransport-go's Transport.Close panics if it never dialled
}

func startServer(t *testing.T) *testServer {
	tlsConf, err := devCertificate()
	require.NoError(t, err)
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)

	mm := NewMastermap(4)
	wts := newWebTransportServer(udp.LocalAddr().String(), tlsConf)
	mux := newMux(mm, wts)
	wts.H3.Handler = mux
	go wts.Serve(udp)
	hs := httptest.NewServer(mux)

	cert, err := x509.ParseCertificate(tlsConf.Certificates[0].Certificate[0])
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	client := &webtransport.Transport{
		TLSClientConfig: &tls.Config{RootCAs: roots},
		QUICConfig:      &quic.Config{EnableDatagrams: true, EnableStreamResetPartialDelivery: true},
	}
	s := &testServer{
		wsURL:    "ws" + strings.TrimPrefix(hs.URL, "http") + "/net",
		wtURL:    "https://" + udp.LocalAddr().String() + "/net",
		wtClient: client,
	}
	t.Cleanup(func() {
		if s.wtUsed {
			client.Close()
		}
		hs.Close()
		wts.Close()
		udp.Close()
	})
	return s
}

// dial connects with transport "ws" or "wt" to /net (host) or /net/<key> (client).
func (s *testServer) dial(transport, path string) (msgConn, error) {
	if transport == "ws" {
		c, _, err := websocket.DefaultDialer.Dial(s.wsURL+path, nil)
		if err != nil {
			return nil, err
		}
		ws := newWsConn(c)
		c.SetReadLimit(0xffff) // the server's limit is for what it reads
		return ws, nil
	}
	s.wtUsed = true
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, sess, err := s.wtClient.Dial(ctx, s.wtURL+path, nil)
	if err != nil {
		return nil, err
	}
	str, err := sess.OpenStream()
	if err != nil {
		return nil, err
	}
	if _, err := str.Write([]byte{0, 0}); err != nil { // empty frame: opens the stream
		return nil, err
	}
	return &wtConn{sess: sess, str: str, maxSize: 0xffff}, nil
}

func (s *testServer) mustDial(t *testing.T, transport, path string) msgConn {
	c, err := s.dial(transport, path)
	require.NoError(t, err)
	return c
}

type readResult struct {
	message []byte
	err     error
}

// read waits up to 3 s for the next message.
func read(t *testing.T, c msgConn) ([]byte, error) {
	ch := make(chan readResult, 1)
	go func() {
		m, err := c.ReadMessage()
		ch <- readResult{m, err}
	}()
	select {
	case r := <-ch:
		return r.message, r.err
	case <-time.After(3 * time.Second):
		t.Fatal("no message within 3 s")
		return nil, nil
	}
}

func mustRead(t *testing.T, c msgConn) []byte {
	m, err := read(t, c)
	require.NoError(t, err)
	return m
}

// newSession connects a client to the host and returns the client and its session id.
func newSession(t *testing.T, s *testServer, host msgConn, key []byte, transport string) (msgConn, byte) {
	client := s.mustDial(t, transport, "/"+hex.EncodeToString(key))
	m := mustRead(t, host)
	require.Len(t, m, 2)
	assert.Equal(t, byte(openType), m[1], "open message")
	return client, m[0]
}

var transportPairs = [][2]string{{"ws", "ws"}, {"wt", "wt"}, {"wt", "ws"}, {"ws", "wt"}}

func TestSpider(t *testing.T) {
	s := startServer(t)
	for _, pair := range transportPairs {
		hostT, clientT := pair[0], pair[1]
		t.Run("host "+hostT+" client "+clientT, func(t *testing.T) {
			host := s.mustDial(t, hostT, "")
			defer host.Close()
			key := mustRead(t, host)
			require.Len(t, key, 4)

			client, id := newSession(t, s, host, key, clientT)

			data := []byte("Hello mr scientist")
			require.NoError(t, client.WriteMessage(data))
			assert.Equal(t, append([]byte{id, messageType}, data...), mustRead(t, host))

			data2 := []byte("Hawksnumber")
			require.NoError(t, host.WriteMessage(append([]byte{id, messageType}, data2...)))
			assert.Equal(t, data2, mustRead(t, client))

			// the client closes
			client.Close()
			assert.Equal(t, []byte{id, closeType}, mustRead(t, host))

			// the host closes a session
			client2, id2 := newSession(t, s, host, key, clientT)
			require.NoError(t, host.WriteMessage([]byte{id2, closeType}))
			_, err := read(t, client2)
			assert.Error(t, err, "client 2 is closed")
			client2.Close()
			assert.Equal(t, []byte{id2, closeType}, mustRead(t, host))

			// the host goes away: its clients are closed
			client3, _ := newSession(t, s, host, key, clientT)
			host.Close()
			_, err = read(t, client3)
			assert.Error(t, err, "client 3 is closed")
		})
	}
}

// The host's last message before it closes a session reaches the client.
func TestDataBeforeClose(t *testing.T) {
	s := startServer(t)
	for _, pair := range transportPairs {
		hostT, clientT := pair[0], pair[1]
		t.Run("host "+hostT+" client "+clientT, func(t *testing.T) {
			host := s.mustDial(t, hostT, "")
			defer host.Close()
			key := mustRead(t, host)
			for i := 0; i < 20; i++ {
				client, id := newSession(t, s, host, key, clientT)
				require.NoError(t, host.WriteMessage([]byte{id, messageType, 'h', 'i'}))
				require.NoError(t, host.WriteMessage([]byte{id, closeType}))
				m, err := read(t, client)
				require.NoError(t, err, "round %d: the message before the close", i)
				assert.Equal(t, []byte("hi"), m)
				_, err = read(t, client)
				assert.Error(t, err, "then the client is closed")
				client.Close()
				assert.Equal(t, []byte{id, closeType}, mustRead(t, host))
			}
		})
	}
}

// relayGoroutines counts the server's relay goroutines (runHost, runClient, the pumps).
func relayGoroutines() int {
	var b bytes.Buffer
	pprof.Lookup("goroutine").WriteTo(&b, 2)
	n := 0
	for _, g := range strings.Split(b.String(), "\n\n") {
		// package main shows as its import path in a test binary
		for _, f := range []string{"spider.runHost(", "spider.runClient(", "spider.writePump(", "spider.readPump("} {
			if strings.Contains(g, f) {
				n++
				break
			}
		}
	}
	return n
}

// waitGoroutines polls until ok(relayGoroutines()) or the limit, and returns the count.
func waitGoroutines(limit time.Duration, ok func(int) bool) int {
	end := time.Now().Add(limit)
	for {
		n := relayGoroutines()
		if ok(n) || time.Now().After(end) {
			return n
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// When a host with many clients goes away, all relay goroutines end (more than 64
// clients used to leave some blocked forever).
func TestHostGoneManyClients(t *testing.T) {
	s := startServer(t)
	before := waitGoroutines(3*closeWait, func(n int) bool { return n == 0 })
	for _, tr := range []string{"ws", "wt"} {
		host := s.mustDial(t, tr, "")
		key := mustRead(t, host)
		var clients []msgConn
		for i := 0; i < 100; i++ {
			c, _ := newSession(t, s, host, key, tr)
			clients = append(clients, c)
		}
		host.Close()
		for _, c := range clients {
			_, err := read(t, c)
			assert.Error(t, err, tr+": the client is closed")
			c.Close()
		}
	}
	n := waitGoroutines(4*closeWait, func(n int) bool { return n <= before })
	assert.LessOrEqual(t, n, before, "relay goroutines left over")
}

func TestRedirect(t *testing.T) {
	for _, c := range [][3]string{
		{":443", "spider.example.com", "https://spider.example.com/net?x=1"},
		{":8443", "spider.example.com:80", "https://spider.example.com:8443/net?x=1"},
	} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("GET", "http://"+c[1]+"/net?x=1", nil)
		redirectToHTTPS(c[0]).ServeHTTP(rec, req)
		assert.Equal(t, c[2], rec.Header().Get("Location"), c[0])
	}
}

// The host's messages reach the client whole, up to the size limit, and an empty
// message is ignored (it used to cut data at 255 bytes, and to end the host).
func TestHostMessages(t *testing.T) {
	s := startServer(t)
	for _, pair := range transportPairs {
		hostT, clientT := pair[0], pair[1]
		t.Run("host "+hostT+" client "+clientT, func(t *testing.T) {
			host := s.mustDial(t, hostT, "")
			defer host.Close()
			key := mustRead(t, host)
			client, id := newSession(t, s, host, key, clientT)
			defer client.Close()

			for _, n := range []int{255, 256, 300, maxMessageSize - 2} {
				data := bytes.Repeat([]byte{byte(n)}, n)
				require.NoError(t, host.WriteMessage(append([]byte{id, messageType}, data...)))
				assert.Equal(t, data, mustRead(t, client), "%d bytes", n)
			}
			require.NoError(t, host.WriteMessage([]byte{id, messageType}))
			require.NoError(t, host.WriteMessage([]byte{id, messageType, 'o', 'k'}))
			assert.Equal(t, []byte("ok"), mustRead(t, client), "after an empty message")
		})
	}
}

func TestMessageSize(t *testing.T) {
	s := startServer(t)
	for _, tr := range []string{"ws", "wt"} {
		t.Run(tr, func(t *testing.T) {
			host := s.mustDial(t, tr, "")
			defer host.Close()
			key := mustRead(t, host)
			client, id := newSession(t, s, host, key, tr)

			largest := bytes.Repeat([]byte{7}, maxMessageSize)
			require.NoError(t, client.WriteMessage(largest))
			assert.Equal(t, append([]byte{id, messageType}, largest...), mustRead(t, host))

			// one byte more: the server closes the client
			client.WriteMessage(append(largest, 8))
			assert.Equal(t, []byte{id, closeType}, mustRead(t, host))
			_, err := read(t, client)
			assert.Error(t, err, "client is closed")
		})
	}
}

func TestUnknownKey(t *testing.T) {
	s := startServer(t)
	for _, tr := range []string{"ws", "wt"} {
		for _, path := range []string{"/00000000", "/zz", "/"} {
			c, err := s.dial(tr, path)
			if err == nil {
				// a WebTransport session may be refused only when used
				_, err = read(t, c)
			}
			assert.Error(t, err, tr+" "+path)
		}
	}
}

func TestEmptyFramesSkipped(t *testing.T) {
	s := startServer(t)
	host := s.mustDial(t, "wt", "")
	defer host.Close()
	key := mustRead(t, host)
	client, id := newSession(t, s, host, key, "wt")
	w := client.(*wtConn)
	_, err := w.str.Write([]byte{0, 0, 0, 0, 0, 2, 'h', 'i', 0, 0})
	require.NoError(t, err)
	assert.Equal(t, []byte{id, messageType, 'h', 'i'}, mustRead(t, host))
}

func TestMasterMap(t *testing.T) {
	goggi := NewMastermap(8)
	randKey := generateRandomKey(8)
	_, ok := goggi.Get(randKey)
	assert.False(t, ok, "No item with that key")

	item := newHost()
	goodKey := goggi.Register(item)
	result, ok := goggi.Get(goodKey)
	assert.True(t, ok, "Item with that key should exist")
	assert.Equal(t, item, result, "Not the same item")

	goggi.Unregister(goodKey)
	_, ok = goggi.Get(goodKey)
	assert.False(t, ok, "No item with that key")
}

func TestRelayGoroutinesCounted(t *testing.T) {
	s := startServer(t)
	host := s.mustDial(t, "ws", "")
	defer host.Close()
	mustRead(t, host)
	assert.GreaterOrEqual(t, relayGoroutines(), 3, "runHost and its two pumps are counted")
}
