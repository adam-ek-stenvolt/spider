package main

import (
	"bytes"
	"encoding/hex"
	"io"
	"log"
	"net/http"
	"strings"
	"time"
	"fmt"

	"github.com/gorilla/websocket"
	"github.com/quic-go/webtransport-go"
)

const (
	messageType byte = 0
	openType         = 1
	closeType        = 2
)

const (
	// Time allowed to write a message to the peer.
	writeWait = 10 * time.Second

	// Time allowed to read the next pong message from the peer.
	pongWait = 60 * time.Second

	// Send pings to peer with this period. Must be less than pongWait.
	pingPeriod = (pongWait * 9) / 10

	// Maximum message size allowed from peer.
	maxMessageSize = 512
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		// allow all connections by default
		return true
	},
}

type Host struct {
	startClient       chan msgConn
	closeClientSignal chan byte
	done              chan struct{} // closed when runHost ends
}

func newHost() *Host {
	return &Host{
		startClient:       make(chan msgConn),
		closeClientSignal: make(chan byte, 64),
		done:              make(chan struct{}),
	}
}

type Client struct {
	sendChannel chan []byte
	closeSignal chan struct{}
	conn        msgConn
	done        chan struct{} // closed when runClient ends
}

func newClient(conn msgConn) *Client {
	return &Client{
		sendChannel: make(chan []byte, 256),
		closeSignal: make(chan struct{}, 8),
		conn:        conn,
		done:        make(chan struct{}),
	}
}

// sendToClient queues a message for the client (nil: close after the messages
// queued before it), unless the client has ended.
func sendToClient(client Client, message []byte) {
	select {
	case client.sendChannel <- message:
	case <-client.done:
	}
}

func createMessageWithData(id byte, cmd byte, data []byte) []byte {
	var buf bytes.Buffer
	buf.WriteByte(id)
	buf.WriteByte(cmd)
	buf.Write(data)
	return buf.Bytes()
}

func createMessage(id byte, cmd byte) []byte {
	return []byte{id, cmd}
}

func writePump(conn msgConn, channel chan []byte, closeSignal chan<- struct{}, killWritePump <-chan struct{}) {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		closeSignal <- struct{}{}
		ticker.Stop()
	}()
	for {
		select {
		case <- killWritePump:
		    return
			
		case message, ok := <-channel:
			if !ok || message == nil {
				conn.WriteClose()
				return
			}

			err := conn.WriteMessage(message)
			if err != nil {
				return
			}

		case <-ticker.C:
			if err := conn.Ping(); err != nil {
				return
			}
		}
	}
}

func readPump(conn msgConn, receiveChannel chan []byte, closeSignal chan<- struct{}) {
	defer func() {
		closeSignal <- struct{}{}
		close(receiveChannel)
	}()
	for {
		message, err := conn.ReadMessage()
		if err != nil {
			if err != io.EOF && !websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("readPump error: %v", err)
			}
			return
		}
		receiveChannel <- message
	}
}

func runHost(hostConn msgConn, mm *Mastermap) {
	clientList := NewMastermap(1)
	host := newHost()
	key := mm.Register(*host)
	killWritePump := make(chan struct{}, 1) // writePump may have returned already
	hostSendChannel := make(chan []byte, 256)	
	hostReceiveChannel := make(chan []byte, 256)
	closeHostSignal := make(chan struct{}, 8)

	defer func() {
		mm.Unregister(key)
		close(host.done)
		log.Println( fmt.Sprintf("Close spider socket: %x", key ))
		for index, item := range clientList.items {
			id := []byte(index)[0]
			log.Println( fmt.Sprintf("Spider socket %x request close client: %x", key, []byte{id}) )
			client, ok := item.(Client)
			if !ok {
				log.Println("Not a Client object")
			} else {
				sendToClient(client, nil) // close, after the messages queued before it
			}
		}
		hostConn.Close()
		killWritePump <- struct{}{}
	}()
	
	go writePump(hostConn, hostSendChannel, closeHostSignal, killWritePump)
	go readPump(hostConn, hostReceiveChannel, closeHostSignal)
	
	log.Println( fmt.Sprintf("New spider socket: %x", key) )
	hostSendChannel <- key[:]

	for {
		select {
		case clientConn := <-host.startClient:
			client := newClient(clientConn)
			id := clientList.Register(*client)[0]
			log.Println( fmt.Sprintf("New socket key: %x id: %x", key, []byte{id}) )
			hostSendChannel <- createMessage(id, openType)
			go runClient(client, hostSendChannel, host.closeClientSignal, host.done, id)

		case id := <-host.closeClientSignal:
			if (clientList.Has([]byte{id})){
				hostSendChannel <- createMessage(id, closeType)
				clientList.Unregister([]byte{id})
				log.Println( fmt.Sprintf("Close socket key: %x id: %x", key, []byte{id}) )
			}else{
				log.Println( fmt.Sprintf("Could not find and close socket key: %x id: %x", key, []byte{id}) )
			}

		case message, ok := <-hostReceiveChannel:
			if !ok {
				return
			}
			buf := bytes.NewBuffer(message)
			id, err := buf.ReadByte()
			if err != nil {
				log.Println(err)
				return
			}
			item, ok := clientList.Get([]byte{id})
			if !ok {
				log.Println("Item missing: " + string(id))
				return
			}
			client, ok := item.(Client)
			if !ok {
				log.Println("Not a Client object")
				return
			}
			cmd, err := buf.ReadByte()
			if err != nil {
				log.Println(err)
				return
			}
			switch cmd { // ToDo pause event
				case messageType:
					// all the rest is data (a 255-byte buffer cut longer data, and
					// empty data ended the host); empty messages are ignored
					if data := buf.Bytes(); len(data) > 0 {
						sendToClient(client, data)
					}
		
				case closeType:
					sendToClient(client, nil) // close, after the messages queued before it
		
				default:
					log.Println( fmt.Sprintf("Unknown byte: %x", cmd) )
			}

		case <- closeHostSignal:
		    return
		}
	}
}

func runClient(client *Client, hostSendChannel chan<- []byte, closeClientSignal chan<- byte, hostDone <-chan struct{}, id byte) {
	killWritePump := make(chan struct{}, 1) // writePump may have returned already
	defer func() {
		killWritePump <- struct{}{}
		client.conn.Close()
		close(client.done)
		select { // tell the host, unless it has ended
		case closeClientSignal <- id:
		case <-hostDone:
		}
	}()
	receiveChannel := make(chan []byte, 256)

	go writePump(client.conn, client.sendChannel, client.closeSignal, killWritePump)
	go readPump(client.conn, receiveChannel, client.closeSignal)
	
	for {
		select {
		case <- client.closeSignal:
			log.Println( fmt.Sprintf("Closing client socket: %x", []byte{id}) )
			err := client.conn.WriteClose()
			if  err != nil {
				log.Printf( "Fail to send close message: %v", err )
			}
			// Let the client read to the end and answer the close before the
			// connection goes; dropping it at once can lose the last messages.
			timer := time.NewTimer(closeWait)
			defer timer.Stop()
			for {
				select {
				case _, ok := <-receiveChannel:
					if ok {
						continue
					}
				case <-timer.C:
				}
				return
			}

		case message, ok := <-receiveChannel:
			if !ok {
				return
			}
			if len(message) == 0 {
				continue // empty messages are ignored, as on WebTransport
			}
			select {
			case hostSendChannel <- createMessageWithData(id, messageType, message):
			case <-hostDone:
			}
		}
	}
}

func serveHost(mm *Mastermap, wts *webtransport.Server, w http.ResponseWriter, r *http.Request) {
	conn, err := upgrade(w, r, wts)
	if err != nil {
		log.Println(err)
		return
	}

	go runHost(conn, mm)
}

func serveClient(mm *Mastermap, wts *webtransport.Server, w http.ResponseWriter, r *http.Request) {
	keyString := strings.Split(r.URL.Path, "/")[2]
	key, err := hex.DecodeString(keyString)
	if err != nil {
		log.Println(err)
		http.NotFound(w, r)
		return
	}
	item, ok := mm.Get(key)
	if !ok {
		log.Println("Can not find key " + keyString)
		http.NotFound(w, r)
		return
	}
	host, ok := item.(Host)
	if !ok {
		log.Println("Not a Net object")
		http.NotFound(w, r)
		return
	}
	conn, err := upgrade(w, r, wts)
	if err != nil {
		log.Println(err)
		return
	}
	select {
	case host.startClient <- conn:
	case <-host.done:
		conn.Close()
	}
}
