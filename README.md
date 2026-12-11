# Spider - a sort of websocket proxy

## Live examples

* [Is Alive?](https://spider-8t2d6.ondigitalocean.app)
* [Run testes in browser](https://hakanols.github.io/spider/client-js/test/runJs.html?file=test.js)
* [Chat example](https://hakanols.github.io/spider/client-js/chat_example.html)

## WebTransport and Let's Encrypt

The spider speaks the same protocol over websockets and over
[WebTransport](https://developer.mozilla.org/en-US/docs/Web/API/WebTransport_API)
(HTTP/3 over QUIC). A host and its clients may use either, in any mix.

* `ws://host:8080/net` - websocket, plain HTTP (as before; the default)
* `wss://host/net` - websocket over TLS (TCP 443)
* `https://host/net` - WebTransport (UDP 443)

In JS, `createSpiderSocket('https://host/net', listener)` uses WebTransport and falls back
to `wss://` on the same host where the browser has no WebTransport or it fails (UDP blocked).
`asyncsocket.setupSocket(url)` does the same for a single connection.

On a WebTransport session the client opens one bidirectional stream; every message is a
2-byte big-endian length followed by the message, and empty frames are skipped (the client
sends one first, so that the server sees the stream at once). To close a session the server
ends the stream after its last message, and the client closes the session once it has read it.
Empty messages are ignored, on both transports.

### Server modes

    go run .                              # ws:// on :8080, as before
    go run . -domain spider.example.com   # + Let's Encrypt, wss:// and WebTransport on 443
    go run . -dev                         # + self-signed localhost certificate on :4433 (tests)

With `-domain` the server gets and renews its certificate from Let's Encrypt
(`golang.org/x/crypto/acme/autocert`): it answers the challenge on port 80 (which otherwise
redirects to https) and keeps the certificate in `-cert-dir` (default `certs`). Use
`-acme-url https://acme-staging-v02.api.letsencrypt.org/directory` to try it against
Let's Encrypt's staging server first, `-email` for expiry notices, and `-addr ""` to turn off
plain ws:// on 8080. `go run . -h` lists all flags.

### Deploying with WebTransport

WebTransport needs UDP and HTTP/3 all the way to the server. **DigitalOcean App Platform
can't do that**: its edge [relays HTTP/2 and HTTP/3 to the container as HTTP/1.1](https://docs.digitalocean.com/products/app-platform/details/limits),
and containers there take no UDP. App Platform still runs the plain websocket mode as before.
For WebTransport use a Droplet (or any server) with:

* a DNS name pointing at it (A/AAAA record),
* open ports 80/tcp, 443/tcp and 443/udp,
* a volume for the certificate, so restarts don't order new ones:

      docker build --rm -t spider .
      docker run -d --restart unless-stopped -p 80:80 -p 443:443/tcp -p 443:443/udp \
          -v spider-certs:/certs spider /app -domain spider.example.com -cert-dir /certs -addr ""

## Testing on local host

### Install
* Golang
* Node.js (v14 or higher)
* NPM

      npm install websocket
      
### Run
* Run Go from /. `go test` starts its own servers (websocket and WebTransport) on free ports.

      go run .
      go test
  
* Run JS tests from /client-js. Have a Spider server running on localhost. `npm run test`
  (Node) tests websockets. In the browser, `npm run browser` also tests WebTransport when the
  server runs with `-dev`: the page reads the certificate hash from
  `http://localhost:8080/cert-hash` and passes it to the browser
  (`serverCertificateHashes`), so no certificate needs to be installed.

      go run . -dev
      npm run test
      npm run browser
      npm run chat

* Local Docker

      docker build --rm -t spider .
      docker run --rm -p 8080:8080/tcp -t spider
