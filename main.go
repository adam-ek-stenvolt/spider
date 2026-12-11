// Copyright 2013 The Gorilla WebSocket Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package main

import (
	"crypto/tls"
	"flag"
	"log"
	"net/http"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"
)

var (
	addr     = flag.String("addr", ":8080", "plain HTTP address for websockets (ws://); \"\" turns it off")
	domain   = flag.String("domain", "", "domain name: get a certificate from Let's Encrypt and serve wss:// and WebTransport (https://)")
	email    = flag.String("email", "", "contact e-mail for Let's Encrypt (optional)")
	certDir  = flag.String("cert-dir", "certs", "directory where the Let's Encrypt certificate and account key are kept")
	acmeURL  = flag.String("acme-url", "", "ACME directory URL; default Let's Encrypt production (test with "+stagingURL+")")
	httpAddr = flag.String("http-addr", ":80", "with -domain: address for Let's Encrypt's HTTP challenge and the redirect to https")
	tlsAddr  = flag.String("tls-addr", "", "address for wss:// (TCP) and WebTransport (UDP); default :443, or :4433 with -dev")
	dev      = flag.Bool("dev", false, "self-signed certificate for localhost, for local tests; its hash is served at /cert-hash")
)

func serveHello(w http.ResponseWriter, r *http.Request) {
	log.Println(r.URL)
	data := []byte("I am alive!")
	w.Write(data)
}

func newMux(mm *Mastermap, wts *webtransport.Server) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/", serveHello)

	mux.HandleFunc("/net/", func(w http.ResponseWriter, r *http.Request) {
		serveClient(mm, wts, w, r)
	})
	mux.HandleFunc("/net", func(w http.ResponseWriter, r *http.Request) {
		serveHost(mm, wts, w, r)
	})
	return mux
}

// newWebTransportServer returns an HTTP/3 server (UDP) for WebTransport sessions.
// Set its H3.Handler before serving.
func newWebTransportServer(addr string, tlsConf *tls.Config) *webtransport.Server {
	h3 := &http3.Server{
		Addr: addr,
		TLSConfig: http3.ConfigureTLSConfig(&tls.Config{
			GetCertificate: ecdsaForTLS13(tlsConf.GetCertificate),
			Certificates:   tlsConf.Certificates,
		}),
		QUICConfig: &quic.Config{
			EnableDatagrams:                  true,
			EnableStreamResetPartialDelivery: true,
			KeepAlivePeriod:                  15 * time.Second,
		},
	}
	webtransport.ConfigureHTTP3Server(h3)
	return &webtransport.Server{
		H3: h3,
		// allow all connections, as for websockets
		CheckOrigin: func(r *http.Request) bool { return true },
	}
}

// newTLSServer returns the HTTPS server (TCP) for wss://. HTTP/2 is off:
// websockets need HTTP/1.1 here.
func newTLSServer(addr string, tlsConf *tls.Config, h http.Handler) *http.Server {
	return &http.Server{
		Addr:         addr,
		Handler:      h,
		TLSConfig:    tlsConf,
		TLSNextProto: map[string]func(*http.Server, *tls.Conn, http.Handler){},
	}
}

func main() {
	flag.Parse()
	mm := NewMastermap(4)

	var tlsConf *tls.Config
	var acmeHandler http.Handler
	switch {
	case *domain != "" && *dev:
		log.Fatal("use -domain or -dev, not both")
	case *domain != "":
		if *tlsAddr == "" {
			*tlsAddr = ":443"
		}
		tlsConf, acmeHandler = letsEncrypt(*domain, *email, *certDir, *acmeURL, *tlsAddr)
	case *dev:
		var err error
		tlsConf, err = devCertificate()
		if err != nil {
			log.Fatal(err)
		}
		if *tlsAddr == "" {
			*tlsAddr = ":4433"
		}
	}

	var wts *webtransport.Server
	if tlsConf != nil {
		wts = newWebTransportServer(*tlsAddr, tlsConf)
	}
	mux := newMux(mm, wts)
	if wts != nil {
		wts.H3.Handler = mux
	}
	if *dev {
		mux.HandleFunc("/cert-hash", serveCertHash(tlsConf))
	}

	errs := make(chan error, 4)
	if *addr != "" {
		log.Println("Starting on http://localhost" + *addr + "/ (ws://)")
		go func() { errs <- http.ListenAndServe(*addr, mux) }()
	}
	if acmeHandler != nil {
		log.Println("Let's Encrypt HTTP challenge and redirect to https on " + *httpAddr)
		go func() { errs <- http.ListenAndServe(*httpAddr, acmeHandler) }()
	}
	if tlsConf != nil {
		log.Println("Starting wss:// (TCP) and WebTransport (UDP) on " + *tlsAddr)
		go func() { errs <- newTLSServer(*tlsAddr, tlsConf, mux).ListenAndServeTLS("", "") }()
		go func() { errs <- wts.ListenAndServe() }()
	}
	if *addr == "" && tlsConf == nil {
		log.Fatal("nothing to serve: give -addr, -domain or -dev")
	}
	log.Fatal(<-errs)
}
