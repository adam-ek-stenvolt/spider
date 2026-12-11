package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"math/big"
	"net"
	"net/http"
	"time"

	"golang.org/x/crypto/acme"
	"golang.org/x/crypto/acme/autocert"
)

const stagingURL = "https://acme-staging-v02.api.letsencrypt.org/directory"

// letsEncrypt returns a TLS configuration that gets and renews a certificate for
// domain from Let's Encrypt (or the ACME server at acmeURL), and the handler for
// the HTTP challenge, which also redirects other requests to https on tlsAddr.
func letsEncrypt(domain, email, dir, acmeURL, tlsAddr string) (*tls.Config, http.Handler) {
	m := &autocert.Manager{
		Prompt:     autocert.AcceptTOS,
		HostPolicy: autocert.HostWhitelist(domain),
		Cache:      autocert.DirCache(dir),
		Email:      email,
	}
	if acmeURL != "" {
		m.Client = &acme.Client{DirectoryURL: acmeURL}
	}
	return &tls.Config{
		GetCertificate: m.GetCertificate,
		// no "h2": websockets need HTTP/1.1; acme-tls/1 is the TLS-ALPN challenge
		NextProtos: []string{"http/1.1", acme.ALPNProto},
	}, m.HTTPHandler(redirectToHTTPS(tlsAddr))
}

// redirectToHTTPS redirects to the same host and path on https, on tlsAddr's port.
func redirectToHTTPS(tlsAddr string) http.Handler {
	_, port, _ := net.SplitHostPort(tlsAddr)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		if port != "" && port != "443" {
			host = net.JoinHostPort(host, port)
		}
		http.Redirect(w, r, "https://"+host+r.URL.RequestURI(), http.StatusFound)
	})
}

// ecdsaForTLS13 wraps autocert's GetCertificate for QUIC. autocert picks an ECDSA
// certificate only if the client offers a TLS 1.2 ECDSA cipher suite; QUIC is TLS 1.3
// only, so WebTransport clients would get a second, RSA certificate. Adding such a
// suite lets autocert serve the same ECDSA certificate as on TCP; it still checks
// that the client's signature schemes and curves allow ECDSA.
func ecdsaForTLS13(get func(*tls.ClientHelloInfo) (*tls.Certificate, error)) func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	if get == nil {
		return nil
	}
	return func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
		h := *hello
		h.CipherSuites = append([]uint16{tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256}, hello.CipherSuites...)
		return get(&h)
	}
}

// devCertificate makes a self-signed certificate for localhost. Browsers accept it
// for WebTransport through serverCertificateHashes, which requires an ECDSA key and
// a validity of at most 14 days.
func devCertificate() (*tls.Config, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	template := x509.Certificate{
		SerialNumber:          big.NewInt(now.UnixNano()),
		Subject:               pkix.Name{CommonName: "localhost"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(10 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback},
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		NextProtos:   []string{"http/1.1"},
	}, nil
}

// certHash is the SHA-256 of the first certificate, for serverCertificateHashes.
func certHash(tlsConf *tls.Config) string {
	sum := sha256.Sum256(tlsConf.Certificates[0].Certificate[0])
	return hex.EncodeToString(sum[:])
}

// serveCertHash serves the hash of the -dev certificate, so a test page can pass it
// to new WebTransport(url, {serverCertificateHashes: ...}).
func serveCertHash(tlsConf *tls.Config) http.HandlerFunc {
	hash := certHash(tlsConf)
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Write([]byte(hash))
	}
}
