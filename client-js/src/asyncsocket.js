import * as util from './../lib/util.js';
let WebSocket = await webSocketLoader();

async function webSocketLoader() {
	if (typeof window === 'undefined'){
		console.log("Loading NodeJS Websocket module")
		let NodeWebSocket = await import('websocket')
		return NodeWebSocket.default.w3cwebsocket;
	}
	else {
		console.log("Loading native Browser Websocket support")
		return self.WebSocket;
	}
}

export async function setupWebsocket(uri){
	let webSocket = new WebSocket(uri);
	webSocket.binaryType = "arraybuffer";
	// Messages that arrive before wrapWebsocket sets its handler (the server may
	// send right after the handshake) are kept here and handed over in order.
	webSocket.earlyMessages = [];
	webSocket.onmessage = (event) => webSocket.earlyMessages.push(event);
	return await new Promise(function (resolve, reject) {
		webSocket.onclose = function(){
			reject("Closed during connection");
		};

		webSocket.onerror = function(){
			reject("Error during connection: " + uri);
		};

		webSocket.onopen = function() {
			resolve(webSocket)
		};
	});
}

// Opens a WebTransport session and returns an object that behaves like an open
// WebSocket (binaryType "arraybuffer"), so wrapWebsocket and spidersocket work with
// it unchanged. The messages travel on one bidirectional stream, each as a 2-byte
// big-endian length followed by the message. The empty frame sent first makes the
// server see the stream at once (some clients announce a stream only with data).
// options go to new WebTransport(url, options), e.g. serverCertificateHashes;
// options.timeout (ms, default 5000) limits the wait for the connection.
export async function setupWebTransport(url, options = {}){
	const { timeout = 5000, ...wtOptions } = options;
	const transport = new WebTransport(url, wtOptions);
	transport.closed.catch(() => {});
	try {
		await util.runWithTimeout(transport.ready, timeout);
	}
	catch (e) {
		try { transport.close(); } catch (e2) {}
		throw "WebTransport connection failed: " + url + (e ? " (" + e + ")" : " (timeout)");
	}
	let stream;
	try {
		stream = await transport.createBidirectionalStream();
	}
	catch (e) {
		try { transport.close(); } catch (e2) {}
		throw "WebTransport stream failed: " + url + " (" + e + ")";
	}
	const writer = stream.writable.getWriter();
	const reader = stream.readable.getReader();

	const socket = {
		url: url,
		binaryType: "arraybuffer",
		readyState: 1, // OPEN
		onopen: () => {},
		onclose: () => {},
		onerror: () => {},
		onmessage: () => {},
		send: send,
		close: close
	};

	function frame(bytes){
		const f = new Uint8Array(2 + bytes.length);
		f[0] = bytes.length >> 8;
		f[1] = bytes.length & 0xff;
		f.set(bytes, 2);
		return f;
	}

	function send(message){
		if (socket.readyState !== 1) {
			throw new Error("WebTransport is not open");
		}
		const bytes = message instanceof Uint8Array ? message : new Uint8Array(message);
		if (bytes.length > 0xffff) {
			throw new Error("Message too large");
		}
		writer.write(frame(bytes)).catch(() => {});
	}

	function close(){
		if (socket.readyState >= 2) {
			return;
		}
		socket.readyState = 2; // CLOSING
		transport.close();
	}

	// Events are dispatched as tasks, as for a WebSocket, so that handlers set
	// right after this function returns get every message.
	function dispatch(handler, event){
		setTimeout(() => socket[handler](event), 0);
	}

	async function readFrames(){
		let buffer = new Uint8Array(0);
		try {
			for (;;) {
				const { value, done } = await reader.read();
				if (done) {
					break;
				}
				const joined = new Uint8Array(buffer.length + value.length);
				joined.set(buffer);
				joined.set(value, buffer.length);
				buffer = joined;
				while (buffer.length >= 2) {
					const n = (buffer[0] << 8) | buffer[1];
					if (buffer.length < 2 + n) {
						break;
					}
					const message = buffer.slice(2, 2 + n);
					buffer = buffer.slice(2 + n);
					if (n > 0) {
						dispatch("onmessage", { data: message.buffer });
					}
				}
			}
		}
		catch (e) {
			// the session closed; reported below
		}
		// The server ends the stream when it closes, after its last message:
		// everything is read, so close the session (the server waits for that).
		close();
	}

	writer.write(new Uint8Array([0, 0])).catch(() => {});
	readFrames();
	transport.closed
		.catch((e) => dispatch("onerror", e))
		.finally(() => {
			socket.readyState = 3; // CLOSED
			dispatch("onclose", {});
		});
	return socket;
}

// Opens a connection by URL scheme: https:// with WebTransport, ws:// and wss://
// with a WebSocket. Where WebTransport is missing or fails, an https:// URL falls
// back to wss:// on the same host and path, unless options.fallback is false.
// options.webTransport goes to setupWebTransport.
// Hosts (host:port) where WebTransport failed, and when: for a while, later
// connections there go straight to wss:// instead of waiting for it again.
const noWebTransport = new Map();
const retryWebTransportMs = 5 * 60 * 1000;

export async function setupSocket(url, options = {}){
	const u = new URL(url);
	if (u.protocol !== "https:") {
		return await setupWebsocket(url);
	}
	const failedAt = noWebTransport.get(u.host);
	const recentlyFailed = failedAt !== undefined && Date.now() - failedAt < retryWebTransportMs;
	if (typeof WebTransport !== "undefined" && (options.fallback === false || !recentlyFailed)) {
		try {
			return await setupWebTransport(url, options.webTransport);
		}
		catch (e) {
			if (options.fallback === false) {
				throw e;
			}
			noWebTransport.set(u.host, Date.now());
			console.warn(e + "; trying wss://");
		}
	}
	else if (options.fallback === false) {
		throw "WebTransport is not supported here";
	}
	u.protocol = "wss:";
	return await setupWebsocket(u.toString());
}

export function wrapWebsocket(webSocket){

	webSocket.onclose = () => {
		exposedFunctions.readyState = WebSocket.CLOSED;
		exposedFunctions.onclose();
	}
	webSocket.onopen = () => exposedFunctions.readyState = WebSocket.OPEN;
	webSocket.onerror = (e) => exposedFunctions.onerror(e);
	webSocket.onmessage = messageEvent

	let readQueue = util.waitQueue();

	function messageEvent(event){
		readQueue.push(new Uint8Array(event.data));
	}

	for (const event of webSocket.earlyMessages || []) {
		messageEvent(event);
	}
	webSocket.earlyMessages = [];

	async function receive(waitTime){
		return (await readQueue.pull(waitTime))[0];
	}

	function send(message){
		webSocket.send(message);
	}

	function close() {
		return new Promise(function (resolve) {
			webSocket.onclose = function(){
				exposedFunctions.readyState = WebSocket.CLOSED
				resolve();
				exposedFunctions.onclose()
			}
			exposedFunctions.readyState = WebSocket.CLOSING
			webSocket.close();
		})
	}

	let exposedFunctions = {
		onerror: (e) => console.error('ERROR: ', e),
		onclose: () => {},
		close: close,
		receive: receive,
		send: send,
		CONNECTING: WebSocket.CONNECTING,
		OPEN: WebSocket.OPEN,
		CLOSING: WebSocket.CLOSING,
		CLOSED: WebSocket.CLOSED,
		readyState: WebSocket.OPEN
	}

	return exposedFunctions;
}

