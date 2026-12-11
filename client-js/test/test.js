import * as util from './../lib/util.js';
import * as asyncsocket from './../src/asyncsocket.js';
import * as spidersocket from './../src/spidersocket.js';
import test from './tap-esm.js'

const isLocalhost = typeof location == 'undefined' || location.hostname === "localhost" || location.hostname === "127.0.0.1";
const onlieServer = "wss://spider-8t2d6.ondigitalocean.app/net";
const localServer = "ws://localhost:8080/net";
const testServerUri = ( isLocalhost ? localServer : onlieServer );

console.log('Version: 0.0.10')

test('Is a spider running', async function (t) {
	const whatToDo = 'Run from terminal: go run .';
	console.log(testServerUri);
	try {
		let conn = await asyncsocket.setupWebsocket(testServerUri);
		await conn.close();
	}
	catch (e) {
		t.fail("Got error: " + e);
		throw "No websocket running. "+e
	}
	t.end();
});

test('Test async timeout', async function (t) {
	await util.runWithTimeout(util.sleep(10), 20);
	try {
		await util.runWithTimeout(util.sleep(20), 10);
		t.fail("Sholud never be reached");
	}
	catch(e) {
		t.pass("Should throw an timeout")
	}

	t.end();
});


test('Test async triggWaiter', async function (t) {
	let trigger = util.triggWaiter()

	let startTime = Date.now()
	trigger.waiter(500)
	.then(function(diff){	
		console.debug("Trigger wait reports time: " + diff)
		t.pass("Should happen");
	})
	trigger.trigg();
	t.ok(Date.now() - startTime < 50, "Should go fast");

	startTime = Date.now();
	let diff = await trigger.waiter(500);
	console.debug("Trigger wait reports time: " + diff);
	t.ok(450 < Date.now() - startTime, "Should go slow");

	t.end();
});

test('Test queue', async function (t) {
	let queue = util.waitQueue();
	queue.push("gris");
	queue.push("svin");

	t.equal((await queue.pull(50))[0], "gris", "Got correct string 'gris'");
	t.equal((await queue.pull(50))[0], "svin", "Got correct string 'svin'");
	t.equal((await queue.pull(50))[0], null, "Should time out");

	let trigger = util.triggWaiter();
	queue.pull(50)
	.then(function([data, delay]){
		t.equal(data, "galt", "Got correct string 'galt'");
		console.debug("Pull returned after: " + delay)
		trigger.trigg();
	})
	.catch(function(err){
		t.fail("Should not get error: " + err.message);
	})
	queue.push("galt")

	await trigger.waiter(50); // Remove to expose error in queue
	queue.push("sugga");
	t.equal((await queue.pull(50))[0], "sugga", "Got correct string 'sugga'");

	t.end();
});

test('Test websocket sanity', async function (t) {
	let hostConn = asyncsocket.wrapWebsocket(await asyncsocket.setupWebsocket(testServerUri));
	let socketId = await hostConn.receive(200);
	console.log("Socket ID: " + socketId);

	let nothing = await hostConn.receive(200);
	console.log("Got nothing?: " + nothing);

	await hostConn.close();
	t.end();
});

// WebTransport needs a browser that has it and a local spider started with:
//   go run . -dev
// which serves WebTransport on https://localhost:4433 with a self-signed
// certificate, and that certificate's hash on http://localhost:8080/cert-hash.
const wtServerUri = "https://localhost:4433/net";
const certHashUri = "http://localhost:8080/cert-hash";
let wtOptions = null;

async function webTransportOptions(){
	if (wtOptions == null) {
		const hash = await (await fetch(certHashUri)).text();
		wtOptions = { serverCertificateHashes: [{ algorithm: "sha-256", value: util.hex2ab(hash) }] };
	}
	return wtOptions;
}

const transports = [{
	name: "websocket",
	uri: testServerUri,
	connect: async (url) => asyncsocket.wrapWebsocket(await asyncsocket.setupWebsocket(url)),
	options: async () => ({})
}];
if (typeof WebTransport !== "undefined" && isLocalhost) {
	transports.push({
		name: "WebTransport",
		uri: wtServerUri,
		connect: async (url) => asyncsocket.wrapWebsocket(await asyncsocket.setupWebTransport(url, await webTransportOptions())),
		options: async () => ({ webTransport: await webTransportOptions(), fallback: false })
	});
}
else {
	console.log("# No WebTransport here: its tests are skipped");
}

for (const tr of transports) {
	test('Test spider (' + tr.name + ')', async function (t) {
		const messageTypeNew = 1
		const messageTypeMessage = 0
		const messageTypeClose = 2

		let hostConn = await tr.connect((tr.uri));
		let socketId = await hostConn.receive(200);
		let clientAddress = tr.uri + '/' + util.ab2hex(socketId);
		console.log("Host Address: " + clientAddress);
		let clientConn = await tr.connect((clientAddress));

		let m1 = await hostConn.receive(200);
		t.ok(m1 != null, "m1 is not null");
		let sessionId = m1[0];
		console.log("Session id: " + util.ab2hex([sessionId]));
		t.equal(m1[1], messageTypeNew, "Got new session");

		console.log("Got session id. Start 1s wait")
		let testMessage1 = util.hex2ab("deadbeef")
		clientConn.send(testMessage1)
		let m2 = await hostConn.receive(200);
		t.ok(m2 != null, "m2 is not null");
		t.equal(m2[0], sessionId, "Matching session id");
		t.equal(m2[1], messageTypeMessage, "Got new message");
		t.arrayEqual(m2.slice(2), testMessage1, "M2 matching message");

		let testMessage2 = util.hex2ab("feedcafe")
		let message = new Uint8Array( [sessionId, messageTypeMessage, ...testMessage2]);
		hostConn.send(message)
		let m3 = await clientConn.receive(200);
		t.ok(m3 != null, "m3 is not null");
		t.arrayEqual(m3, testMessage2, "M3 matching message");

		await clientConn.close();
		let m4 = await hostConn.receive(200);
		t.ok(m4 != null, "m4 is not null");
		t.arrayEqual(m4[0], sessionId, "Matching session id");
		t.arrayEqual(m4[1], messageTypeClose, "Got session close");
		t.equal(clientConn.readyState, clientConn.CLOSED, "clientConn is close")

		await hostConn.close();
		t.end();
	});

	test('Test spider close (' + tr.name + ')', async function (t) {
		const messageTypeNew = 1
		const messageTypeClose = 2

		let hostConn = await tr.connect((tr.uri));
		let socketId = await hostConn.receive(200);
		let clientAddress = tr.uri + '/' + util.ab2hex(socketId);
		console.log("Host Address: " + clientAddress);

		let clientConn1 = await tr.connect((clientAddress));
		let m11 = await hostConn.receive(200);
		t.ok(m11 != null, "m11 is not null");
		let sessionId1 = m11[0];
		console.log("Session id: " + util.ab2hex([sessionId1]));
		t.equal(m11[1], messageTypeNew, "Got new session");

		let clientConn2 = await tr.connect((clientAddress));
		let m21 = await hostConn.receive(200);
		t.ok(m21 != null, "m11 is not null");
		let sessionId2 = m21[0];
		console.log("Session id: " + util.ab2hex([sessionId2]));
		t.equal(m21[1], messageTypeNew, "Got new session");

		let clientConn3 = await tr.connect((clientAddress));
		let m31 = await hostConn.receive(200);
		t.ok(m31 != null, "m11 is not null");
		let sessionId3 = m31[0];
		console.log("Session id: " + util.ab2hex([sessionId3]));
		t.equal(m31[1], messageTypeNew, "Got new session");

		/////////// Setup Done ///////////////////////

		let closeQueue = util.waitQueue();

		clientConn1.onclose = () => closeQueue.push("clientConn1")
		console.log("Send close from host on id: " + util.ab2hex([sessionId1]));
		hostConn.send(new Uint8Array( [sessionId1, messageTypeClose] ));
		let m12 = await hostConn.receive(200);
		t.ok(m12 != null, "m12 is not null");
		t.arrayEqual(m12[0], sessionId1, "Matching session id");
		t.arrayEqual(m12[1], messageTypeClose, "Got session close");
		let [closeString, closeDelay] = await closeQueue.pull(4000);
		console.debug('Time before received close: ' + closeDelay);
		t.equal(closeString, "clientConn1", "Close wait for: clientConn1");
		t.equal(clientConn1.readyState, clientConn1.CLOSED, "clientConn1 is close");

		clientConn2.onclose = () => closeQueue.push("clientConn2")
		console.log("Client closed with id: " + util.ab2hex([sessionId2]));
		await clientConn2.close();
		let m22 = await hostConn.receive(200);
		t.ok(m22 != null, "m12 is not null");
		t.arrayEqual(m22[0], sessionId2, "Matching session id");
		t.arrayEqual(m22[1], messageTypeClose, "Got session close");
		[closeString, closeDelay] = await closeQueue.pull(4000);
		console.debug('Time before received close: ' + closeDelay);
		t.equal(closeString, "clientConn2", "Close wait for: clientConn2");
		t.equal(clientConn2.readyState, clientConn2.CLOSED, "clientConn2 is close");
	
		clientConn3.onclose = () => closeQueue.push("clientConn3")
		console.log("Close host socket");
		await hostConn.close();
		[closeString, closeDelay] = await closeQueue.pull(4000);
		console.debug('Time before received close: ' + closeDelay);
		t.equal(closeString, "clientConn3", "Close wait for: clientConn3");
		t.equal(clientConn3.readyState, clientConn3.CLOSED, "clientConn3 is close");
		t.equal(hostConn.readyState, hostConn.CLOSED, "hostConn is close");

		t.end();
	});

	test('Test message before close (' + tr.name + ')', async function (t) {
		let hostConn = await tr.connect((tr.uri));
		let socketId = await hostConn.receive(200);
		let clientConn = await tr.connect((tr.uri + '/' + util.ab2hex(socketId)));
		let m1 = await hostConn.receive(200);
		t.ok(m1 != null, "Got new session");
		let sessionId = m1[0];
		let closeQueue = util.waitQueue();
		clientConn.onclose = () => closeQueue.push("clientConn");
		for (let i = 0; i < 5; i++) {
			hostConn.send(new Uint8Array([sessionId, 0, i, 1, 2, 3]));
		}
		hostConn.send(new Uint8Array([sessionId, 2]));
		for (let i = 0; i < 5; i++) {
			t.arrayEqual(await clientConn.receive(1000), new Uint8Array([i, 1, 2, 3]), "Message " + i + " before the close");
		}
		let [closeString, closeDelay] = await closeQueue.pull(4000);
		t.equal(closeString, "clientConn", "Then the client is closed");
		await hostConn.close();
		t.end();
	});

	test('Test spider socket (' + tr.name + ')', async function (t) {
		let newSocketQueue = util.waitQueue();

		let ss = await spidersocket.createSpiderSocket(tr.uri,
			(newSocket) => newSocketQueue.push(newSocket), await tr.options() );
		t.equal(ss.readyState, ss.OPEN, "Spider Socket is open");
		let connUrl = ss.getConnUrl()

		let clientConn1 = await tr.connect((connUrl));
		let [socket, socketDelay] = await newSocketQueue.pull(1000);
		console.debug('Time before received socket: ' + socketDelay);
		t.ok(socket != null, 'Got a socket');
		let hostSocket1 = asyncsocket.wrapWebsocket(socket)
		t.equal(clientConn1.readyState, clientConn1.OPEN, "clientConn1 is open");
		t.equal(hostSocket1.readyState, clientConn1.OPEN, "hostSocket1 is open");

		let testMessage1 = util.hex2ab("deadbeef")
		hostSocket1.send(testMessage1);
		let m1 = await clientConn1.receive(200);
		t.arrayEqual(m1, testMessage1, "M1 matching message");

		let testMessage2 = util.hex2ab("feedcafe");
		clientConn1.send(testMessage2);
		let m2 = await hostSocket1.receive(200);
		t.arrayEqual(m2, testMessage2, "M2 matching message");

		let clientConn2 = await tr.connect((connUrl));
		[socket, socketDelay] = await newSocketQueue.pull(1000);
		console.debug('Time before received socket: ' + socketDelay);
		t.ok(socket != null, 'Got a socket');
		let hostSocket2 = asyncsocket.wrapWebsocket(socket)

		let testMessage3 = util.hex2ab("01234567")
		hostSocket2.send(testMessage3);
		let m3 = await clientConn2.receive(200);
		t.arrayEqual(m3, testMessage3, "M3 matching message");

		let testMessage4 = util.hex2ab("89abcdef");
		clientConn2.send(testMessage4);
		let m4 = await hostSocket2.receive(200);
		t.arrayEqual(m4, testMessage4, "M4 matching message");

		let closeQueue = util.waitQueue();

		hostSocket1.onclose = () => closeQueue.push("hostSocket1")
		await clientConn1.close();
		let [closeString, closeDelay] = await closeQueue.pull(4000);
		console.debug('Time before received close: ' + closeDelay);
		hostSocket1.onclose = () => {}
		t.equal(closeString, "hostSocket1", "Close wait for: hostSocket1");
		t.equal(clientConn1.readyState, clientConn1.CLOSED, "clientConn1 is closed");
		t.equal(hostSocket1.readyState, hostSocket1.CLOSED, "hostSocket1 is closed");

		clientConn2.onclose = () => closeQueue.push("clientConn2")
		await hostSocket2.close();
		[closeString, closeDelay] = await closeQueue.pull(4000);
		console.debug('Time before received close: ' + closeDelay);
		t.equal(closeString, "clientConn2", "Close wait for: clientConn2");
		t.equal(hostSocket2.readyState, hostSocket2.CLOSED, "hostSocket2 is closed")
		t.equal(clientConn2.readyState, clientConn2.CLOSED, "clientConn2 is closed");;
	
		let clientConn3 = await tr.connect((connUrl));
		[socket, socketDelay] = await newSocketQueue.pull(1000);
		console.debug('Time before received socket: ' + socketDelay);
		t.ok(socket != null, 'Got a socket');
		let hostSocket3 = asyncsocket.wrapWebsocket(socket)
		t.equal(clientConn3.readyState, clientConn3.OPEN, "clientConn3 is open");
		t.equal(hostSocket3.readyState, clientConn3.OPEN, "hostSocket3 is open");

		clientConn3.onclose = () => closeQueue.push("clientConn3");
		await ss.close();
		[closeString, closeDelay] = await closeQueue.pull(4000);
		console.debug('Time before received close: ' + closeDelay);
		t.equal(closeString, "clientConn3", "Close wait for: clientConn3");
		t.equal(ss.readyState, ss.CLOSED, "Spider Socket is closed");
		t.equal(hostSocket3.readyState, clientConn3.CLOSED, "hostSocket3 is close");
		t.equal(clientConn3.readyState, clientConn3.CLOSED, "clientConn3 is close");

		t.end();
	});
}

if (transports.length > 1) {
	test('Test spider WebTransport host, websocket client', async function (t) {
		let newSocketQueue = util.waitQueue();
		let ss = await spidersocket.createSpiderSocket(wtServerUri,
			(newSocket) => newSocketQueue.push(newSocket), { webTransport: await webTransportOptions(), fallback: false });
		let key = ss.getConnUrl().split('/').pop();
		let clientConn = asyncsocket.wrapWebsocket(await asyncsocket.setupWebsocket(testServerUri + '/' + key));
		let [socket, socketDelay] = await newSocketQueue.pull(1000);
		t.ok(socket != null, 'Got a socket');
		let hostSocket = asyncsocket.wrapWebsocket(socket);

		let testMessage1 = util.hex2ab("deadbeef");
		hostSocket.send(testMessage1);
		t.arrayEqual(await clientConn.receive(200), testMessage1, "Host to client");
		let testMessage2 = util.hex2ab("feedcafe");
		clientConn.send(testMessage2);
		t.arrayEqual(await hostSocket.receive(200), testMessage2, "Client to host");

		let closeQueue = util.waitQueue();
		clientConn.onclose = () => closeQueue.push("clientConn");
		await ss.close();
		let [closeString, closeDelay] = await closeQueue.pull(4000);
		t.equal(closeString, "clientConn", "Client closed with the host");
		t.end();
	});
}
