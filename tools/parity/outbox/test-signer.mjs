// Stand in for a phone and its relays, keeping Sigport's actual NIP-46 client,
// encryption, signatures and the HTTP proof verifier in the test path.
import assert from "node:assert/strict";
import { finalizeEvent, getPublicKey, nip44, verifyEvent } from "nostr-tools";
import jsQR from "jsqr";

const user = new Uint8Array(32).fill(1); // The loopback fixture's owner.
const transport = new Uint8Array(32).fill(81);
const remote = getPublicKey(transport);
const permissions = "get_public_key,sign_event:27235";

export async function scan(page) {
  const { pixels, width } = await page.locator("canvas").evaluate(canvas => {
    const copy = document.createElement("canvas");
    copy.width = copy.height = canvas.width * 4;
    const context = copy.getContext("2d");
    context.imageSmoothingEnabled = false;
    context.fillStyle = "white";
    context.fillRect(0, 0, copy.width, copy.height);
    context.drawImage(canvas, 0, 0, copy.width, copy.height);
    return { pixels: [...context.getImageData(0, 0, copy.width, copy.height).data], width: copy.width };
  });
  const result = jsQR(Uint8ClampedArray.from(pixels), width, width);
  assert.ok(result, "The pairing QR code must be readable");
  return result.data;
}

export class TestSigner {
  bunker = "bunker://" + remote + "?relay=wss://signer.example&secret=test";
  calls = [];
  subscriptions = new Map();
  handled = new Set();

  pair(uri) {
    const url = new URL(uri);
    assert.equal(url.protocol, "nostrconnect:");
    assert.equal(url.searchParams.get("perms"), permissions);
    assert.ok(url.searchParams.get("secret"));
    this.reply(url.hostname, { id: "pair", result: url.searchParams.get("secret") });
  }

  reply(client, response) {
    const secret = nip44.v2.utils.getConversationKey(transport, client);
    const event = finalizeEvent({
      kind: 24133,
      created_at: Math.floor(Date.now() / 1000),
      tags: [["p", client]],
      content: nip44.v2.encrypt(JSON.stringify(response), secret),
    }, transport);
    for (const [socket, { sub, key }] of this.subscriptions) {
      if (key === client) socket.send(JSON.stringify(["EVENT", sub, event]));
    }
  }

  accept(socket) {
    socket.onClose(() => this.subscriptions.delete(socket));
    socket.onMessage(message => {
      const [type, arg, filter] = JSON.parse(message);
      if (type === "CLOSE") return this.subscriptions.delete(socket);
      if (type === "REQ") {
        assert.deepEqual(filter.kinds, [24133]);
        this.subscriptions.set(socket, { sub: arg, key: filter["#p"][0] });
        return socket.send(JSON.stringify(["EOSE", arg]));
      }
      assert.equal(type, "EVENT");
      assert.equal(arg.kind, 24133);
      assert.deepEqual(arg.tags, [["p", remote]]);
      assert.ok(verifyEvent(arg));
      socket.send(JSON.stringify(["OK", arg.id, true, ""]));
      if (this.handled.has(arg.id)) return;
      this.handled.add(arg.id);
      const secret = nip44.v2.utils.getConversationKey(transport, arg.pubkey);
      const { id, method, params } = JSON.parse(nip44.v2.decrypt(arg.content, secret));
      this.calls.push(method);
      const respond = result => this.reply(arg.pubkey, { id, result });
      switch (method) {
        case "connect":
          assert.deepEqual(params, [remote, "test", permissions]);
          return respond("ack");
        case "get_public_key": return respond(getPublicKey(user));
        case "sign_event": {
          const template = JSON.parse(params[0]);
          assert.equal(template.kind, 27235);
          assert.equal(template.content, "");
          assert.equal(template.tags.length, 3);
          if (this.waitForApproval) return this.waitForApproval.resolve();
          if (this.reject) return this.reply(arg.pubkey, { id, error: "Denied" });
          const event = finalizeEvent(template, this.mismatch ? transport : user);
          return respond(JSON.stringify(event));
        }
        default: assert.fail("Unrequested NIP-46 operation " + method);
      }
    });
  }
}
