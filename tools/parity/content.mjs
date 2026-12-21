import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { revision } from "./inventory/pin.mjs";

export async function contentTraces(runtime) {
  const require = createRequire(join(runtime, "package.json"));
  const load = name => import(pathToFileURL(require.resolve(name)).href);
  const content = await load("applesauce-content");
  const { Text, Markdown, Helpers, Nast } = content;
  const { Tokens } = await load("applesauce-core/helpers/regexp");
  const { remark } = await load("remark");
  const nip19 = createRequire(
    join(runtime, "node_modules/applesauce-core/package.json"),
  )("nostr-tools/nip19");

  // Take a copy before upstream's optional plugin imports register themselves.
  const defaults = [...Text.textNoteTransformers];
  const { cashuTokens } = await load("applesauce-content/text/cashu");
  const { lightningInvoices } = await load("applesauce-content/text/lightning");
  const { remarkCashuTokens } = await load("applesauce-content/markdown/cashu");
  const md = remark().use(Markdown.remarkBlossomURIs).use(Markdown.remarkNostrMentions).use(remarkCashuTokens);
  const sha = "a".repeat(64);
  const pubkey = "3bf0c63fcb93463407af97a5e5ee64fa883d107ef9e558472c4eb9aaaefa459d";
  const npub = nip19.npubEncode(pubkey);
  const relays = ["wss://relay.example", "wss://example.org/"];
  const uri = "blossom:" + sha + ".webp?xs=1.example&as=" + pubkey + "&xs=2.example&sz=123";
  const invoice = "lnbc100n1p5pjxjk9qypqqqdqqxqrrsssp54ttukd5xxy2nmdzf864yjereuf9v3pyzl66hpqgxa0e8fvlzf6aspp5z6twjtwde82ec7wfcqw2m63v48r6fyw78753wxh7zjlvuru7tapsp6c9lq6m4d55u9jkxuqpepdknnzznfu05wl73swyn52z3pnkzyxrlkqf3t5jkw2hq7ukasuh5wgazvfwkkzrf0aqk4k0zluzu4rx8wqq8sut0l";
  const token = "cashuA" + Buffer.from(JSON.stringify({
    token: [{ mint: "https://mint.example", proofs: [
      { id: "009a1f293253e41e", amount: 8, C: "03" + "f".repeat(64), secret: "test-only" },
    ] }], unit: "sat",
  })).toString("base64url");
  const inputs = [
    "", "#Nostr🚀 #日本、#大阪 #Україна #नमस्ते", "word#no [foo](#bar) #foo-bar #yes!",
    "\nhttps://EXAMPLE.com:443/a//b\n\nhttps://localhost:9000/image.png #ok",
    "https://127.0.0.1/a.jpeg http://localhost/b.jpg\nhttps://img.example/?filename=file.PNG",
    "https://e.test/a.jpg\ufeffhttps://e.test/b.jpg\u0085https://e.test/c.jpg",
    "https://e.test/a.jpg " + npub + " https://e.test/b.jpg",
    "https://e.test/a.jpg " + uri + " https://e.test/b.jpg",
    "https://e.test/a.jpg https://e.test/b.jpg https://e.test/c.jpg and https://e.test/d.jpg https://e.test/e.jpg",
    "nostr:" + npub + " https://example.com/" + npub,
    [nip19.noteEncode(sha), nip19.nprofileEncode({ pubkey, relays }),
     nip19.neventEncode({ id: sha, author: pubkey, relays, kind: 1 }),
     nip19.naddrEncode({ kind: 30023, identifier: "title", pubkey, relays })].join("\n"),
    [nip19.nprofileEncode({ pubkey }), nip19.neventEncode({ id: sha }),
     nip19.naddrEncode({ kind: 30023, identifier: "note", pubkey })].join(" "),
    "#first\u0085 #second\ufeff #third", uri + "\u0085suffix",
    "Hi " + uri + " after", "npub1" + "q".repeat(58), "https://a.example:99999/file",
    { kind: 1, created_at: 1700000000, content: "Hello :WAVE: #Nostr!\nhttps://example.com/cat.png",
      tags: [["emoji", "wave", "https://example.com/wave.gif"], ["t", "nostr"],
        ["imeta", "url https://EXAMPLE.com:443/cat.png", "dim 256x256", "m image/png"]] },
  ];

  // Each digest covers 250 complete input/token/NAST records. Seeds and pools
  // are kept beside them so Rust can regenerate every sample without Node.
  function samples() {
    const marks = [
      " ", "\t", "\n", "\r\n", "\ufeff", "\u0085", ":", ";", "。", "！", "。", "🚀", "🎉", "#", "💡",
      "&", "$", ",", "*", "/", "\\", "...", ".", "_", "-", "—", "?", "!", "#tag", "世界", "](", "[",
      "(", "3", "a", "A", "ñ", "👩‍👩‍👦", "💡", "🇫🇷", "¿", "’", "“", "”", "ぁ", " ", " ", "\n", "  ", " (",
    ];
    const words = [
      "#Nostr", "#Привіт", "#नमस्ते", "#café", "#🎨", "#こんにちは", "#世界", "#नमस्ते", "#Διασύνδεση",
      "#Á", "###", "🍎", "123", "wss://foo.bar/#test", "ftp://server.org/dir#tag",
      "https://localhost:9000/#hash", "https://example.com/image.jpg", "http://example.org/1.png",
      "https://site.test/?a=2,b=3", "https://example.com/abc#foo", "https://example.com:123456/path",
      "https://example.net:443//site", "http://127.0.0.1:8080/path", "https://test.site/été",
      "https://site.test/中文", "#123", "tag", "test", "https://abc.co/", "https://abc.com?filename=test.bmp",
      "nostr:" + nip19.npubEncode("aa".repeat(32)), nip19.noteEncode("bb".repeat(32)),
      nip19.nprofileEncode({ pubkey: "cc".repeat(32) }),
      nip19.naddrEncode({identifier: "foo", kind: 30023, pubkey: "dd".repeat(32)}),
      nip19.neventEncode({ id: "ee".repeat(32) }), "blossom:" + "f".repeat(64) + ".png?xs=cdn.example",
      "blossom:" + sha + ".pdf", ":smile:", ":cat:", ":smile::cat:", ":a-b:", "cashuB" + "A".repeat(105),
      "lnbc1234abc",
    ];
    const event = { kind: 1, created_at: 1700000000, content: "",
      tags: [["t", "nostr"], ["emoji", "smile", "https://cdn.site/smile.png"]] };
    const sortedKeys = (_, value) => value && typeof value === "object" && !Array.isArray(value)
      ? Object.fromEntries(Object.keys(value).sort().map(key => [key, value[key]])) : value;
    const batchSize = 250;
    let state = 931;
    const draw = pool => {
      state = (state * 16807) % 2147483647;
      return pool[state % pool.length];
    };
    const batches = Array.from({ length: 48 }, () => {
      const seed = state;
      const hash = createHash("sha256");
      for (let i = 0; i < batchSize; i++) {
        const input = Array.from({length: i % 5 + 1}, () => draw(marks) + draw(words) + draw(marks)).join(draw(marks));
        const captures = {};
        for (const [key, re] of Object.entries(Tokens)) {
          const values = Array.from(input.matchAll(re), match => match[0]);
          if (values.length) captures[key] = values;
        }
        const { children } = Text.getParsedContent({ ...event, content: input }, undefined, defaults, null);
        hash.update(JSON.stringify([input, captures, children], sortedKeys) + "\n");
      }
      return { seed, sha256: hash.digest("hex") };
    });
    return { marks, words, event, batchSize, batches };
  }

  return {
    revision,
    exports: Object.fromEntries(Object.keys(content).sort().map(key => [key, Object.keys(content[key]).sort()])),
    notes: inputs.map(input => ({ input, output: Text.getParsedContent(input, undefined, defaults, null) })),
    optional: [token, "lightning:" + invoice, "cashuAinvalid lnbcno"].map(input => ({
      input, output: Text.getParsedContent(input, undefined, [cashuTokens, lightningInvoices], null),
    })),
    extended: ["#tip cashu:" + token + " lightning:" + invoice].map(input => ({
      input, output: Text.getParsedContent(input),
    })),
    markdown: [uri, "**nostr:" + npub + "**", "Hi " + token, "plain text", "💡 #hello", "é日 💡 hi\n\n# Добрый день 世界"].map(input => ({
      input, output: md.runSync(md.parse(input)),
    })),
    truncate: [["hello #Nostr more", 7], ["abcde\nmore", 3], ["x💜yz", 3], [npub, 9]].map(([input, limit]) => ({
      input, limit, output: Nast.truncateContent(Text.getParsedContent(input, undefined, defaults), limit),
    })),
    media: ["https://EXAMPLE.com:443/a//" + sha + ".jpg https://img.example/path?hash=" + sha].map(input => ({
      input, output: Helpers.getMediaAttachmentURLsFromContent(input),
    })),
    samples: samples(),
  };
}
