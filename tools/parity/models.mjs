import { createRequire } from "node:module";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { revision } from "./inventory/pin.mjs";

export async function modelTraces(runtime) {
  const local = createRequire(join(runtime, "package.json"));
  const core = await import(pathToFileURL(local.resolve("applesauce-core")));
  const common = await import(pathToFileURL(local.resolve("applesauce-common")));
  const { EventStore, Models, Helpers } = core;
  const store = new EventStore({ verifyEvent: () => true });
  Helpers.setHiddenTagsEncryptionMethod(3, "nip04");
  const a = "1".repeat(64), b = "2".repeat(64), c = "3".repeat(64);
  // The tag update path checks the wire shape. Use placeholder signatures only
  // in this in-memory store, where model tests explicitly disable verification.
  const create = (pubkey, kind, created_at, content, tags = []) => {
    const input = { pubkey, kind, created_at, content, tags };
    return { ...input, id: Helpers.getEventHash(input), sig: "0".repeat(128) };
  };
  const notes = [
    create(a, 1, 2, "first"),
    create(b, 1, 1, "late"),
    create(c, 1, 2, "equal time"),
  ];
  const profiles = [
    create(a, 0, 3, '{"name":"Ada","website":"ada.example.com"}'),
    create(a, 0, 4, "bad profile"),
    create(a, 0, 5, '{"name":"Jo"}'),
  ];
  const contacts = create(a, 3, 6, "ciphertext", [["p", b]]);
  const relayList = create(b, 10002, 7, "", [
    ["r", "wss://read.example.com/", "read"],
    ["r", "wss://blocked.example.com/", "write"],
    ["r", "wss://both.example.com/"],
  ]);
  const hidden = [["p", c]];
  const steps = [notes[1], notes[2], notes[2], ...profiles, contacts, relayList];
  const inputs = { initial: notes[0], steps, hidden };
  const results = {};
  const observer = (name, source, select = (value) => value) => {
    const values = results[name] = [];
    return source.subscribe((value) => values.push(select(value)));
  };
  const people = (pointers) => pointers?.map(({ pubkey, relays }) => [pubkey, relays ?? []]);
  const id = (event) => event?.id;
  store.add(notes[0]);
  const subscriptions = [
    observer("EventModel", store.event(notes[1].id), id),
    observer("FiltersModel", store.filters({ kinds: [1] }), id),
    observer("FiltersModel:live", store.filters({ kinds: [1] }, true), id),
    observer("ReplaceableModel", store.replaceable(0, a), id),
    observer("TimelineModel", store.timeline({ kinds: [0, 1] }, { batchWindow: false }), (events) => events.map(id)),
    observer("ProfileModel", store.profile(a)),
    observer("ContactsModel", store.contacts(a), people),
    observer("PublicContactsModel", store.model(Models.PublicContactsModel, a), people),
    observer("HiddenContactsModel", store.model(Models.HiddenContactsModel, a), (v) => v === null ? "locked" : people(v)),
    observer("EncryptedContentModel", store.model(Models.EncryptedContentModel, contacts.id)),
    observer("MailboxesModel", store.mailboxes(b)),
    observer("OutboxModel", store.model(Models.OutboxModel, a, {
      maxConnections: 2, blacklist: ["wss://blocked.example.com/"],
    }), people),
  ];
  for (const event of steps) store.add(event);
  const cached = store.getEvent(contacts.id);
  Helpers.setHiddenTagsCache(cached, hidden);
  Helpers.lockHiddenTags(cached);
  store.remove(notes[1].id);
  store.remove(profiles[2].id);
  for (const sub of subscriptions) sub.unsubscribe();
  store.dispose();

  const history = new EventStore({ verifyEvent: () => true, keepOldVersions: true });
  const pointerEvents = [
    notes[0], ...profiles,
    create(a, 30001, 6, "first", [["d", "first"]]),
    create(a, 30001, 7, "second", [["d", "second"]]),
    create(b, 30001, 8, "other author", [["d", "first"]]),
    create(a, 30001, 9, "no identifier"),
    create(a, 0, 1, "late"),
  ];
  const add = (add) => ({ add });
  const remove = (remove) => ({ remove });
  const pointerChanges = [
    add(0), add(1), remove(0), add(0), remove(0), add(0),
    add(2), remove(2), add(8), add(3), remove(8), remove(3),
    add(4), add(5), add(6), remove(5), add(7), remove(7), remove(4),
  ];
  const pointerResults = {};
  const routes = {
    id: history.event(notes[0].id),
    profile: history.replaceable(0, a),
    any: history.replaceable(30001, a),
    empty: history.replaceable(30001, a, ""),
    first: history.replaceable(30001, a, "first"),
    second: history.replaceable(30001, a, "second"),
  };
  const observers = Object.entries(routes).map(([name, route]) => {
    const values = pointerResults[name] = [];
    return route.subscribe((event) => values.push(id(event)));
  });
  for (const change of pointerChanges) {
    if ("add" in change) history.add(pointerEvents[change.add]);
    else history.remove(pointerEvents[change.remove].id);
  }
  for (const sub of observers) sub.unsubscribe();
  history.dispose();
  return {
    revision,
    core_exports: Object.keys(core).sort(),
    common_exports: Object.keys(common).sort(),
    models: Object.keys(Models).sort(),
    inputs,
    results,
    pointers: { events: pointerEvents, changes: pointerChanges, results: pointerResults },
  };
}
