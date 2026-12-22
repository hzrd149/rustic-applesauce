// A single set of strokes for buttons, navigation and relay badges.
const paths = {
  key: "M20.5 9.5a6 6 0 0 1-7.7 5.75l-2.7 2.7H7.2v2.9H3v-4.1l5.8-5.8a6 6 0 1 1 11.7-1.45Z M16 8h.1",
  back: "M20 12H4m6-6-6 6 6 6",
  home: "M3 10 12 3l9 7v9a2 2 0 0 1-2 2h-4v-7H9v7H5a2 2 0 0 1-2-2Z",
  people: "M15 20v-1a5 5 0 0 0-5-5H7a5 5 0 0 0-5 5v1 M12.5 7.5a4 4 0 1 1-8 0 4 4 0 1 1 8 0 M16 4a3.8 3.8 0 0 1 0 7.2 M18 14a5 5 0 0 1 4 5v1",
  person: "M16.5 7.5a4.5 4.5 0 1 1-9 0 4.5 4.5 0 1 1 9 0 M4 21a8 7 0 0 1 16 0",
  moon: "M21.3 13.9A9.5 9.5 0 0 1 10.1 2.7a9.5 9.5 0 1 0 11.2 11.2Z",
  sun: "M16 12a4 4 0 1 1-8 0 4 4 0 1 1 8 0M12 2v2m0 16v2M2 12h2m16 0h2M5 5l1.5 1.5m11 11L19 19M5 19l1.5-1.5m11-11L19 5",
  bookmark: "M5 21V5c0-1.1.9-2 2-2h10c1.1 0 2 .9 2 2v16l-7-4.5Z",
  search: "M18 10.5A7.5 7.5 0 1 1 3 10.5a7.5 7.5 0 0 1 15 0Zm-2 5.3L21 21",
  settings: "M3 7h3m5 0h10M3 17h10m5 0h3 M11 7a2.5 2.5 0 1 1-5 0 2.5 2.5 0 1 1 5 0 M18 17a2.5 2.5 0 1 1-5 0 2.5 2.5 0 1 1 5 0",
  radio: "M13.5 12a1.5 1.5 0 1 1-3 0 1.5 1.5 0 1 1 3 0 M8 8a5.7 5.7 0 0 0 0 8m8-8a5.7 5.7 0 0 1 0 8M5 5a10 10 0 0 0 0 14M19 5a10 10 0 0 1 0 14",
  link: "m10 14 4-4 M8 10l-3.5 3.5a4.2 4.2 0 0 0 6 6L14 16 M10 8l3.5-3.5a4.2 4.2 0 1 1 6 6L16 14",
  copy: "M11 8h8a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2h-8a2 2 0 0 1-2-2v-9a2 2 0 0 1 2-2Z M5 16a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h8a2 2 0 0 1 2 2",
  info: "M22 12a10 10 0 1 1-20 0 10 10 0 1 1 20 0Z M12 11v5m0-9v.25",
  down: "m6 9 6 6 6-6", right: "m9 6 6 6-6 6", arrow: "M4 12h16m-6-6 6 6-6 6",
  up: "M12 20V4m-6 6 6-6 6 6", x: "M6 6l12 12M6 18 18 6",
  more: "M5 12v.01 M12 12v.01 M19 12v.01",
  play: "M6 4v16l13-8Z", pause: "M8 5v14m8-14v14",
  reply: "m10 5-7 6 7 6v-4c5 0 8 2 11 6-1-8-4-10-11-10Z",
  code: "m7 7-5 5 5 5m10-10 5 5-5 5M14 4l-4 16",
  tree: "m12 2-6 8h3l-5 7h16l-5-7h3Z M12 17v4",
  sail: "M12 3v12H4Z M15.5 8v7H20ZM3 18q3.5 4 9 2 6 2 9-2",
  summit: "M2 19 10.5 4 19 19Z M7 11l3.5 2 3.5-2M15 12l2-3 5 10h-3",
  leaf: "M5 17C1 6 14 7 20 3c1 12-4 19-13 16M3 21l11-10",
  dawn: "M3 16h18 M6 20h12M7 16a5 5 0 0 1 10 0M12 3v3M4 7l2 2m12 0 2-2",
};

export function icon(name) {
  const ns = "http://www.w3.org/2000/svg";
  const svg = document.createElementNS(ns, "svg");
  svg.setAttribute("class", "glyph " + name);
  svg.setAttribute("aria-hidden", "true");
  svg.setAttribute("viewBox", "0 0 24 24");
  const path = document.createElementNS(ns, "path");
  path.setAttribute("d", paths[name]);
  svg.append(path);
  return svg;
}
