// Injected only by --check, with an isolated data store and loopback relays.
window.addEventListener("DOMContentLoaded", async () => {
  const find = selector => document.querySelector(selector);
  const wait = async selector => {
    while (!find(selector)) await new Promise(resolve => setTimeout(resolve, 50));
    return find(selector);
  };

  if (find("#npub")) {
    if (sessionStorage.getItem("logout")) {
      document.title = "Outbox check passed";
      return;
    }
    find("#npub").value = "$NPUB";
    find("#readonly").requestSubmit();
    return;
  }

  await wait("article .sources button");
  find("[data-action=save]").click();
  find("[data-page=saved]").click();
  await wait("body[data-page=saved] article [aria-pressed=true]");
  find("#live").click();
  await wait("#live[aria-label^=Paused]");
  find("#live").click();
  await wait("#live.running");
  find("#account").click();
  sessionStorage.setItem("logout", "true");
  find("[data-action=logout]").click();
});
