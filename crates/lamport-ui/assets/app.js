// The Lamport web UI. Plain DOM, no dependencies: every value from the server is set as
// text, never as markup.
(() => {
  "use strict";

  const view = document.getElementById("view");
  const contextSelect = document.getElementById("context");
  const state = { contexts: [], context: localStorage.getItem("lamport.context") || "", timer: null };

  const ICONS = {
    events: "M4 6h16M4 12h16M4 18h10",
    aggregates: "M12 3v18M12 7h6M12 12h8M12 17h5M6 7a1 1 0 1 0 0 .01M6 12a1 1 0 1 0 0 .01M6 17a1 1 0 1 0 0 .01",
    streams: "M3 7c4 0 4 4 8 4s4-4 8-4M3 13c4 0 4 4 8 4s4-4 8-4",
    processors: "M4 7h9M17 7h3M4 17h3M11 17h9M15 5v4M9 15v4",
    requests: "M4 8h13M13 4l4 4-4 4M20 16H7M11 12l-4 4 4 4",
    contexts: "M4 5h7v6H4zM13 5h7v6h-7zM4 13h7v6H4zM13 13h7v6h-7z",
    cluster: "M12 4a2 2 0 1 0 0 .01M5 18a2 2 0 1 0 0 .01M19 18a2 2 0 1 0 0 .01M12 6v5M12 11l-6 5M12 11l6 5",
  };

  const PAGES = [
    ["events", "Events"],
    ["aggregates", "Aggregates"],
    ["streams", "Streams"],
    ["processors", "Processors"],
    ["requests", "Commands & queries"],
    ["contexts", "Contexts"],
    ["cluster", "Cluster"],
  ];

  // Builds an element. `attributes` may hold `class`, `text`, event handlers as `on*`,
  // and any other attribute; children are nodes or strings.
  function h(tag, attributes, ...children) {
    const element = document.createElement(tag);
    for (const [name, value] of Object.entries(attributes || {})) {
      if (value === null || value === undefined || value === false) continue;
      if (name === "class") element.className = value;
      else if (name === "text") element.textContent = value;
      else if (name.startsWith("on")) element.addEventListener(name.slice(2), value);
      else element.setAttribute(name, value === true ? "" : value);
    }
    for (const child of children.flat(Infinity)) {
      if (child === null || child === undefined || child === false) continue;
      element.append(child.nodeType ? child : document.createTextNode(String(child)));
    }
    return element;
  }

  function icon(name) {
    const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    svg.setAttribute("viewBox", "0 0 24 24");
    svg.setAttribute("width", "18");
    svg.setAttribute("height", "18");
    svg.setAttribute("aria-hidden", "true");
    const path = document.createElementNS("http://www.w3.org/2000/svg", "path");
    path.setAttribute("d", ICONS[name]);
    path.setAttribute("fill", "none");
    path.setAttribute("stroke", "currentColor");
    path.setAttribute("stroke-width", "1.8");
    path.setAttribute("stroke-linecap", "round");
    path.setAttribute("stroke-linejoin", "round");
    svg.append(path);
    return svg;
  }

  // Takes the token the server's sign-in hands over in a cookie, once, and keeps it for this
  // browser tab only.
  (() => {
    const prefix = "lamport_token=";
    const cookie = document.cookie.split("; ").find((entry) => entry.startsWith(prefix));
    if (!cookie) return;
    sessionStorage.setItem("lamport.token", decodeURIComponent(cookie.slice(prefix.length)));
    sessionStorage.setItem("lamport.signedIn", String(Date.now()));
    document.cookie = `${prefix}; Max-Age=0; Path=/`;
  })();

  // Whether users sign in with an identity provider, as the server says once.
  let signOn = null;
  function singleSignOn() {
    if (!signOn) {
      signOn = fetch("/auth/config")
        .then((response) => (response.ok ? response.json() : {}))
        .then((config) => Boolean(config.sso))
        .catch(() => false);
    }
    return signOn;
  }

  // Whether a token has expired, as far as can be told from it: a JSON Web Token says when
  // it expires; any other token is taken to have expired once the server refuses it.
  function expired(token) {
    try {
      const claims = JSON.parse(atob(token.split(".")[1].replace(/-/g, "+").replace(/_/g, "/")));
      return typeof claims.exp !== "number" || claims.exp * 1000 <= Date.now();
    } catch {
      return true;
    }
  }

  // Calls the API. If the server refuses the call and users sign in with an identity
  // provider, the user signs in again when the token has expired; one that has not expired
  // does not allow the call. Otherwise the user is asked for a token once and the call is
  // repeated; the token is kept for this browser tab only.
  async function api(path, options) {
    const send = () => {
      const token = sessionStorage.getItem("lamport.token");
      const headers = { ...((options || {}).headers || {}) };
      if (token) headers.authorization = `Bearer ${token}`;
      return fetch(`/api/v1${path}`, { ...(options || {}), headers });
    };
    let response = await send();
    if (response.status === 403 && (await singleSignOn())) {
      const token = sessionStorage.getItem("lamport.token");
      const justSignedIn = Date.now() - Number(sessionStorage.getItem("lamport.signedIn") || 0) < 30000;
      if (!token || (expired(token) && !justSignedIn)) {
        sessionStorage.removeItem("lamport.token");
        window.location.assign("/auth/sso");
        return new Promise(() => {});
      }
      throw new Error("You are signed in, but your roles do not allow this.");
    }
    if (response.status === 403) {
      const token = await askForToken();
      if (token) {
        sessionStorage.setItem("lamport.token", token);
        response = await send();
      }
    }
    if (response.status === 403) {
      sessionStorage.removeItem("lamport.token");
      throw new Error("The server did not accept the token.");
    }
    if (response.status === 204 || response.status === 201) return null;
    const body = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(body.message || `The server answered ${response.status}`);
    return body;
  }

  // Asks for a token once, however many calls are waiting for it.
  let tokenRequest = null;
  function askForToken() {
    if (!tokenRequest) {
      tokenRequest = Promise.resolve(window.prompt("This server requires a token.")).finally(() => setTimeout(() => (tokenRequest = null), 0));
    }
    return tokenRequest;
  }

  function post(path, body) {
    return api(path, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
  }

  let toastTimer = null;
  function toast(message, bad) {
    const element = document.getElementById("toast");
    element.textContent = message;
    element.className = bad ? "show bad" : "show";
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => (element.className = ""), 4000);
  }

  const number = new Intl.NumberFormat();
  const fmt = (value) => number.format(value);

  function time(millis) {
    if (!millis || millis <= 0) return "";
    return new Date(millis).toISOString().replace("T", " ").replace("Z", " UTC");
  }

  // Pretty-prints text that is JSON, and returns anything else unchanged.
  function pretty(text) {
    if (typeof text !== "string") return JSON.stringify(text, null, 2);
    try {
      return JSON.stringify(JSON.parse(text), null, 2);
    } catch {
      return text;
    }
  }

  function pill(text, tone) {
    return h("span", { class: `pill ${tone || ""}` }, text);
  }

  function empty(title, hint) {
    return h("div", { class: "empty" }, h("strong", { text: title }), hint);
  }

  function pageHead(title, subtitle, ...actions) {
    return h("div", { class: "page-head" }, h("div", null, h("h1", { text: title }), h("p", { class: "subtitle", text: subtitle })), actions);
  }

  function facts(pairs) {
    return h("dl", { class: "facts" }, pairs.filter(([, value]) => value !== "" && value !== undefined && value !== null).map(([name, value]) => [h("dt", { text: name }), h("dd", { class: "mono" }, value)]));
  }

  function currentContext() {
    return state.contexts.find((context) => context.name === state.context);
  }

  function contextPath() {
    return `/contexts/${encodeURIComponent(state.context)}`;
  }

  // Makes `row` toggle a detail row built by `build` when clicked or activated by keyboard.
  function expandable(row, columns, build) {
    row.classList.add("row");
    row.tabIndex = 0;
    row.setAttribute("aria-expanded", "false");
    const toggle = () => {
      const open = row.getAttribute("aria-expanded") === "true";
      if (open) row.nextSibling.remove();
      else row.after(h("tr", { class: "detail" }, h("td", { colspan: columns }, build())));
      row.setAttribute("aria-expanded", String(!open));
    };
    row.addEventListener("click", (event) => {
      if (!event.target.closest("a, button")) toggle();
    });
    row.addEventListener("keydown", (event) => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        toggle();
      }
    });
    return row;
  }

  function eventDetail(event) {
    return h(
      "div",
      { class: "detail-grid" },
      h(
        "div",
        null,
        h("h3", { text: "Event" }),
        facts([
          ["Token", event.token],
          ["Identifier", event.eventIdentifier],
          ["Aggregate", event.aggregateIdentifier],
          ["Sequence", event.aggregateIdentifier ? event.aggregateSequenceNumber : ""],
          ["Aggregate type", event.aggregateType],
          ["Payload type", event.payloadType],
          ["Revision", event.payloadRevision],
          ["Timestamp", time(event.timestamp)],
        ]),
        h("h3", { text: "Metadata", style: "margin-top:14px" }),
        h("pre", { class: "code", text: pretty(event.metaData) }),
      ),
      h("div", null, h("h3", { text: "Payload" }), h("pre", { class: "code", text: pretty(event.payload) || "(empty)" })),
    );
  }

  function taggedDetail(event) {
    return h(
      "div",
      { class: "detail-grid" },
      h(
        "div",
        null,
        h("h3", { text: "Event" }),
        facts([
          ["Sequence", event.sequence],
          ["Identifier", event.identifier],
          ["Name", event.name],
          ["Version", event.version],
          ["Timestamp", time(event.timestamp)],
        ]),
        h("h3", { text: "Tags", style: "margin-top:14px" }),
        event.tags.length ? h("div", { class: "segments" }, event.tags.map((tag) => pill(`${tag.key} = ${tag.value}`, "indigo"))) : h("span", { class: "muted", text: "No tags" }),
        h("h3", { text: "Metadata", style: "margin-top:14px" }),
        h("pre", { class: "code", text: pretty(event.metaData) }),
      ),
      h("div", null, h("h3", { text: "Payload" }), h("pre", { class: "code", text: pretty(event.payload) || "(empty)" })),
    );
  }

  // ---- Events -----------------------------------------------------------------------

  function eventsPage() {
    const context = currentContext();
    if (!context) return noContext();
    const query = h("input", { type: "text", class: "mono grow", placeholder: 'Filter, for example  aggregateType = "Order" and token > 100', "aria-label": "Filter", value: sessionStorage.getItem("lamport.query") || "" });
    const snapshots = h("input", { type: "checkbox" });
    const live = h("input", { type: "checkbox" });
    const problem = h("div");
    const body = h("tbody");
    const footer = h("div", { class: "footer-row" });
    const columns = context.dcb ? ["Sequence", "Name", "Tags", "Identifier", "Timestamp"] : ["Token", "Payload type", "Aggregate", "Seq", "Identifier", "Timestamp"];
    let next = null;

    function row(event) {
      if (context.dcb) {
        const tags = event.tags.slice(0, 3).map((tag) => pill(`${tag.key}=${tag.value}`, "indigo"));
        const cells = [
          h("td", { class: "num mono", text: fmt(event.sequence) }),
          h("td", null, pill(event.name || "(unnamed)", "blue")),
          h("td", null, h("div", { class: "segments" }, tags, event.tags.length > 3 && pill(`+${event.tags.length - 3}`))),
          h("td", { class: "mono truncate", text: event.identifier }),
          h("td", { class: "mono muted", text: time(event.timestamp) }),
        ];
        return expandable(h("tr", null, cells), columns.length, () => taggedDetail(event));
      }
      const aggregate = event.aggregateIdentifier ? h("a", { class: "link mono", href: `#/aggregates/${encodeURIComponent(event.aggregateIdentifier)}`, text: event.aggregateIdentifier }) : h("span", { class: "muted", text: "–" });
      const cells = [
        h("td", { class: "num mono", text: fmt(event.token) }),
        h("td", null, pill(event.payloadType || "(untyped)", event.payloadType === "empty" ? "amber" : "blue")),
        h("td", { class: "truncate" }, aggregate),
        h("td", { class: "num mono", text: event.aggregateIdentifier ? event.aggregateSequenceNumber : "" }),
        h("td", { class: "mono truncate", text: event.eventIdentifier }),
        h("td", { class: "mono muted", text: time(event.timestamp) }),
      ];
      return expandable(h("tr", null, cells), columns.length, () => eventDetail(event));
    }

    async function load(more) {
      problem.replaceChildren();
      const parameters = new URLSearchParams({ limit: "50" });
      if (query.value.trim()) parameters.set("query", query.value.trim());
      if (snapshots.checked) parameters.set("snapshots", "true");
      if (more && next !== null) parameters.set("before", String(next));
      try {
        const page = await api(`${contextPath()}/events?${parameters}`);
        if (!more) body.replaceChildren();
        body.append(...page.rows.map(row));
        next = page.next;
        if (!body.children.length) {
          body.append(h("tr", null, h("td", { colspan: columns.length }, empty("No events", query.value.trim() ? "Nothing matches this filter." : "Nothing has been appended to this context yet."))));
        }
        const shown = body.querySelectorAll("tr.row").length;
        footer.replaceChildren(h("span", { class: "grow", text: `${fmt(shown)} shown, newest first` }));
        if (next !== null) footer.append(h("button", { class: "button small", type: "button", text: "Load older", onclick: () => load(true) }));
      } catch (error) {
        problem.replaceChildren(h("div", { class: "error-box", text: error.message }));
      }
    }

    const run = () => {
      sessionStorage.setItem("lamport.query", query.value);
      load(false);
    };
    query.addEventListener("keydown", (event) => event.key === "Enter" && run());
    snapshots.addEventListener("change", run);
    live.addEventListener("change", () => {
      clearInterval(state.timer);
      if (live.checked) state.timer = setInterval(() => document.querySelector("tr[aria-expanded='true']") || load(false), 2000);
    });

    const toolbar = context.dcb
      ? h("div", { class: "toolbar" }, h("span", { class: "muted grow", text: "Tagged events of a DCB context, newest first." }), h("label", { class: "check" }, live, "Live"), h("button", { class: "button", type: "button", text: "Refresh", onclick: run }))
      : h("div", { class: "toolbar" }, query, h("label", { class: "check" }, snapshots, "Snapshots"), h("label", { class: "check" }, live, "Live"), h("button", { class: "button primary", type: "button", text: "Search", onclick: run }));

    load(false);
    return [
      pageHead("Events", `${fmt(context.events)} events in ${context.name}`),
      toolbar,
      problem,
      h("div", { class: "card" }, h("table", null, h("thead", null, h("tr", null, columns.map((column) => h("th", { class: ["Token", "Sequence", "Seq"].includes(column) ? "num" : "", text: column })))), body), footer),
    ];
  }

  // ---- Aggregates -------------------------------------------------------------------

  function aggregatesPage(identifier) {
    const context = currentContext();
    if (!context) return noContext();
    if (context.dcb) {
      return [pageHead("Aggregates", context.name), h("div", { class: "card" }, empty("This is a DCB context", "Its events are grouped by tags instead of aggregates. Browse them under Events."))];
    }
    const input = h("input", { type: "text", class: "mono grow", placeholder: "Aggregate identifier", "aria-label": "Aggregate identifier", value: identifier || "" });
    const result = h("div");
    const open = () => input.value.trim() && (location.hash = `#/aggregates/${encodeURIComponent(input.value.trim())}`);
    input.addEventListener("keydown", (event) => event.key === "Enter" && open());

    async function load() {
      if (!identifier) {
        result.replaceChildren(h("div", { class: "card" }, empty("Look up an aggregate", "Enter its identifier to see its event history.")));
        return;
      }
      try {
        const history = await api(`${contextPath()}/aggregates/${encodeURIComponent(identifier)}`);
        if (!history.events.length && !history.snapshots.length) {
          result.replaceChildren(h("div", { class: "card" }, empty("No such aggregate", `No events are stored for ${identifier} in ${context.name}.`)));
          return;
        }
        const first = history.events[0];
        const last = history.events[history.events.length - 1];
        const entry = (event, snapshot) => {
          const detail = h("div", { hidden: true }, eventDetail(event));
          const item = h(
            "div",
            { class: "entry", tabindex: "0", onclick: () => (detail.hidden = !detail.hidden), onkeydown: (key) => key.key === "Enter" && (detail.hidden = !detail.hidden) },
            h("div", { class: "entry-head" }, h("span", { class: "grow truncate", text: event.payloadType || "(untyped)" }), snapshot && pill("Snapshot", "amber"), h("span", { class: "mono muted", text: time(event.timestamp) })),
            detail,
          );
          return h("li", { class: snapshot ? "snapshot" : "" }, h("span", { class: "seq", text: event.aggregateSequenceNumber }), item);
        };
        const snapshotsAt = new Map(history.snapshots.map((snapshot) => [snapshot.aggregateSequenceNumber, snapshot]));
        const entries = [];
        for (const event of history.events) {
          entries.push(entry(event, false));
          if (snapshotsAt.has(event.aggregateSequenceNumber)) entries.push(entry(snapshotsAt.get(event.aggregateSequenceNumber), true));
        }
        result.replaceChildren(
          h(
            "div",
            { class: "stats" },
            h("div", { class: "stat" }, h("div", { class: "label", text: "Type" }), h("div", { class: "value", style: "font-size:18px", text: (first && first.aggregateType) || "–" })),
            h("div", { class: "stat" }, h("div", { class: "label", text: "Events" }), h("div", { class: "value", text: fmt(history.events.length) })),
            h("div", { class: "stat" }, h("div", { class: "label", text: "Snapshots" }), h("div", { class: "value", text: fmt(history.snapshots.length) })),
            h("div", { class: "stat" }, h("div", { class: "label", text: "Last event" }), h("div", { class: "value", style: "font-size:14px;font-family:var(--mono)", text: last ? time(last.timestamp) : "–" })),
          ),
          h("div", { class: "card" }, h("div", { class: "card-head" }, h("h2", { text: "Event history" }), h("span", { class: "mono muted", text: identifier })), h("ol", { class: "timeline" }, entries)),
        );
      } catch (error) {
        result.replaceChildren(h("div", { class: "error-box", text: error.message }));
      }
    }

    load();
    return [pageHead("Aggregates", `Event history of one aggregate in ${context.name}`), h("div", { class: "toolbar" }, input, h("button", { class: "button primary", type: "button", text: "Open", onclick: open })), result];
  }

  // ---- Streams ----------------------------------------------------------------------

  function streamsPage() {
    const context = currentContext();
    if (!context) return noContext();
    const list = h("div");

    async function act(action, done) {
      try {
        await action();
        toast(done);
        load();
      } catch (error) {
        toast(error.message, true);
      }
    }

    async function load() {
      try {
        const { head, streams } = await api(`${contextPath()}/streams`);
        if (!streams.length) {
          list.replaceChildren(h("div", { class: "card" }, empty("No persistent streams", "A stream appears here once a client creates it. The server then tracks how far each segment has been processed.")));
          return;
        }
        list.replaceChildren(
          ...streams.map((stream) => {
            const path = `${contextPath()}/streams/${encodeURIComponent(stream.streamId)}`;
            const behind = Math.max(0, ...stream.segments.map((segment) => segment.behind));
            const connected = stream.segments.filter((segment) => segment.clientId).length;
            return h(
              "div",
              { class: "card" },
              h(
                "div",
                { class: "card-head" },
                h("h2", { text: stream.name || stream.streamId }),
                h("span", { class: "mono muted", text: stream.streamId }),
                h("span", { class: "grow" }),
                pill(connected === stream.segments.length ? "All segments claimed" : `${connected}/${stream.segments.length} segments claimed`, connected === stream.segments.length ? "green" : connected ? "amber" : ""),
                pill(behind ? `${fmt(behind)} behind` : "Caught up", behind ? "amber" : "green"),
                h("button", { class: "button small", type: "button", text: "Reset to tail", onclick: () => confirm(`Replay ${stream.streamId} from the first event?`) && act(() => post(`${path}/reset`, { to: "tail" }), "The stream restarts from the first event.") }),
                h("button", { class: "button small", type: "button", text: "Reset to head", onclick: () => confirm(`Skip ${stream.streamId} to the newest event?`) && act(() => post(`${path}/reset`, { to: "head" }), "The stream continues from the newest event.") }),
                h("button", { class: "button small danger", type: "button", text: "Delete", onclick: () => confirm(`Delete the stream ${stream.streamId}? Its progress is lost.`) && act(() => api(path, { method: "DELETE" }), "The stream was deleted.") }),
              ),
              h(
                "div",
                { class: "card-body" },
                facts([
                  ["Sequencing", [stream.policy, ...stream.policyParameters].join("  ")],
                  ["Filter", stream.filter || "(everything)"],
                  ["Head", head],
                ]),
                h(
                  "div",
                  { class: "segments", style: "margin-top:14px" },
                  stream.segments.map((segment) =>
                    h(
                      "div",
                      { class: "segment" },
                      h("div", { class: "name" }, `Segment ${segment.segment}`, segment.error ? pill("Error", "red") : segment.clientId ? pill("Active", "green") : pill("Unclaimed")),
                      h("div", { class: "meta mono", text: `position ${segment.position}` + (segment.behind ? `, ${fmt(segment.behind)} behind` : "") }),
                      h("div", { class: "meta", text: segment.clientId || "no client" }),
                      segment.error && h("div", { class: "meta", style: "color:var(--red)", text: segment.error }),
                    ),
                  ),
                ),
              ),
            );
          }),
        );
      } catch (error) {
        list.replaceChildren(h("div", { class: "error-box", text: error.message }));
      }
    }

    load();
    state.timer = setInterval(load, 3000);
    return [pageHead("Streams", `Persistent streams in ${context.name}, and how far each consumer has come`), list];
  }

  // ---- Processors -------------------------------------------------------------------

  function processorsPage() {
    const context = currentContext();
    if (!context) return noContext();
    const list = h("div");
    // An operation waits for the clients to answer, which can take seconds. Nothing else
    // is started meanwhile, and the list is not redrawn under the user's hands.
    let busy = false;

    async function act(action, done) {
      if (busy) return;
      busy = true;
      for (const control of list.querySelectorAll("button, select")) control.disabled = true;
      try {
        const reply = await action();
        toast(reply === null ? done : `${done} A client only acknowledged the instruction.`);
      } catch (error) {
        toast(error.message, true);
      }
      busy = false;
      load();
    }

    function segmentState(segment) {
      if (segment.error) return pill("Error", "red");
      if (segment.replaying) return pill("Replaying", "blue");
      return segment.caughtUp ? pill("Caught up", "green") : pill("Catching up", "amber");
    }

    function processorCard(processor, strategies) {
      const path = (action) => `${contextPath()}/processors/${encodeURIComponent(processor.name)}/${action}?tokenStore=${encodeURIComponent(processor.tokenStoreIdentifier)}`;
      const running = processor.instances.filter((instance) => instance.running).length;
      const segments = processor.instances.reduce((count, instance) => count + instance.segments.length, 0);
      const button = (text, action, done, question, tone) =>
        h("button", { class: `button small ${tone || ""}`, type: "button", text, onclick: () => (!question || confirm(question)) && act(() => post(path(action), {}), done) });
      const strategy = h(
        "select",
        {
          "aria-label": `Load balancing of ${processor.name}`,
          onchange: (event) => act(() => api(path("strategy"), { method: "PUT", headers: { "content-type": "application/json" }, body: JSON.stringify({ strategy: event.target.value }) }), "The load balancing strategy was set."),
        },
        strategies.map((option) => h("option", { value: option.name, selected: option.name === processor.strategy, text: option.label })),
        // A strategy set by a client under a name this server does not know.
        strategies.some((option) => option.name === processor.strategy) ? null : h("option", { value: processor.strategy, selected: true, text: processor.strategy }),
      );
      return h(
        "div",
        { class: "card" },
        h(
          "div",
          { class: "card-head" },
          h("h2", { text: processor.name }),
          h("span", { class: "mono muted", text: processor.tokenStoreIdentifier }),
          h("span", { class: "grow" }),
          processor.warnings.map((warning) => pill(warning, "amber")),
          pill(running === processor.instances.length ? "Running" : running ? `Running on ${running} of ${processor.instances.length}` : "Paused", running === processor.instances.length ? "green" : running ? "amber" : ""),
          running > 0 && button("Pause", "pause", "The processor was paused.", `Pause ${processor.name} on every client?`),
          running < processor.instances.length && button("Start", "start", "The processor was started."),
          processor.streaming && running > 0 && button("Split", "split", "The largest segment was split.", `Split the largest segment of ${processor.name}?`),
          processor.streaming && running > 0 && segments > 1 && button("Merge", "merge", "The smallest segment was merged.", `Merge the smallest segment of ${processor.name} with its counterpart?`),
        ),
        h(
          "div",
          { class: "card-body" },
          h(
            "div",
            { class: "form-row", style: "margin-bottom:14px" },
            facts([
              ["Mode", processor.mode],
              ["Segments", segments],
            ]),
            h("span", { class: "grow", style: "flex:1" }),
            h("label", { class: "check" }, "Load balancing", strategy),
            h("button", { class: "button small", type: "button", text: "Balance now", onclick: () => act(() => post(path("balance"), { strategy: "threadNumber" }), "The segments are being balanced over the clients.") }),
          ),
          processor.instances.map((instance) => {
            const others = processor.instances.filter((other) => other.clientId !== instance.clientId && other.availableThreads > 0);
            return h(
              "div",
              { class: "instance" },
              h(
                "div",
                { class: "instance-head" },
                h("strong", { text: instance.clientId }),
                h("span", { class: "muted", text: instance.component }),
                instance.running ? pill("Running", "green") : pill("Stopped"),
                instance.error && pill("Error", "red"),
                h("span", { class: "muted", text: `Threads: ${instance.activeThreads} busy, ${instance.availableThreads} free` }),
              ),
              instance.segments.length
                ? h(
                    "div",
                    { class: "segments" },
                    instance.segments.map((segment) =>
                      h(
                        "div",
                        { class: "segment" },
                        h("div", { class: "name" }, `Segment ${segment.id}`, segmentState(segment)),
                        h("div", { class: "meta mono", text: `position ${fmt(segment.position)}` }),
                        h("div", { class: "meta", text: segment.onePartOf > 1 ? `1 of ${segment.onePartOf} parts` : "all events" }),
                        segment.error && h("div", { class: "meta", style: "color:var(--red)", text: segment.error }),
                        others.length > 0 &&
                          h(
                            "select",
                            {
                              "aria-label": `Move segment ${segment.id} of ${processor.name}`,
                              onchange: (event) => {
                                const target = event.target.value;
                                if (target && confirm(`Move segment ${segment.id} of ${processor.name} to ${target}?`)) act(() => post(path(`segments/${segment.id}/move`), { target }), `Segment ${segment.id} was released for ${target} to claim.`);
                                else event.target.value = "";
                              },
                            },
                            h("option", { value: "", text: "Move to…" }),
                            others.map((other) => h("option", { value: other.clientId, text: other.clientId })),
                          ),
                      ),
                    ),
                  )
                : h("span", { class: "muted", text: "Holds no segment" }),
            );
          }),
        ),
      );
    }

    async function load() {
      // A redraw would close the menu the user has open.
      if (busy || (list.contains(document.activeElement) && document.activeElement.tagName === "SELECT")) return;
      try {
        const { processors, strategies } = await api(`${contextPath()}/processors`);
        if (busy) return;
        if (!processors.length) {
          list.replaceChildren(h("div", { class: "card" }, empty("No event processors", "A processor appears here while an application that runs it is connected. From here it can be paused, and its segments split, merged, and moved between the application's instances.")));
          return;
        }
        list.replaceChildren(...processors.map((processor) => processorCard(processor, strategies)));
      } catch (error) {
        list.replaceChildren(h("div", { class: "error-box", text: error.message }));
      }
    }

    load();
    state.timer = setInterval(load, 3000);
    return [pageHead("Processors", `Event processors of the applications connected to ${context.name}, and the segments each instance holds`), list];
  }

  // ---- Commands and queries ---------------------------------------------------------

  // Says how long `ms` milliseconds are, in the largest unit that has at least one of them
  // and the one below it.
  function span(ms) {
    const units = [["d", 86400000], ["h", 3600000], ["min", 60000], ["s", 1000]];
    const largest = units.findIndex(([, size]) => ms >= size);
    if (largest < 0) return `${ms} ms`;
    const [[unit, size], below] = units.slice(largest);
    const rest = below ? Math.floor((ms % size) / below[1]) : 0;
    return `${Math.floor(ms / size)} ${unit}${rest ? ` ${rest} ${below[0]}` : ""}`;
  }

  function requestsPage() {
    const context = currentContext();
    if (!context) return noContext();
    const body = h("div");
    let loading = false;
    const mono = (text) => h("td", { class: "mono", text });
    const table = (columns, rows) => h("table", null, h("thead", null, h("tr", null, columns.map((column) => h("th", { text: column })))), h("tbody", null, rows));
    const card = (title, extra, content) => h("div", { class: "card" }, h("div", { class: "card-head" }, h("h2", { text: title }), h("span", { class: "grow" }), extra), content);

    function acceptedCard({ deadlineMs, names, oldest }) {
      const total = names.reduce((sum, name) => sum + name.commands, 0);
      const extra = deadlineMs === null ? pill("Off") : pill(`Deadline ${span(deadlineMs)}`, "green");
      if (!total) {
        const about = deadlineMs === null ? "This context answers a command that has no handler with an error, and keeps none." : "A command appears here until a handler has answered it or its deadline has passed.";
        return card("Accepted commands", extra, empty("No accepted commands", about));
      }
      const rows = oldest.map((command) =>
        h(
          "tr",
          null,
          mono(command.name),
          mono(command.id),
          h("td", null, command.node ? h("span", { class: "mono", text: command.node }) : pill("Waits for a node", "amber")),
          h("td", { text: span(command.ageMs) }),
          h("td", null, command.remainingMs ? span(command.remainingMs) : pill("Deadline passed", "amber")),
        ),
      );
      const more = total > oldest.length && h("div", { class: "card-body muted", text: `The oldest ${fmt(oldest.length)} of ${fmt(total)}` });
      const counts = h("div", { class: "card-body form-row" }, names.map((name) => pill(`${name.name}: ${fmt(name.commands)}`)));
      return card("Accepted commands", extra, [counts, table(["Command", "Identifier", "Node", "Age", "Time left"], rows), more]);
    }

    async function load() {
      if (loading) return;
      loading = true;
      try {
        const [handlers, accepted] = await Promise.all([api(`${contextPath()}/handlers`), api(`${contextPath()}/commands`)]);
        body.replaceChildren(
          card(
            "Command handlers",
            null,
            handlers.commands.length
              ? table(["Command", "Client", "Load factor", "Node"], handlers.commands.map((handler) => h("tr", null, mono(handler.name), mono(handler.client), mono(fmt(handler.loadFactor)), mono(handler.node))))
              : empty("No command handlers", "A handler appears here while its application is connected."),
          ),
          card(
            "Query handlers",
            null,
            handlers.queries.length
              ? table(["Query", "Application", "Client", "Node"], handlers.queries.map((handler) => h("tr", null, mono(handler.name), mono(handler.component), mono(handler.client), mono(handler.node))))
              : empty("No query handlers", "A handler appears here while its application is connected."),
          ),
          acceptedCard(accepted),
        );
      } catch (error) {
        body.replaceChildren(h("div", { class: "error-box", text: error.message }));
      } finally {
        loading = false;
      }
    }

    load();
    state.timer = setInterval(load, 3000);
    return [pageHead("Commands & queries", `Who handles the commands and queries of ${context.name}, and the accepted commands that have not ended`), body];
  }

  // ---- Contexts ---------------------------------------------------------------------

  function contextsPage() {
    const name = h("input", { type: "text", class: "mono", placeholder: "Name", "aria-label": "Context name" });
    const group = h("input", { type: "text", class: "mono", placeholder: "Replication group (default: its own)", "aria-label": "Replication group" });
    const create = async () => {
      try {
        await post("/contexts", { name: name.value.trim(), replicationGroup: group.value.trim() });
        toast(`Context ${name.value.trim()} was created.`);
        state.context = name.value.trim();
        await refreshContexts();
        render();
      } catch (error) {
        toast(error.message, true);
      }
    };
    for (const input of [name, group]) input.addEventListener("keydown", (event) => event.key === "Enter" && create());
    const remove = async (context) => {
      if (!confirm(`Delete the context ${context.name} and its ${fmt(context.events)} events? This cannot be undone.`)) return;
      try {
        await api(`/contexts/${encodeURIComponent(context.name)}`, { method: "DELETE" });
        toast(`Context ${context.name} was deleted.`);
        await refreshContexts();
        render();
      } catch (error) {
        toast(error.message, true);
      }
    };
    const rows = state.contexts.map((context) =>
      h(
        "tr",
        null,
        h("td", null, h("a", { class: "link mono", href: "#/events", text: context.name, onclick: () => selectContext(context.name) })),
        h("td", null, context.dcb ? pill("DCB", "indigo") : pill("Aggregates", "blue")),
        h("td", { class: "mono", text: context.replicationGroup }),
        h("td", { class: "num mono", text: fmt(context.events) }),
        h("td", { class: "num mono", text: context.dcb ? "–" : fmt(context.snapshots) }),
        h("td", { title: context.leader ? `${context.leaderEndpoint}, term ${context.leaderEpoch}` : "No node leads this replication group at the moment" }, context.leader ? h("span", { class: "mono", text: context.leader }) : pill("No leader", "amber")),
        h("td", { class: "num" }, h("button", { class: "button small danger", type: "button", text: "Delete", onclick: () => remove(context) })),
      ),
    );
    return [
      pageHead("Contexts", "Each context is an isolated store of tagged events, written by the node that leads its replication group"),
      h("div", { class: "card" }, h("div", { class: "card-head" }, h("h2", { text: "Create a context" })), h("div", { class: "card-body form-row" }, name, group, h("button", { class: "button primary", type: "button", text: "Create", onclick: create }))),
      h(
        "div",
        { class: "card" },
        rows.length
          ? h("table", null, h("thead", null, h("tr", null, h("th", { text: "Name" }), h("th", { text: "Kind" }), h("th", { text: "Replication group" }), h("th", { class: "num", text: "Events" }), h("th", { class: "num", text: "Snapshots" }), h("th", { text: "Leader" }), h("th"))), h("tbody", null, rows))
          : empty("No contexts yet", "Create one above to start storing events."),
      ),
    ];
  }

  // ---- Cluster ----------------------------------------------------------------------

  function clusterPage() {
    const body = h("div");
    const load = () =>
      api("/cluster")
        .then((cluster) => {
          const up = cluster.nodes.filter((node) => node.connected).length;
          body.replaceChildren(
            h(
              "div",
              { class: "stats" },
              h("div", { class: "stat" }, h("div", { class: "label", text: "Nodes" }), h("div", { class: "value", text: `${up} / ${cluster.nodes.length}` })),
              h("div", { class: "stat" }, h("div", { class: "label", text: "Contexts" }), h("div", { class: "value", text: fmt(state.contexts.length) })),
              h("div", { class: "stat" }, h("div", { class: "label", text: "Events" }), h("div", { class: "value", text: fmt(state.contexts.reduce((sum, context) => sum + context.events, 0)) })),
              h("div", { class: "stat" }, h("div", { class: "label", text: "Version" }), h("div", { class: "value", style: "font-size:18px", text: cluster.version })),
            ),
            h(
              "div",
              { class: "card" },
              h(
                "table",
                null,
                h("thead", null, h("tr", null, ["Node", "Status", "Host", "gRPC", "HTTP", "Last seen"].map((column) => h("th", { text: column })))),
                h(
                  "tbody",
                  null,
                  cluster.nodes.map((node) =>
                    h(
                      "tr",
                      null,
                      h("td", { class: "mono", text: node.name }),
                      h("td", null, h("span", { class: `pill ${node.connected ? "green" : "red"}` }, h("span", { class: "dot" }), node.connected ? "Running" : "Unreachable")),
                      h("td", { class: "mono", text: node.hostName }),
                      h("td", { class: "mono", text: node.grpcPort }),
                      h("td", { class: "mono", text: node.httpPort }),
                      h("td", { class: "muted", text: `${node.secondsSinceSeen}s ago` }),
                    ),
                  ),
                ),
              ),
            ),
          );
        })
        .catch((error) => body.replaceChildren(h("div", { class: "error-box", text: error.message })));
    load();
    state.timer = setInterval(load, 3000);
    return [pageHead("Cluster", "Every node serves every context from the same database"), body];
  }

  function noContext() {
    return [pageHead("No context", "Nothing to show yet"), h("div", { class: "card" }, empty("There are no contexts", h("a", { class: "link", href: "#/contexts", text: "Create a context" })))];
  }

  // ---- Shell ------------------------------------------------------------------------

  function selectContext(name) {
    state.context = name;
    localStorage.setItem("lamport.context", name);
    contextSelect.value = name;
    const context = currentContext();
    const kind = document.getElementById("context-kind");
    kind.textContent = context ? (context.dcb ? "DCB" : "Aggregates") : "";
    kind.className = `pill ${context && context.dcb ? "indigo" : "blue"}`;
  }

  async function refreshContexts() {
    state.contexts = await api("/contexts");
    contextSelect.replaceChildren(...state.contexts.map((context) => h("option", { value: context.name, text: context.name })));
    if (!currentContext()) state.context = (state.contexts.find((context) => context.name === "default") || state.contexts.find((context) => !context.name.startsWith("_")) || state.contexts[0] || { name: "" }).name;
    selectContext(state.context);
  }

  async function refreshCluster() {
    try {
      const cluster = await api("/cluster");
      const up = cluster.nodes.filter((node) => node.connected).length;
      document.getElementById("cluster-state").replaceChildren(h("span", { class: `pill ${up ? "green" : "red"}` }, h("span", { class: "dot" }), `${up} ${up === 1 ? "node" : "nodes"} running`));
      document.getElementById("version").textContent = `v${cluster.version}`;
    } catch {
      document.getElementById("cluster-state").replaceChildren(h("span", { class: "pill red" }, h("span", { class: "dot" }), "Server unreachable"));
    }
  }

  function render() {
    clearInterval(state.timer);
    state.timer = null;
    const [page, argument] = location.hash.replace(/^#\/?/, "").split("/");
    const name = PAGES.some(([id]) => id === page) ? page : "events";
    for (const link of document.querySelectorAll("#nav a")) link.setAttribute("aria-current", link.dataset.page === name ? "page" : "false");
    const pages = { events: eventsPage, aggregates: () => aggregatesPage(argument ? decodeURIComponent(argument) : ""), streams: streamsPage, processors: processorsPage, requests: requestsPage, contexts: contextsPage, cluster: clusterPage };
    view.replaceChildren(...pages[name]());
    document.title = `${PAGES.find(([id]) => id === name)[1]} · lamport`;
  }

  function applyTheme(theme) {
    document.documentElement.dataset.theme = theme;
    localStorage.setItem("lamport.theme", theme);
  }

  async function start() {
    applyTheme(localStorage.getItem("lamport.theme") || (matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light"));
    document.getElementById("theme").addEventListener("click", () => applyTheme(document.documentElement.dataset.theme === "dark" ? "light" : "dark"));
    document.getElementById("nav").append(...PAGES.map(([id, label]) => h("a", { href: `#/${id}`, "data-page": id }, icon(id), h("span", { text: label }))));
    contextSelect.addEventListener("change", async () => {
      selectContext(contextSelect.value);
      await refreshContexts().catch(() => {});
      render();
    });
    window.addEventListener("hashchange", async () => {
      await refreshContexts().catch(() => {});
      render();
    });
    try {
      await refreshContexts();
    } catch (error) {
      toast(error.message, true);
    }
    refreshCluster();
    setInterval(refreshCluster, 5000);
    render();
  }

  start();
})();
