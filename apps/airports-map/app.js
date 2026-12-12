/* Airfield playback.
   Flight tuples match pipelines/airports_map_export.py FLIGHT_FIELDS:
   [flight_number, airline_iata, origin_iata, destination_iata,
    dep_min, arr_min, delay_minutes, status_code, aircraft_type]
   Status letters: O on time, D delayed, X cancelled, V diverted, R rerouted.
   1x plays one simulated minute per real second. */
(function () {
  "use strict";

  var STATUS_COLOR = {
    O: "#2ee6d6",
    D: "#ffb020",
    X: "#ff4d6d",
    V: "#ff2d55",
    R: "#c49bff"
  };
  var STATUS_NAME = {
    O: "On time",
    D: "Delayed",
    X: "Cancelled",
    V: "Diverted",
    R: "Rerouted"
  };
  var MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

  var els = {
    range: document.getElementById("range"),
    pipeline: document.getElementById("pipeline"),
    drawer: document.getElementById("drawer"),
    closeDrawer: document.getElementById("close-drawer"),
    empty: document.getElementById("empty"),
    emptyBody: document.getElementById("empty-body"),
    banner: document.getElementById("banner"),
    date: document.getElementById("date"),
    hub: document.getElementById("hub"),
    status: document.getElementById("status"),
    play: document.getElementById("play"),
    scrub: document.getElementById("scrub"),
    clock: document.getElementById("clock"),
    arcs: document.getElementById("arcs"),
    labels: document.getElementById("labels"),
    sample: document.getElementById("sample-note"),
    tip: document.getElementById("tip"),
    flights: document.getElementById("kpi-flights"),
    pax: document.getElementById("kpi-pax"),
    boarded: document.getElementById("kpi-boarded"),
    delay: document.getElementById("kpi-delay"),
    air: document.getElementById("kpi-air"),
    hubKpi: document.getElementById("kpi-hub")
  };

  var state = {
    manifest: null,
    airports: new Map(),
    day: null,
    prepared: [],
    routeGeom: [],
    ops: new Map(),
    clock: 720,
    playing: false,
    speed: 1,
    hub: "",
    status: "",
    arcs: true,
    labels: true,
    airborne: -1
  };

  var map = null;
  var canvas = null;
  var ctx = null;
  var planeHits = [];
  var airportHits = [];
  var pointer = null;
  var pinned = null;
  var tipKey = "";
  var lastTick = 0;
  var reduceMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  var loadToken = 0;

  function showBanner(text) {
    els.banner.hidden = !text;
    els.banner.textContent = text || "";
  }

  function showEmpty(message) {
    if (message) {
      els.emptyBody.textContent = message;
    }
    els.empty.hidden = false;
  }

  function hideEmpty() {
    els.empty.hidden = true;
  }

  function setDrawer(open) {
    els.drawer.hidden = !open;
    els.pipeline.setAttribute("aria-expanded", open ? "true" : "false");
  }

  function formatCount(value) {
    return Number(value || 0).toLocaleString("en-US");
  }

  function formatDay(iso) {
    var parts = String(iso).split("-");
    if (parts.length !== 3) return String(iso);
    return MONTHS[Number(parts[1]) - 1] + " " + Number(parts[2]) + " " + parts[0];
  }

  function formatClock(minute) {
    var wrapped = ((minute % 1440) + 1440) % 1440;
    var whole = Math.floor(wrapped);
    var hh = String(Math.floor(whole / 60)).padStart(2, "0");
    var mm = String(whole % 60).padStart(2, "0");
    return hh + ":" + mm;
  }

  function toVec(lat, lon) {
    var phi = lat * Math.PI / 180;
    var lambda = lon * Math.PI / 180;
    var cosPhi = Math.cos(phi);
    return [cosPhi * Math.cos(lambda), cosPhi * Math.sin(lambda), Math.sin(phi)];
  }

  function fromVec(v) {
    return [
      Math.atan2(v[2], Math.hypot(v[0], v[1])) * 180 / Math.PI,
      Math.atan2(v[1], v[0]) * 180 / Math.PI
    ];
  }

  function slerp(a, b, t) {
    var dot = a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
    if (dot > 1) dot = 1;
    if (dot < -1) dot = -1;
    var omega = Math.acos(dot);
    if (omega < 1e-4) return a;
    var sinOmega = Math.sin(omega);
    var w1 = Math.sin((1 - t) * omega) / sinOmega;
    var w2 = Math.sin(t * omega) / sinOmega;
    return [a[0] * w1 + b[0] * w2, a[1] * w1 + b[1] * w2, a[2] * w1 + b[2] * w2];
  }

  function phase(flight, minute) {
    var dep = flight[4];
    var arr = flight[5];
    var span = Math.max(1, arr - dep);
    var elapsed = null;
    if (arr <= 1440) {
      if (minute >= dep && minute < arr) elapsed = minute - dep;
    } else if (minute >= dep) {
      elapsed = minute - dep;
    } else if (minute < arr - 1440) {
      elapsed = (1440 - dep) + minute;
    }
    if (elapsed === null) return null;
    if (elapsed < 0) return 0;
    if (elapsed > span) return 1;
    return elapsed / span;
  }

  function flightVisible(tuple) {
    if (state.status && tuple[7] !== state.status) return false;
    if (state.hub && tuple[2] !== state.hub && tuple[3] !== state.hub) return false;
    return true;
  }

  function routeVisible(route) {
    if (!state.arcs) return false;
    if (state.hub && route.origin !== state.hub && route.dest !== state.hub) return false;
    return true;
  }

  async function loadJson(url) {
    var response = await fetch(url, { cache: "no-store" });
    if (response.status === 403 || response.status === 404) {
      var missing = new Error("missing");
      missing.code = response.status;
      throw missing;
    }
    if (!response.ok) {
      throw new Error("HTTP " + response.status + " for " + url);
    }
    return response.json();
  }

  function renderKpis() {
    var day = state.day;
    if (!day || !day.kpis) return;
    var kpis = day.kpis;
    els.flights.textContent = formatCount(kpis.flights);
    els.pax.textContent = formatCount(kpis.passengers);
    if (!kpis.passengers) {
      els.boarded.textContent = "–";
    } else {
      els.boarded.textContent = (100 * kpis.boarded / kpis.passengers).toFixed(1) + "%";
    }
    els.delay.textContent = Number(kpis.avg_delay_minutes || 0).toFixed(1) + "m";
    var hubCode = kpis.busiest_hub || "–";
    var hub = state.airports.get(hubCode);
    els.hubKpi.textContent = hubCode;
    els.hubKpi.title = hub ? hub.name + " · " + hub.city : "";
  }

  function renderSampleNote() {
    if (!state.day) {
      els.sample.textContent = "";
      return;
    }
    var full = state.day.kpis ? state.day.kpis.flights : 0;
    var shown = state.day.flights ? state.day.flights.length : 0;
    var text = "KPIs use the full day (" + formatCount(full) + " flights). The map animates " + formatCount(shown) + ".";
    if (state.hub && state.ops.has(state.hub)) {
      var ops = state.ops.get(state.hub);
      text += " " + state.hub + " departures " + formatCount(ops.departures) + ", arrivals " + formatCount(ops.arrivals) + ".";
    }
    els.sample.textContent = text;
  }

  function prepareDay(day) {
    state.day = day;
    state.ops = new Map();
    (day.airport_ops || []).forEach(function (row) {
      state.ops.set(row.airport_iata, row);
    });
    state.prepared = [];
    (day.flights || []).forEach(function (tuple) {
      var origin = state.airports.get(tuple[2]);
      var dest = state.airports.get(tuple[3]);
      if (!origin || !dest) return;
      state.prepared.push({
        tuple: tuple,
        originVec: toVec(origin.lat, origin.lon),
        destVec: toVec(dest.lat, dest.lon),
        origin: origin,
        dest: dest
      });
    });
    state.routeGeom = [];
    (day.routes || []).forEach(function (route) {
      var origin = state.airports.get(route.origin);
      var dest = state.airports.get(route.dest);
      if (!origin || !dest) return;
      var a = toVec(origin.lat, origin.lon);
      var b = toVec(dest.lat, dest.lon);
      var points = [];
      var steps = 28;
      for (var i = 0; i <= steps; i += 1) {
        points.push(fromVec(slerp(a, b, i / steps)));
      }
      state.routeGeom.push({ route: route, points: points });
    });
    renderKpis();
    renderSampleNote();
    els.clock.textContent = formatClock(state.clock);
  }

  function syncCanvas() {
    var size = map.getSize();
    var dpr = Math.min(window.devicePixelRatio || 1, 2);
    var width = Math.max(1, Math.round(size.x * dpr));
    var height = Math.max(1, Math.round(size.y * dpr));
    if (canvas.width !== width || canvas.height !== height) {
      canvas.width = width;
      canvas.height = height;
      canvas.style.width = size.x + "px";
      canvas.style.height = size.y + "px";
    }
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    L.DomUtil.setPosition(canvas, map.containerPointToLayerPoint([0, 0]));
    return size;
  }

  function drawCross(x, y, color) {
    ctx.strokeStyle = color;
    ctx.lineWidth = 1.5;
    ctx.beginPath();
    ctx.moveTo(x - 4, y - 4);
    ctx.lineTo(x + 4, y + 4);
    ctx.moveTo(x + 4, y - 4);
    ctx.lineTo(x - 4, y + 4);
    ctx.stroke();
  }

  function drawPlane(x, y, angle, color) {
    ctx.save();
    ctx.translate(x, y);
    ctx.rotate(angle);
    ctx.fillStyle = color;
    ctx.beginPath();
    ctx.moveTo(9, 0);
    ctx.lineTo(-7, 4.2);
    ctx.lineTo(-3.2, 0);
    ctx.lineTo(-7, -4.2);
    ctx.closePath();
    ctx.fill();
    ctx.restore();
  }

  function draw() {
    if (!map || !ctx) return;
    var size = syncCanvas();
    ctx.clearRect(0, 0, size.x, size.y);
    planeHits = [];
    airportHits = [];
    var minute = ((state.clock % 1440) + 1440) % 1440;

    state.routeGeom.forEach(function (item) {
      if (!routeVisible(item.route)) return;
      ctx.beginPath();
      item.points.forEach(function (ll, index) {
        var point = map.latLngToContainerPoint(ll);
        if (index === 0) ctx.moveTo(point.x, point.y);
        else ctx.lineTo(point.x, point.y);
      });
      ctx.strokeStyle = "rgba(46, 230, 214, 0.16)";
      ctx.lineWidth = 3;
      ctx.stroke();
      ctx.strokeStyle = "rgba(190, 246, 238, 0.55)";
      ctx.lineWidth = 1;
      ctx.stroke();
    });

    state.airports.forEach(function (airport) {
      var point = map.latLngToContainerPoint([airport.lat, airport.lon]);
      if (point.x < -20 || point.y < -20 || point.x > size.x + 20 || point.y > size.y + 20) return;
      var ops = state.ops.get(airport.iata);
      var departures = ops ? ops.departures : 0;
      var radius = Math.max(3.2, Math.min(11, 2.4 + Math.sqrt(departures) * 0.2));
      var focused = !state.hub || airport.iata === state.hub;
      ctx.globalAlpha = focused ? 0.95 : 0.28;
      ctx.beginPath();
      ctx.arc(point.x, point.y, radius, 0, Math.PI * 2);
      ctx.fillStyle = airport.iata === state.hub ? "#ffffff" : "#7ef0e4";
      ctx.fill();
      if (state.labels && (focused || !state.hub)) {
        ctx.font = "11px ui-monospace, SFMono-Regular, Menlo, Consolas, monospace";
        ctx.fillStyle = "#e7f4f6";
        ctx.fillText(airport.iata, point.x + radius + 3, point.y - 2);
      }
      ctx.globalAlpha = 1;
      airportHits.push({ x: point.x, y: point.y, airport: airport, ops: ops || null });
    });

    var airborne = 0;
    state.prepared.forEach(function (item) {
      var tuple = item.tuple;
      if (!flightVisible(tuple)) return;
      if (tuple[7] === "X") {
        var dep = tuple[4];
        if (minute < dep || minute > dep + 40) return;
        var originPoint = map.latLngToContainerPoint([item.origin.lat, item.origin.lon]);
        drawCross(originPoint.x, originPoint.y, STATUS_COLOR.X);
        planeHits.push({ x: originPoint.x, y: originPoint.y, kind: "plane", item: item });
        return;
      }
      var t = phase(tuple, minute);
      if (t === null) return;
      airborne += 1;
      var here = fromVec(slerp(item.originVec, item.destVec, t));
      var backT = Math.max(0, t - 0.03);
      var foreT = Math.min(1, t + 0.02);
      var back = fromVec(slerp(item.originVec, item.destVec, backT));
      var fore = fromVec(slerp(item.originVec, item.destVec, foreT));
      var point = map.latLngToContainerPoint(here);
      var backPoint = map.latLngToContainerPoint(back);
      var forePoint = map.latLngToContainerPoint(fore);
      var color = STATUS_COLOR[tuple[7]] || STATUS_COLOR.O;
      ctx.strokeStyle = color;
      ctx.globalAlpha = 0.55;
      ctx.lineWidth = 1.5;
      ctx.beginPath();
      ctx.moveTo(backPoint.x, backPoint.y);
      ctx.lineTo(point.x, point.y);
      ctx.stroke();
      ctx.globalAlpha = 1;
      var angle = Math.atan2(forePoint.y - backPoint.y, forePoint.x - backPoint.x);
      drawPlane(point.x, point.y, angle, color);
      planeHits.push({ x: point.x, y: point.y, kind: "plane", item: item });
    });

    if (airborne !== state.airborne) {
      state.airborne = airborne;
      els.air.textContent = formatCount(airborne);
    }
    paintTip();
  }

  function nearest(point) {
    if (!point) return null;
    var best = null;
    var bestDist = 16;
    planeHits.forEach(function (hit) {
      var dist = Math.hypot(hit.x - point.x, hit.y - point.y);
      if (dist < bestDist) {
        best = hit;
        bestDist = dist;
      }
    });
    if (best) return best;
    bestDist = 14;
    airportHits.forEach(function (hit) {
      var dist = Math.hypot(hit.x - point.x, hit.y - point.y);
      if (dist < bestDist) {
        best = { kind: "airport", airport: hit.airport, ops: hit.ops, x: hit.x, y: hit.y };
        bestDist = dist;
      }
    });
    return best;
  }

  function addLine(parent, text, className) {
    var line = document.createElement("div");
    if (className) line.className = className;
    line.textContent = text;
    parent.appendChild(line);
    return line;
  }

  function paintTip() {
    var hit = pinned || nearest(pointer);
    if (!hit || !pointer) {
      els.tip.hidden = true;
      tipKey = "";
      return;
    }
    var key = hit.kind === "plane"
      ? "p:" + hit.item.tuple[0] + ":" + hit.item.tuple[2] + ":" + hit.item.tuple[3]
      : "a:" + hit.airport.iata;
    if (key !== tipKey) {
      tipKey = key;
      els.tip.replaceChildren();
      fillTip(hit);
    }
    els.tip.hidden = false;
    var clientX = pointer.clientX;
    var clientY = pointer.clientY;
    var left = clientX + 14;
    var top = clientY + 16;
    if (left + 260 > window.innerWidth) left = clientX - 220;
    if (top + 90 > window.innerHeight) top = clientY - 80;
    els.tip.style.left = left + "px";
    els.tip.style.top = top + "px";
  }

  function fillTip(hit) {
    if (hit.kind === "plane") {
      var tuple = hit.item.tuple;
      var title = document.createElement("strong");
      title.textContent = tuple[0] + " · " + tuple[1];
      els.tip.appendChild(title);
      addLine(els.tip, tuple[2] + " → " + tuple[3]);
      addLine(els.tip, (tuple[8] || "Aircraft") + " · " + (STATUS_NAME[tuple[7]] || tuple[7]));
      var delay = Number(tuple[6] || 0);
      addLine(els.tip, delay > 0 ? delay + " min late" : "No delay", "muted");
    } else {
      var airport = hit.airport;
      var heading = document.createElement("strong");
      heading.textContent = airport.iata + " · " + airport.city;
      els.tip.appendChild(heading);
      addLine(els.tip, airport.name);
      if (hit.ops) {
        addLine(els.tip, formatCount(hit.ops.departures) + " departures · " + formatCount(hit.ops.arrivals) + " arrivals");
        addLine(els.tip, Number(hit.ops.avg_departure_delay_minutes || 0).toFixed(1) + "m avg delay", "muted");
      }
      addLine(els.tip, formatCount(airport.total_departures) + " departures across the snapshot", "muted");
    }
  }

  function togglePlay() {
    if (els.play.disabled) return;
    state.playing = !state.playing;
    els.play.textContent = state.playing ? "Pause" : "Play";
    els.play.setAttribute("aria-pressed", state.playing ? "true" : "false");
    lastTick = performance.now();
  }

  function setSpeed(speed) {
    state.speed = speed;
    document.querySelectorAll(".speeds button").forEach(function (button) {
      button.setAttribute("aria-pressed", Number(button.getAttribute("data-speed")) === speed ? "true" : "false");
    });
  }

  function frame(now) {
    if (state.playing) {
      var dt = Math.min(0.05, (now - lastTick) / 1000);
      state.clock += dt * state.speed;
      if (state.clock >= 1440) state.clock -= 1440;
      els.scrub.value = String(Math.floor(state.clock) % 1440);
      els.clock.textContent = formatClock(state.clock);
    }
    lastTick = now;
    draw();
    window.requestAnimationFrame(frame);
  }

  function bindControls() {
    els.pipeline.addEventListener("click", function () {
      setDrawer(els.drawer.hidden);
    });
    els.closeDrawer.addEventListener("click", function () {
      setDrawer(false);
    });
    els.drawer.addEventListener("click", function (event) {
      if (event.target === els.drawer) setDrawer(false);
    });
    document.addEventListener("keydown", function (event) {
      if (event.key === "Escape") setDrawer(false);
      var tag = event.target && event.target.tagName;
      if (event.key === " " && !event.repeat && tag !== "INPUT" && tag !== "SELECT" && tag !== "BUTTON" && tag !== "TEXTAREA") {
        event.preventDefault();
        togglePlay();
      }
    });
    els.play.addEventListener("click", togglePlay);
    document.querySelectorAll(".speeds button").forEach(function (button) {
      button.addEventListener("click", function () {
        setSpeed(Number(button.getAttribute("data-speed")));
      });
    });
    els.scrub.addEventListener("input", function () {
      state.clock = Number(els.scrub.value);
      els.clock.textContent = formatClock(state.clock);
    });
    els.arcs.addEventListener("change", function () {
      state.arcs = els.arcs.checked;
    });
    els.labels.addEventListener("change", function () {
      state.labels = els.labels.checked;
    });
    els.status.addEventListener("change", function () {
      state.status = els.status.value;
      renderSampleNote();
    });
    els.hub.addEventListener("change", function () {
      state.hub = els.hub.value;
      renderKpis();
      renderSampleNote();
      var airport = state.airports.get(state.hub);
      if (airport) {
        map.flyTo([airport.lat, airport.lon], 5.4, { duration: reduceMotion ? 0 : 0.7 });
      } else if (state.bounds) {
        map.fitBounds(state.bounds, { paddingTopLeft: [20, 150], paddingBottomRight: [20, 170] });
      }
    });
    els.date.addEventListener("change", function () {
      loadDay(els.date.value);
    });
  }

  function initMap() {
    map = L.map("map", { minZoom: 3, maxZoom: 8, worldCopyJump: true, zoomControl: false });
    L.control.zoom({ position: "topright" }).addTo(map);
    map.setView([39.5, -97], 4);
    // CARTO's no-key dark tiles now paint an API-key watermark. Esri's dark
    // gray canvas is a public tile service and stays dark enough for the radar.
    L.tileLayer("https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}", {
      maxZoom: 16,
      attribution: "Tiles &copy; Esri &mdash; Esri, DeLorme, NAVTEQ"
    }).addTo(map);
    var Overlay = L.Layer.extend({
      onAdd: function (host) {
        canvas = L.DomUtil.create("canvas", "flight-canvas");
        canvas.setAttribute("aria-hidden", "true");
        host.getPanes().overlayPane.appendChild(canvas);
        ctx = canvas.getContext("2d");
      },
      onRemove: function () {
        if (canvas && canvas.parentNode) canvas.parentNode.removeChild(canvas);
      }
    });
    new Overlay().addTo(map);
    map.on("mousemove", function (event) {
      pointer = {
        x: event.containerPoint.x,
        y: event.containerPoint.y,
        clientX: event.originalEvent.clientX,
        clientY: event.originalEvent.clientY
      };
      if (!pinned) return;
    });
    map.on("click", function (event) {
      pointer = {
        x: event.containerPoint.x,
        y: event.containerPoint.y,
        clientX: event.originalEvent.clientX,
        clientY: event.originalEvent.clientY
      };
      var hit = nearest(pointer);
      pinned = hit;
      if (!hit) els.tip.hidden = true;
    });
    map.on("mouseout", function () {
      if (!pinned) pointer = null;
    });
    window.requestAnimationFrame(frame);
  }

  async function loadDay(day) {
    var token = ++loadToken;
    showBanner("");
    try {
      var payload = await loadJson("data/days/" + day + ".json");
      if (token !== loadToken) return;
      prepareDay(payload);
      els.range.textContent = formatDay(day) + " · " + (state.manifest.flight_dates.length) + " days in the snapshot";
    } catch (error) {
      if (token !== loadToken) return;
      if (error.code === 403 || error.code === 404) {
        showBanner("No JSON for " + day + ". Run the map export workflow.");
      } else {
        showBanner(error.message || "Could not load that day.");
      }
    }
  }

  async function boot() {
    bindControls();
    if (typeof L === "undefined") {
      showEmpty("The map library did not load. This page needs cdnjs.cloudflare.com for Leaflet.");
      return;
    }
    initMap();
    try {
      var manifest = await loadJson("data/manifest.json");
      state.manifest = manifest;
      var dates = manifest.flight_dates || [];
      if (!dates.length) {
        showEmpty("The export wrote a manifest with no flight dates. Check that gold/airports Parquet exists for 2026-04-01 through 2026-05-30, then run Dev airports map export again.");
        return;
      }
      var airports = await loadJson("data/airports.json");
      var bounds = [];
      airports.forEach(function (airport) {
        state.airports.set(airport.iata, airport);
        bounds.push([airport.lat, airport.lon]);
      });
      if (bounds.length) {
        state.bounds = L.latLngBounds(bounds);
        map.fitBounds(state.bounds, { paddingTopLeft: [20, 150], paddingBottomRight: [20, 170] });
      }
      var ranked = airports.slice().sort(function (a, b) {
        return (b.total_departures - a.total_departures) || a.iata.localeCompare(b.iata);
      });
      ranked.forEach(function (airport) {
        var option = document.createElement("option");
        option.value = airport.iata;
        option.textContent = airport.iata + " · " + airport.city;
        els.hub.appendChild(option);
      });
      dates.forEach(function (day) {
        var option = document.createElement("option");
        option.value = day;
        option.textContent = day;
        els.date.appendChild(option);
      });
      els.date.disabled = false;
      els.scrub.disabled = false;
      els.play.disabled = false;
      var summary = manifest.summary || {};
      var first = dates[0];
      var last = dates[dates.length - 1];
      els.range.textContent = formatDay(first) + " – " + formatDay(last) + " · " + formatCount(summary.total_flights) + " flights";
      hideEmpty();
      await loadDay(dates[0]);
    } catch (error) {
      if (error.code === 403 || error.code === 404) {
        showEmpty();
        els.range.textContent = "Snapshot not exported";
        return;
      }
      showEmpty("Could not read the snapshot (" + (error.message || "network error") + "). If you are on the CloudFront URL, run Dev airports map export. This page does not invent flights.");
    }
  }

  boot();
})();
