package report

// The page's stylesheet and script. Colors follow the dataviz reference
// palette: eight categorical slots stepped separately for the light and
// dark surfaces, a reserved status palette, hairline grids. Dark values
// apply under prefers-color-scheme unless the reader picked light, and
// always under data-theme="dark".

const pageCSS = `
:root {
  color-scheme: light;
  --page: #f9f9f9; --surface: #ffffff; --surface-2: #f4f5f6; --ink: #191919; --ink-2: #666666; --hair: #e7e7e7; --axis: #c2c2c2;
  --ring: rgba(11,11,11,0.10);
  --s0: #8c8c8c; --s1: #257de0; --s2: #f47230; --s3: #00b894; --s4: #f2a600; --s5: #ee7fac; --s6: #008a17; --s7: #6a4ce2; --s8: #ec4647;
  --good: #0aac23; --warning: #fbb315; --serious: #f18a59; --critical: #dc3c3d;
  --good-ink: #006c10; --warn-ink: #8a5a00; --bad-ink: #b3261e;
  --good-bg: rgba(10,172,35,0.10); --warn-bg: rgba(251,179,21,0.16); --bad-bg: rgba(220,60,61,0.10);
  --wash: 0.10; --area: 0.30;
}
@media (prefers-color-scheme: dark) {
  :root:where(:not([data-theme="light"])) {
    color-scheme: dark;
    --page: #0b0b0b; --surface: #191919; --surface-2: #212121; --ink: #efefef; --ink-2: #9c9c9c; --hair: #303030; --axis: #474747;
    --ring: rgba(255,255,255,0.10);
    --s0: #7a7a7a; --s1: #338ced; --s2: #e76624; --s3: #00a888; --s4: #d28e05; --s5: #e24d8b; --s6: #0aac23; --s7: #9887ef; --s8: #eb6263;
    --good-ink: #53c556; --warn-ink: #fbb315; --bad-ink: #ff8a80;
    --good-bg: rgba(10,172,35,0.16); --warn-bg: rgba(251,179,21,0.14); --bad-bg: rgba(220,60,61,0.20);
    --wash: 0.16; --area: 0.40;
  }
}
:root[data-theme="dark"] {
  color-scheme: dark;
  --page: #0b0b0b; --surface: #191919; --surface-2: #212121; --ink: #efefef; --ink-2: #9c9c9c; --hair: #303030; --axis: #474747;
  --ring: rgba(255,255,255,0.10);
  --s0: #7a7a7a; --s1: #338ced; --s2: #e76624; --s3: #00a888; --s4: #d28e05; --s5: #e24d8b; --s6: #0aac23; --s7: #9887ef; --s8: #eb6263;
  --good-ink: #53c556; --warn-ink: #fbb315; --bad-ink: #ff8a80;
  --good-bg: rgba(10,172,35,0.16); --warn-bg: rgba(251,179,21,0.14); --bad-bg: rgba(220,60,61,0.20);
  --wash: 0.16; --area: 0.40;
}
* { box-sizing: border-box; }
html { scroll-padding-top: 56px; }
body { margin: 0; background: var(--page); color: var(--ink); font: 14px/1.45 system-ui, -apple-system, "Segoe UI", Roboto, sans-serif; }
main { max-width: 1320px; margin: 0 auto; padding: 20px 24px 48px; }
h1 { font-size: 26px; margin: 6px 0 0; font-weight: 650; letter-spacing: -0.015em; }
h2 { font-size: 18px; margin: 36px 0 10px; font-weight: 650; letter-spacing: -0.01em; }
h3, .h3 { font-size: 14px; margin: 0 0 2px; font-weight: 620; }
h4 { font-size: 12px; margin: 14px 0 6px; font-weight: 620; color: var(--ink-2); text-transform: uppercase; letter-spacing: 0.05em; }
.sub-h { margin: 22px 0 2px; }
p { margin: 0; }
.mono, .mono-title { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 0.92em; }
.desc { color: var(--ink-2); font-size: 12.5px; margin-bottom: 8px; }
.sub { color: var(--ink-2); font-size: 12px; font-weight: 400; }
.prose { color: var(--ink); font-size: 13px; line-height: 1.55; }
a { color: inherit; }

.topbar { position: sticky; top: 0; z-index: 5; display: flex; align-items: center; gap: 2px; padding: 8px 24px; background: color-mix(in srgb, var(--surface) 88%, transparent); backdrop-filter: blur(8px); border-bottom: 1px solid var(--hair); font-size: 13px; overflow-x: auto; white-space: nowrap; }
.topbar .brand { font-weight: 700; letter-spacing: -0.01em; margin-right: 14px; }
.topbar a { text-decoration: none; color: var(--ink-2); padding: 4px 10px; border-radius: 6px; }
.topbar a:hover { background: var(--surface-2); color: var(--ink); }
.theme { margin-left: auto; font: inherit; font-size: 12.5px; color: var(--ink); background: var(--surface-2); border: 1px solid var(--hair); border-radius: 6px; padding: 4px 10px; cursor: pointer; }

.hero { display: grid; grid-template-columns: minmax(0, 1.6fr) minmax(280px, 1fr); gap: 20px 32px; padding: 22px 24px; background: var(--surface); border: 1px solid var(--hair); border-left: 6px solid var(--st); border-radius: 12px; }
.v-pass { --st: var(--good); --st-ink: var(--good-ink); --st-bg: var(--good-bg); }
.v-fail, .v-error { --st: var(--critical); --st-ink: var(--bad-ink); --st-bg: var(--bad-bg); }
.v-invalid { --st: var(--warning); --st-ink: var(--warn-ink); --st-bg: var(--warn-bg); }
.verdict-row { display: flex; align-items: center; gap: 12px; }
.verdict { display: inline-flex; align-items: center; gap: 8px; padding: 5px 14px 5px 10px; border-radius: 999px; font-weight: 750; font-size: 15px; letter-spacing: 0.06em; color: var(--st-ink); background: var(--st-bg); }
.verdict-icon { display: inline-grid; place-items: center; width: 20px; height: 20px; border-radius: 50%; background: var(--st); color: #fff; font-size: 12px; letter-spacing: 0; }
.v-invalid .verdict-icon { color: #0b0b0b; }
.exit { color: var(--ink-2); font-size: 12px; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
.headline { margin-top: 6px; color: var(--ink-2); font-size: 14.5px; }
ol.reasons { list-style: none; margin: 14px 0 0; padding: 0; display: grid; gap: 6px; }
ol.reasons li { display: flex; gap: 8px; align-items: baseline; padding: 7px 10px; border-radius: 8px; background: var(--surface-2); font-size: 13.5px; }
.r-icon { flex: none; display: inline-grid; place-items: center; width: 18px; height: 18px; border-radius: 50%; font-size: 11px; font-weight: 700; color: #fff; transform: translateY(3px); }
.r-sev { flex: none; font-size: 11px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.05em; min-width: 56px; }
.r-invalid .r-icon { background: var(--warning); color: #0b0b0b; } .r-invalid .r-sev { color: var(--warn-ink); }
.r-fail .r-icon, .r-error .r-icon { background: var(--critical); } .r-fail .r-sev, .r-error .r-sev { color: var(--bad-ink); }
.r-warn .r-icon { background: var(--s0); } .r-warn .r-sev { color: var(--ink-2); }
dl.meta { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 10px 20px; margin: 0; align-content: start; padding-left: 24px; border-left: 1px solid var(--hair); }
dl.meta dt, .stats dt { font-size: 11px; color: var(--ink-2); text-transform: uppercase; letter-spacing: 0.06em; }
dl.meta dd { margin: 1px 0 0; font-weight: 560; overflow-wrap: anywhere; font-size: 13.5px; }

.tiles { display: grid; grid-template-columns: repeat(var(--cols, 6), minmax(0, 1fr)); gap: 12px; margin-top: 16px; }
.tile { position: relative; background: var(--surface); border: 1px solid var(--hair); border-radius: 12px; padding: 12px 14px 10px; min-height: 112px; overflow: hidden; }
.tile .label { font-size: 12px; color: var(--ink-2); }
.tile .value { font-size: 26px; font-weight: 650; letter-spacing: -0.02em; margin-top: 2px; white-space: nowrap; }
.tile .note { font-size: 11.5px; color: var(--ink-2); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.tile.bad .value { color: var(--bad-ink); }
.tile.apdex-good .value { color: var(--good-ink); } .tile.apdex-warn .value { color: var(--warn-ink); } .tile.apdex-bad .value { color: var(--bad-ink); }
.sparkwrap { margin-top: 6px; height: 30px; }
svg.spark { width: 100%; height: 30px; display: block; overflow: visible; }
.spark-line { fill: none; stroke: var(--s1); stroke-width: 1.5; stroke-linejoin: round; vector-effect: non-scaling-stroke; }
.spark-area { fill: var(--s1); opacity: var(--wash); }
.spark-dot { fill: var(--s1); stroke: var(--surface); stroke-width: 1.5; vector-effect: non-scaling-stroke; }
td svg.spark { width: 84px; height: 22px; }

.grid2 { display: grid; grid-template-columns: repeat(auto-fill, minmax(min(100%, 520px), 1fr)); gap: 16px; }
.grid3 { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(100%, 340px), 1fr)); gap: 16px; }
.multiples { display: grid; grid-template-columns: repeat(auto-fill, minmax(min(100%, 290px), 1fr)); gap: 12px; }
.card { background: var(--surface); border: 1px solid var(--hair); border-radius: 12px; padding: 14px 16px; min-width: 0; margin: 0; break-inside: avoid; }
.gap-top, .card.gap-top { margin-top: 16px; }
.chart-card figcaption { margin-bottom: 4px; }
.chart-card.small { padding: 10px 12px; }
.chart-card.small .desc { margin-bottom: 2px; font-size: 11.5px; }
.mono-title { font-size: 12.5px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.stack-rows { display: grid; gap: 2px; }
.stack-rows { gap: 10px; margin-top: 6px; }
.stack-label { margin: 0 0 2px 58px; }
.stack svg.chart { max-width: none !important; }

table { border-collapse: collapse; width: 100%; font-variant-numeric: tabular-nums; }
.scroll { overflow-x: auto; }
th, td { padding: 7px 10px; border-bottom: 1px solid var(--hair); text-align: right; white-space: nowrap; }
th { font-size: 11px; font-weight: 600; color: var(--ink-2); text-transform: uppercase; letter-spacing: 0.05em; vertical-align: bottom; }
th.l, td.l { text-align: left; }
/* A long label wraps instead of pushing the last columns out of the card. */
td.wrap { white-space: normal; overflow-wrap: anywhere; min-width: 10em; }
#scenarios th, #scenarios td { padding: 7px 5px; }
#scenarios th { letter-spacing: 0.02em; }
tbody tr:last-child td { border-bottom: 0; }
table.data tbody tr:hover td { background: var(--surface-2); }
th[data-sort] { cursor: pointer; user-select: none; }
th[data-sort]:hover { color: var(--ink); }
th[aria-sort="ascending"]::after { content: " ▲"; font-size: 9px; }
th[aria-sort="descending"]::after { content: " ▼"; font-size: 9px; }
td.bad, span.bad { color: var(--bad-ink); font-weight: 600; }
td.em { font-weight: 620; }
.badge { display: inline-flex; align-items: center; gap: 4px; padding: 1px 9px; border-radius: 999px; font-size: 12px; font-weight: 650; }
.badge.pass { color: var(--good-ink); background: var(--good-bg); }
.badge.fail { color: var(--bad-ink); background: var(--bad-bg); }
.badge.pass::before { content: "✓"; }
.badge.fail::before { content: "✗"; }
.nowrap { white-space: nowrap; }
.muted { color: var(--ink-2); font-size: 12px; font-weight: 400; }
.budget { width: 120px; height: 6px; border-radius: 3px; background: var(--bad-bg); margin: 2px 0 3px; overflow: hidden; }
.budget-fill { height: 100%; border-radius: 3px; background: var(--good); }
.budget-fill.warn { background: var(--warning); } .budget-fill.bad { background: var(--critical); }
.apdex.good { color: var(--good-ink); } .apdex.warn { color: var(--warn-ink); } .apdex.bad { color: var(--bad-ink); }
.state.ok { color: var(--good-ink); } .state.bad { color: var(--bad-ink); font-weight: 600; }

table.bars td { padding: 5px 6px; border-bottom: 0; }
table.bars td.name { max-width: 300px; overflow: hidden; text-overflow: ellipsis; }
table.bars td.barcell { width: 40%; }
table.bars td.num { width: 1%; }
.meter { display: inline-block; vertical-align: middle; width: 100%; min-width: 60px; height: 8px; border-radius: 4px; background: var(--surface-2); box-shadow: inset 0 0 0 1px var(--hair); overflow: hidden; }
td .meter { width: 90px; }
table.bars .meter { width: 100%; }
.meter.wide { width: 100%; height: 10px; border-radius: 5px; }
.meter .fill { display: block; height: 100%; border-radius: 4px; background: var(--s0); }
.fill.st-bad { background: var(--critical); } .fill.st-split { background: var(--good); border-radius: 4px 0 0 4px; }
.meter:has(.st-split) { background: var(--critical); box-shadow: none; } .fill.st-ok { background: var(--good); } .fill.st-warn { background: var(--warning); } .fill.st-neutral { background: var(--s1); }
.gauge { display: grid; gap: 4px; margin-top: 6px; }

.stats { display: flex; flex-wrap: wrap; gap: 8px 22px; margin: 0 0 12px; padding: 10px 14px; background: var(--surface); border: 1px solid var(--hair); border-radius: 10px; }
.stats.compact { padding: 0; border: 0; background: none; margin: 0 0 4px; }
.stats dd { margin: 0; font-weight: 620; font-variant-numeric: tabular-nums; }
.controls { display: flex; align-items: center; gap: 8px; margin: 0 0 10px; font-size: 13px; color: var(--ink-2); }
select, input[type="search"] { font: inherit; font-size: 13px; color: var(--ink); background: var(--surface); border: 1px solid var(--axis); border-radius: 6px; padding: 5px 8px; min-width: 220px; }

.trust { display: block; border-left: 6px solid var(--st); }
.t-yes { --st: var(--good); } .t-no { --st: var(--critical); } .t-unknown { --st: var(--s0); }
.trust-head { display: flex; gap: 12px; align-items: flex-start; }
.trust-head p { color: var(--ink-2); margin-top: 2px; }
.trust-icon { flex: none; display: grid; place-items: center; width: 26px; height: 26px; border-radius: 50%; background: var(--st); color: #fff; font-weight: 700; }

.card > ul.legend { padding-left: 0; }
.segbar { display: flex; gap: 2px; height: 28px; margin: 6px 0 4px; }
.seg { display: flex; align-items: center; min-width: 2px; border-radius: 4px; background: var(--s0); color: #fff; font-size: 12px; font-weight: 600; padding: 0 8px; overflow: hidden; white-space: nowrap; }
.seg.s4 { color: #0b0b0b; }
.seg.s1 { background: var(--s1); } .seg.s2 { background: var(--s2); } .seg.s3 { background: var(--s3); } .seg.s4 { background: var(--s4); }
.seg.s5 { background: var(--s5); } .seg.s6 { background: var(--s6); } .seg.s7 { background: var(--s7); } .seg.s8 { background: var(--s8); }

svg.chart { width: 100%; height: auto; display: block; overflow: visible; }
svg.chart:focus { outline: none; }
svg.chart:focus-visible { outline: 2px solid var(--s1); outline-offset: 2px; border-radius: 4px; }
svg.chart .grid line { stroke: var(--hair); stroke-width: 1; }
svg.chart .axis { stroke: var(--axis); stroke-width: 1; }
svg.chart text { fill: var(--ink-2); font-size: 11px; font-variant-numeric: tabular-nums; }
svg.chart.small text { font-size: 10.5px; }
svg.chart .ytick text { text-anchor: end; }
svg.chart .xtick text { text-anchor: middle; }
svg.chart .line { fill: none; stroke-width: 2; stroke-linejoin: round; stroke-linecap: round; }
svg.chart .line.thin { stroke-width: 1.25; stroke-dasharray: 2 3; }
svg.chart .band { stroke: none; opacity: var(--wash); }
svg.chart .area { stroke: none; opacity: var(--area); }
svg.chart .riser { stroke-width: 1.5; stroke-dasharray: 2 3; }
.riser.s0 { stroke: var(--s0); } .riser.s1 { stroke: var(--s1); } .riser.s2 { stroke: var(--s2); } .riser.s3 { stroke: var(--s3); } .riser.s4 { stroke: var(--s4); }
.riser.s5 { stroke: var(--s5); } .riser.s6 { stroke: var(--s6); } .riser.s7 { stroke: var(--s7); } .riser.s8 { stroke: var(--s8); }
svg.chart .ref { stroke: var(--ink-2); stroke-width: 1.5; stroke-dasharray: 6 4; }
svg.chart text.reflabel { text-anchor: end; font-size: 10.5px; font-weight: 600; paint-order: stroke; stroke: var(--surface); stroke-width: 3px; }
svg.chart text.reflabel.start { text-anchor: start; }
svg.chart .xh { stroke: var(--ink-2); stroke-width: 1; visibility: hidden; pointer-events: none; }
svg.chart .xh.on { visibility: visible; }
svg.chart .dot.ring, .xh-dots circle { stroke: var(--surface); stroke-width: 2; }
svg.chart .bar:hover, svg.chart .bar:focus { opacity: 0.75; outline: none; }
.line.s0 { stroke: var(--s0); } .line.s1 { stroke: var(--s1); } .line.s2 { stroke: var(--s2); } .line.s3 { stroke: var(--s3); } .line.s4 { stroke: var(--s4); }
.line.s5 { stroke: var(--s5); } .line.s6 { stroke: var(--s6); } .line.s7 { stroke: var(--s7); } .line.s8 { stroke: var(--s8); }
.s0:not(.line):not(.seg) { fill: var(--s0); background: var(--s0); }
.s1:not(.line):not(.seg) { fill: var(--s1); background: var(--s1); } .s2:not(.line):not(.seg) { fill: var(--s2); background: var(--s2); }
.s3:not(.line):not(.seg) { fill: var(--s3); background: var(--s3); } .s4:not(.line):not(.seg) { fill: var(--s4); background: var(--s4); }
.s5:not(.line):not(.seg) { fill: var(--s5); background: var(--s5); } .s6:not(.line):not(.seg) { fill: var(--s6); background: var(--s6); }
.s7:not(.line):not(.seg) { fill: var(--s7); background: var(--s7); } .s8:not(.line):not(.seg) { fill: var(--s8); background: var(--s8); }
ul.legend { list-style: none; display: flex; flex-wrap: wrap; gap: 4px 14px; margin: 6px 0 0; padding: 0 0 0 58px; font-size: 12px; color: var(--ink-2); }
ul.legend li, .inline-legend > span { display: inline-flex; align-items: center; gap: 6px; }
.inline-legend { display: inline-flex; gap: 12px; margin-left: 8px; }
.key { display: inline-block; width: 14px; height: 3px; border-radius: 2px; flex: none; }
.key.sq { width: 10px; height: 10px; border-radius: 3px; }
.key.ref { background: none !important; border-top: 2px dashed var(--ink-2); height: 0; }
.empty { color: var(--ink-2); font-size: 13px; padding: 20px 0; text-align: center; }
svg.chart.phases text.plabel { text-anchor: end; fill: var(--ink); font-size: 11.5px; }
svg.chart.phases text.ptotal { font-weight: 600; }
svg.chart .pseg { stroke: var(--surface); stroke-width: 1; }
.hint { display: flex; gap: 8px; align-items: baseline; margin: 0 0 10px; padding: 8px 12px; border-radius: 8px; background: var(--warn-bg); font-size: 13px; }
.hint-icon { flex: none; display: inline-grid; place-items: center; width: 18px; height: 18px; border-radius: 50%; background: var(--warning); color: #0b0b0b; font-size: 11px; font-weight: 700; transform: translateY(3px); }
details.phase-step { border-top: 1px solid var(--hair); padding: 6px 0; }
details.phase-step > summary { cursor: pointer; padding: 2px 0; }
details.phase-step[open] > summary { margin-bottom: 4px; }
.notes { margin-top: 10px; color: var(--ink-2); font-size: 12.5px; }
footer { margin-top: 40px; color: var(--ink-2); font-size: 12px; }

.tip { position: fixed; z-index: 10; pointer-events: none; min-width: 140px; max-width: 320px; background: var(--surface); color: var(--ink); border: 1px solid var(--hair); box-shadow: 0 6px 24px rgba(0,0,0,0.18); border-radius: 8px; padding: 8px 10px; font-size: 12px; font-variant-numeric: tabular-nums; white-space: pre-line; }
.tip .t-head { color: var(--ink-2); margin-bottom: 4px; }
.tip .t-row { display: flex; align-items: center; gap: 8px; }
.tip .t-row b { font-weight: 650; min-width: 64px; }
.tip .t-row span.n { color: var(--ink-2); }

@media (max-width: 1180px) { .tiles { grid-template-columns: repeat(auto-fill, minmax(160px, 1fr)); } }
@media (max-width: 900px) {
  main { padding: 14px; }
  .hero { grid-template-columns: 1fr; }
  dl.meta { padding-left: 0; border-left: 0; border-top: 1px solid var(--hair); padding-top: 12px; }
}
@media print {
  :root, :root[data-theme="dark"] { color-scheme: light; --page: #fff; --surface: #fff; --surface-2: #f4f4f4; --ink: #000; --ink-2: #444; --hair: #d0d0d0; --axis: #999;
    --s0: #8c8c8c; --s1: #257de0; --s2: #f47230; --s3: #00b894; --s4: #f2a600; --s5: #ee7fac; --s6: #008a17; --s7: #6a4ce2; --s8: #ec4647;
    --good-ink: #006c10; --warn-ink: #8a5a00; --bad-ink: #b3261e; --wash: 0.10; --area: 0.30; }
  body { font-size: 11px; }
  main { max-width: none; padding: 0; }
  .topbar, .theme, .controls, .tip, svg .xh, .xh-dots { display: none !important; }
  .dist-panel[hidden] { display: block !important; }
  .grid2, .grid3 { grid-template-columns: 1fr 1fr; }
  .multiples { grid-template-columns: repeat(3, 1fr); }
  h2 { break-after: avoid; }
  .card, .tile, .hero { break-inside: avoid; box-shadow: none; }
  .scroll { overflow: visible; }
}
@media (forced-colors: active) {
  svg.chart .line { stroke: CanvasText; } .key, .meter .fill, .seg { background: CanvasText; forced-color-adjust: none; }
}
@media (prefers-reduced-motion: no-preference) { .topbar a { transition: background 0.12s; } }
`

const pageJS = `(function () {
  "use strict";
  var root = document.documentElement, doc = document;
  // Theme: follow the system until the reader picks one.
  var btn = doc.getElementById("theme-toggle");
  function dark() {
    var t = root.getAttribute("data-theme");
    if (t) return t === "dark";
    return window.matchMedia && matchMedia("(prefers-color-scheme: dark)").matches;
  }
  function label() { if (btn) btn.textContent = dark() ? "Light theme" : "Dark theme"; }
  try { var saved = localStorage.getItem("pf-theme"); if (saved) root.setAttribute("data-theme", saved); } catch (e) {}
  if (btn) {
    btn.hidden = false; label();
    btn.addEventListener("click", function () {
      var t = dark() ? "light" : "dark";
      root.setAttribute("data-theme", t);
      try { localStorage.setItem("pf-theme", t); } catch (e) {}
      label();
    });
  }

  var D = { xs: [], charts: {} };
  try { D = JSON.parse(doc.getElementById("pf-data").textContent); } catch (e) {}
  var tip = doc.getElementById("tip");

  function group(n) { return String(Math.round(n)).replace(/\B(?=(\d{3})+(?!\d))/g, ","); }
  function trim(s) { return s.indexOf(".") < 0 ? s : s.replace(/0+$/, "").replace(/\.$/, ""); }
  function num(v) {
    var a = Math.abs(v);
    if (a === 0) return "0";
    if (a >= 1000) return group(v);
    if (a >= 100) return trim(v.toFixed(1));
    if (a >= 1) return trim(v.toFixed(2));
    if (a >= 0.001) return trim(v.toFixed(3));
    return "<0.001";
  }
  function ms(v) {
    var a = Math.abs(v);
    if (a === 0) return "0 ms";
    if (a < 0.01) return "<0.01 ms";
    if (a < 10) return trim(v.toFixed(2)) + " ms";
    if (a < 100) return trim(v.toFixed(1)) + " ms";
    return group(v) + " ms";
  }
  function bytes(v) {
    var u = ["B", "kB", "MB", "GB", "TB"], i = 0;
    while (Math.abs(v) >= 1000 && i < u.length - 1) { v /= 1000; i++; }
    return (i ? trim(v.toFixed(Math.abs(v) < 10 ? 2 : 1)) : String(Math.round(v))) + " " + u[i];
  }
  function fmt(u, v) {
    if (v === null || v === undefined) return "no data";
    if (u === "ms") return ms(v);
    if (u === "rate") return num(v) + "/s";
    if (u === "bytes") return bytes(v) + "/s";
    return num(v);
  }
  function clock(s) {
    var t = Math.max(0, Math.round(s));
    function p(n) { return n < 10 ? "0" + n : String(n); }
    if (t < 60) return t + "s";
    if (t >= 3600) return Math.floor(t / 3600) + ":" + p(Math.floor(t % 3600 / 60)) + ":" + p(t % 60);
    return Math.floor(t / 60) + ":" + p(t % 60);
  }

  function place(x, y) {
    var r = tip.getBoundingClientRect(), w = window.innerWidth, h = window.innerHeight;
    var left = x + 16, top = y + 14;
    if (left + r.width > w - 8) left = x - r.width - 16;
    if (top + r.height > h - 8) top = y - r.height - 14;
    tip.style.left = Math.max(8, left) + "px";
    tip.style.top = Math.max(8, top) + "px";
  }
  function el(tag, cls, text) {
    var e = doc.createElement(tag);
    if (cls) e.className = cls;
    if (text !== undefined) e.textContent = text;
    return e;
  }

  // Synchronized crosshair across every time chart.
  var charts = [].slice.call(doc.querySelectorAll("svg[data-tc]"));
  var NS = charts.length ? charts[0].namespaceURI : "";
  function geom(svg) {
    var cd = D.charts[svg.getAttribute("data-tc")];
    if (!cd) return null;
    return { cd: cd, span: parseFloat(svg.getAttribute("data-span")) || 1, pw: cd.w - cd.pad[0] - cd.pad[1], ph: cd.h - cd.pad[2] - cd.pad[3] };
  }
  function nearest(x) {
    var xs = D.xs, best = 0, d = Infinity;
    for (var i = 0; i < xs.length; i++) { var e = Math.abs(xs[i] - x); if (e < d) { d = e; best = i; } }
    return best;
  }
  function show(i) {
    charts.forEach(function (svg) {
      var g = geom(svg); if (!g) return;
      var x = g.cd.pad[0] + g.pw * D.xs[i] / g.span;
      var line = svg.querySelector(".xh"), dots = svg.querySelector(".xh-dots");
      line.setAttribute("x1", x); line.setAttribute("x2", x); line.classList.add("on");
      while (dots.firstChild) dots.removeChild(dots.firstChild);
      g.cd.s.forEach(function (s) {
        var v = s.v[i];
        if (v === null || v === undefined) return;
        var c = doc.createElementNS(NS, "circle");
        c.setAttribute("cx", x);
        c.setAttribute("cy", g.cd.pad[2] + g.ph * (1 - Math.min(v, g.cd.top * 1.02) / g.cd.top));
        c.setAttribute("r", 4);
        c.setAttribute("class", "s" + (s.c > 0 ? ((s.c - 1) % 8 + 1) : 0));
        dots.appendChild(c);
      });
    });
  }
  function hide() {
    charts.forEach(function (svg) {
      var l = svg.querySelector(".xh"); if (l) l.classList.remove("on");
      var d = svg.querySelector(".xh-dots"); if (d) while (d.firstChild) d.removeChild(d.firstChild);
    });
    tip.hidden = true;
  }
  function tipFor(svg, i, cx, cy) {
    var g = geom(svg); if (!g) return;
    tip.textContent = "";
    var head = el("div", "t-head", "at " + clock(D.xs[i]));
    tip.appendChild(head);
    var rows = g.cd.s.slice();
    if (g.cd.st) rows.reverse();
    rows.forEach(function (s, k) {
      var v = s.v[i];
      if (g.cd.st && v !== null) {
        var idx = g.cd.s.indexOf(s), below = idx > 0 ? g.cd.s[idx - 1].v[i] : 0;
        v = v - (below || 0);
      }
      var r = el("div", "t-row");
      var key = el("span", "key s" + (s.c > 0 ? ((s.c - 1) % 8 + 1) : 0));
      r.appendChild(key);
      r.appendChild(el("b", "", fmt(g.cd.u, v)));
      r.appendChild(el("span", "n", s.n));
      tip.appendChild(r);
    });
    tip.hidden = false;
    place(cx, cy);
  }
  charts.forEach(function (svg) {
    var cur = -1;
    svg.setAttribute("tabindex", "0");
    function at(e) {
      var g = geom(svg); if (!g) return -1;
      var r = svg.getBoundingClientRect();
      var vx = (e.clientX - r.left) / r.width * g.cd.w;
      var x = (vx - g.cd.pad[0]) / g.pw * g.span;
      if (x < -g.span * 0.02 || x > g.span * 1.02) return -1;
      return nearest(x);
    }
    svg.addEventListener("pointermove", function (e) {
      var i = at(e);
      if (i < 0) { hide(); return; }
      cur = i; show(i); tipFor(svg, i, e.clientX, e.clientY);
    });
    svg.addEventListener("pointerleave", hide);
    svg.addEventListener("blur", hide);
    svg.addEventListener("keydown", function (e) {
      if (e.key !== "ArrowLeft" && e.key !== "ArrowRight") return;
      e.preventDefault();
      if (cur < 0) cur = 0; else cur = Math.max(0, Math.min(D.xs.length - 1, cur + (e.key === "ArrowRight" ? 1 : -1)));
      show(cur);
      var r = svg.getBoundingClientRect(), g = geom(svg);
      tipFor(svg, cur, r.left + r.width * (g.cd.pad[0] + g.pw * D.xs[cur] / g.span) / g.cd.w, r.top + 20);
    });
  });

  // Plain tooltips for bars, markers and segments.
  [].forEach.call(doc.querySelectorAll("[data-tip]"), function (n) {
    function on(e) {
      tip.textContent = n.getAttribute("data-tip");
      tip.hidden = false;
      var r = n.getBoundingClientRect();
      place(e && e.clientX !== undefined ? e.clientX : r.right, e && e.clientY !== undefined ? e.clientY : r.top);
    }
    n.addEventListener("pointermove", on);
    n.addEventListener("focus", function () { on(); });
    n.addEventListener("pointerleave", function () { tip.hidden = true; });
    n.addEventListener("blur", function () { tip.hidden = true; });
  });

  // Sortable tables.
  [].forEach.call(doc.querySelectorAll("table.data"), function (table) {
    var ths = table.querySelectorAll("th[data-sort]");
    [].forEach.call(ths, function (th) {
      th.setAttribute("tabindex", "0");
      th.setAttribute("role", "button");
      function sort() {
        var i = +th.getAttribute("data-sort");
        var asc = th.getAttribute("aria-sort") !== "ascending";
        [].forEach.call(ths, function (o) { o.removeAttribute("aria-sort"); });
        th.setAttribute("aria-sort", asc ? "ascending" : "descending");
        var body = table.tBodies[0], rows = [].slice.call(body.rows);
        function key(r) {
          var c = r.cells[i]; if (!c) return "";
          var v = c.getAttribute("data-v");
          if (v === null) return c.textContent === "—" ? null : c.textContent.trim().toLowerCase();
          var f = parseFloat(v);
          return isNaN(f) ? v.toLowerCase() : f;
        }
        rows.sort(function (a, b) {
          var x = key(a), y = key(b);
          if (x === null && y === null) return 0;
          if (x === null) return 1;
          if (y === null) return -1;
          var c = (typeof x === "number" && typeof y === "number") ? x - y : String(x).localeCompare(String(y));
          return asc ? c : -c;
        });
        rows.forEach(function (r) { body.appendChild(r); });
      }
      th.addEventListener("click", sort);
      th.addEventListener("keydown", function (e) { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); sort(); } });
    });
  });

  // Filter boxes.
  [].forEach.call(doc.querySelectorAll("input[data-filter]"), function (input) {
    var table = doc.getElementById(input.getAttribute("data-filter"));
    if (!table) return;
    input.disabled = false;
    input.addEventListener("input", function () {
      var q = input.value.trim().toLowerCase();
      [].forEach.call(table.tBodies[0].rows, function (r) {
        r.hidden = q !== "" && r.cells[0].textContent.toLowerCase().indexOf(q) < 0;
      });
    });
  });

  // Distribution picker.
  var sel = doc.getElementById("dist-select");
  if (sel) {
    sel.disabled = false;
    sel.addEventListener("change", function () {
      [].forEach.call(doc.querySelectorAll(".dist-panel"), function (p) { p.hidden = p.id !== sel.value; });
    });
  }
})();
`
