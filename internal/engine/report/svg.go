package report

import (
	"encoding/json"
	"fmt"
	"html"
	"html/template"
	"math"
	"slices"
	"strconv"
	"strings"
)

// Charts are drawn here, in Go, as inline SVG: every chart renders with no
// script, prints as vectors, and can be tested. The page's small script
// only adds the synchronized crosshair and tooltips on top, from the data
// each time chart registers in a chartSet. Colors come from CSS custom
// properties (--s1..--s8), so the light and dark themes restyle every
// chart in one place.

// point is one sample of a series. NaN Y is a gap.
type point struct{ X, Y float64 }

// yKind picks the y-axis tick and tooltip format.
type yKind int

const (
	yRate  yKind = iota // per second
	yMs                 // milliseconds
	yCount              // plain number
	yBytes              // bytes per second
)

func (k yKind) code() string {
	return [...]string{"rate", "ms", "count", "bytes"}[k]
}

func (k yKind) tick(v float64) string {
	switch k {
	case yMs:
		return niceTick(v) + " ms"
	case yRate:
		return compact(v) + "/s"
	case yBytes:
		return strings.ReplaceAll(fmtBytes(v), " ", "") + "/s"
	}
	return compact(v)
}

// compact formats an axis number: in full under 10,000, then 10K, 1.5M.
func compact(v float64) string {
	a := math.Abs(v)
	switch {
	case a >= 1e6:
		return trimZeros(strconv.FormatFloat(v/1e6, 'f', 1, 64)) + "M"
	case a >= 1e4:
		return trimZeros(strconv.FormatFloat(v/1e3, 'f', 1, 64)) + "K"
	}
	return niceTick(v)
}

func niceTick(v float64) string {
	switch a := math.Abs(v); {
	case a == 0:
		return "0"
	case a >= 1000:
		return group(int64(math.Round(v)))
	case a >= 10:
		return trimZeros(strconv.FormatFloat(v, 'f', 0, 64))
	case a >= 1:
		return trimZeros(strconv.FormatFloat(v, 'f', 1, 64))
	default:
		return trimZeros(strconv.FormatFloat(v, 'f', 3, 64))
	}
}

// niceScale returns a rounded axis maximum and tick step covering max.
func niceScale(max float64, ticks int) (top, step float64) {
	if !(max > 0) || math.IsInf(max, 0) {
		return 1, 0.25
	}
	raw := max / float64(ticks)
	mag := math.Pow(10, math.Floor(math.Log10(raw)))
	for _, m := range []float64{1, 2, 2.5, 5, 10} {
		step = m * mag
		if step >= raw {
			break
		}
	}
	top = math.Ceil(max/step) * step
	if top < max {
		top += step
	}
	return top, step
}

// niceTimeStep picks an x tick step in seconds for a span.
func niceTimeStep(span, maxTicks float64) float64 {
	for _, s := range []float64{1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 14400} {
		if span/s <= maxTicks {
			return s
		}
	}
	return 28800
}

// chartSize is a chart's viewBox and plot padding. Every time chart of
// one size shares its padding, so a time maps to the same fraction of the
// width in each and the crosshair lines up across charts.
type chartSize struct {
	w, h, l, r, t, b float64
	compact          bool
}

var (
	sizeFull  = chartSize{w: 600, h: 230, l: 58, r: 18, t: 14, b: 26}
	sizeSmall = chartSize{w: 300, h: 150, l: 46, r: 10, t: 12, b: 22, compact: true}
	// sizeWide rows stack in a full-width card, sharing one time axis.
	sizeWide     = chartSize{w: 1200, h: 130, l: 58, r: 18, t: 10, b: 8}
	sizeWideAxis = chartSize{w: 1200, h: 150, l: 58, r: 18, t: 10, b: 26}
)

func (c chartSize) plotW() float64 { return c.w - c.l - c.r }
func (c chartSize) plotH() float64 { return c.h - c.t - c.b }

// svgOpen starts an svg element whose rendered width is capped near its
// viewBox width, so text never scales up past ~1.2x on a wide layout.
func svgOpen(b *strings.Builder, class, id, label string, c chartSize, extra string) {
	fmt.Fprintf(b, `<svg class="%s" id="%s" viewBox="0 0 %g %g" width="%g" height="%g" style="max-width:%gpx" role="img" aria-label="%s"%s>`,
		class, html.EscapeString(id), c.w, c.h, c.w, c.h, math.Round(c.w*1.25), html.EscapeString(label), extra)
	fmt.Fprintf(b, `<title>%s</title>`, html.EscapeString(label))
}

// tseries is one series of a time chart, one value per timeline bucket.
type tseries struct {
	Name string
	// Slot is the categorical color slot 1..8; 0 draws in the secondary ink.
	Slot   int
	Values []float64
	// Dashed draws a thinner, dashed line (for a de-emphasized max).
	Thin bool
}

// refLine is a threshold drawn as a dashed horizontal line from From to To
// seconds (To zero: the end of the axis).
type refLine struct {
	Y        float64
	Label    string
	From, To float64
}

// timeSpec describes one time chart.
type timeSpec struct {
	ID, Label string
	Size      chartSize
	Kind      yKind
	Series    []tseries
	Stacked   bool
	// Band shades between two series (indexes), e.g. p50..p99.
	Band   *[2]int
	Limits []refLine
	// ClipSeries, when non-zero, is a series (such as max) left out of the
	// y scale when it would flatten the rest; it is clipped at the top.
	ClipSeries int
	NoLegend   bool
	// YMax is a minimum axis top, so small multiples share a scale.
	YMax float64
	// HideX leaves out the time tick labels (a row above another chart).
	HideX bool
}

// chartData is what the page script needs to show a time chart's values.
type chartData struct {
	Unit    string    `json:"u"`
	Stacked bool      `json:"st,omitempty"`
	Top     float64   `json:"top"`
	Pad     []float64 `json:"pad"`
	W       float64   `json:"w"`
	H       float64   `json:"h"`
	Series  []seriesJ `json:"s"`
}

type seriesJ struct {
	Name string `json:"n"`
	Slot int    `json:"c"`
	V    nums   `json:"v"`
}

// nums marshals NaN as null and rounds to four significant digits.
type nums []float64

func (n nums) MarshalJSON() ([]byte, error) {
	var b strings.Builder
	b.WriteByte('[')
	for i, v := range n {
		if i > 0 {
			b.WriteByte(',')
		}
		if math.IsNaN(v) || math.IsInf(v, 0) {
			b.WriteString("null")
			continue
		}
		b.WriteString(strconv.FormatFloat(v, 'g', 4, 64))
	}
	b.WriteByte(']')
	return []byte(b.String()), nil
}

// chartSet draws a page's time charts on one shared x axis and collects
// their data for the script.
type chartSet struct {
	xs   []float64
	span float64
	data map[string]chartData
}

func newChartSet(tl *timeline) *chartSet {
	return &chartSet{xs: tl.xs, span: tl.span, data: map[string]chartData{}}
}

// pageData is the JSON the page script reads.
type pageData struct {
	XS     nums                 `json:"xs"`
	Charts map[string]chartData `json:"charts"`
}

func (cs *chartSet) json() pageData {
	return pageData{XS: nums(cs.xs), Charts: cs.data}
}

func slotClass(slot int) string {
	if slot <= 0 {
		return "s0"
	}
	return "s" + strconv.Itoa((slot-1)%8+1)
}

func emptyChart(msg string) template.HTML {
	return template.HTML(`<p class="empty">` + html.EscapeString(msg) + `</p>`)
}

// time draws a time chart: lines (optionally a shaded band) or stacked
// areas, with dashed threshold lines, on the set's shared x axis.
func (cs *chartSet) time(sp timeSpec) template.HTML {
	c := sp.Size
	xs, span := cs.xs, cs.span
	if len(xs) < 2 || len(sp.Series) == 0 {
		return emptyChart(fmt.Sprintf("Not enough interval data for a time series (the run recorded %d interval).", len(xs)))
	}
	if span <= 0 {
		span = xs[len(xs)-1]
	}
	if span <= 0 {
		span = 1
	}
	plot := plotValues(sp, len(xs))
	ymax, clipped := yExtent(sp, plot)
	ticks := 4
	if c.compact || c.h < 160 {
		ticks = 3
	}
	top, step := niceScale(ymax, ticks)
	sx := func(x float64) float64 { return c.l + c.plotW()*x/span }
	sy := func(y float64) float64 { return c.t + c.plotH()*(1-math.Min(y, top*1.02)/top) }

	var b strings.Builder
	cls := "chart tc"
	if c.compact {
		cls += " small"
	}
	svgOpen(&b, cls, sp.ID, sp.Label, c, fmt.Sprintf(` data-tc="%s" data-span="%g"`, html.EscapeString(sp.ID), span))
	clipID := sp.ID + "-clip"
	fmt.Fprintf(&b, `<defs><clipPath id="%s"><rect x="%g" y="%g" width="%g" height="%g"/></clipPath></defs>`,
		html.EscapeString(clipID), c.l, c.t-1, c.plotW()+1, c.plotH()+1)
	gridAndAxes(&b, c, top, step, span, sp.Kind, sx, sy, !sp.HideX)
	fmt.Fprintf(&b, `<g clip-path="url(#%s)">`, html.EscapeString(clipID))
	if sp.Band != nil {
		lo, hi := plot[sp.Band[0]], plot[sp.Band[1]]
		if d := bandPath(xs, lo, hi, sx, sy); d != "" {
			fmt.Fprintf(&b, `<path class="band %s" d="%s"/>`, slotClass(sp.Series[sp.Band[0]].Slot), d)
		}
	}
	if sp.Stacked {
		for i, p := range slices.Backward(plot) {
			var lower []float64
			if i > 0 {
				lower = plot[i-1]
			} else {
				lower = make([]float64, len(xs))
			}
			fmt.Fprintf(&b, `<path class="area %s" d="%s"/>`, slotClass(sp.Series[i].Slot), bandPath(xs, lower, p, sx, sy))
		}
	}
	// Threshold lines go over areas and under data lines.
	for _, l := range sp.Limits {
		to := l.To
		if to <= 0 || to > span {
			to = span
		}
		y := sy(l.Y)
		fmt.Fprintf(&b, `<line class="ref" x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`, sx(l.From), sx(to), y, y)
	}
	for i, s := range sp.Series {
		d, alone := linePath(xs, plot[i], sx, sy)
		cl := "line " + slotClass(s.Slot)
		if s.Thin {
			cl += " thin"
		}
		if d != "" {
			fmt.Fprintf(&b, `<path class="%s" d="%s"/>`, cl, d)
		}
		for _, p := range alone {
			fmt.Fprintf(&b, `<circle class="dot %s" cx="%.1f" cy="%.1f" r="3"/>`, slotClass(s.Slot), p.X, p.Y)
		}
	}
	b.WriteString(`</g>`)
	for _, l := range sp.Limits {
		to := l.To
		if to <= 0 || to > span {
			to = span
		}
		fmt.Fprintf(&b, `<text class="reflabel" x="%.1f" y="%.1f">%s</text>`, sx(to)-2, sy(l.Y)-4, html.EscapeString(l.Label))
	}
	// The crosshair the script moves; hidden without script.
	fmt.Fprintf(&b, `<line class="xh" x1="0" x2="0" y1="%g" y2="%g"/><g class="xh-dots"></g>`, c.t, c.t+c.plotH())
	b.WriteString(`</svg>`)
	if !sp.NoLegend && (len(sp.Series) > 1 || clipped || sp.Stacked || len(sp.Limits) > 0) {
		timeLegend(&b, sp, clipped)
	}
	cs.data[sp.ID] = timeChartData(sp, plot, top, len(xs))
	return template.HTML(b.String())
}

// plotValues are the y values to draw, one per x: cumulative when the
// chart is stacked (a missing value then counts as zero).
func plotValues(sp timeSpec, n int) [][]float64 {
	plot := make([][]float64, len(sp.Series))
	for i, s := range sp.Series {
		plot[i] = make([]float64, n)
		for j := range n {
			v := math.NaN()
			if j < len(s.Values) {
				v = s.Values[j]
			}
			if sp.Stacked {
				if math.IsNaN(v) {
					v = 0
				}
				if i > 0 {
					v += plot[i-1][j]
				}
			}
			plot[i][j] = v
		}
	}
	return plot
}

// yExtent is the largest value the y axis must show. A ClipSeries that
// would flatten the rest is left out and reported as clipped; a limit
// line a little above the data stretches the axis to show it.
func yExtent(sp timeSpec, plot [][]float64) (ymax float64, clipped bool) {
	for i := range plot {
		if sp.ClipSeries > 0 && i == sp.ClipSeries {
			continue
		}
		if p := peak(plot[i]); p > ymax {
			ymax = p
		}
	}
	if sp.ClipSeries > 0 && sp.ClipSeries < len(plot) {
		if p := peak(plot[sp.ClipSeries]); p > ymax*2.5 {
			ymax *= 1.35
			clipped = true
		} else if p > ymax {
			ymax = p
		}
	}
	ymax = math.Max(ymax, sp.YMax)
	for _, l := range sp.Limits {
		if l.Y > ymax && l.Y < ymax*4 {
			ymax = l.Y * 1.08
		}
	}
	return ymax, clipped
}

// timeLegend writes a time chart's legend: its series, then its limits.
func timeLegend(b *strings.Builder, sp timeSpec, clipped bool) {
	b.WriteString(`<ul class="legend">`)
	for i, s := range sp.Series {
		name := s.Name
		if clipped && i == sp.ClipSeries {
			name += " (clipped at the top)"
		}
		key := "key"
		if sp.Stacked {
			key = "key sq"
		}
		fmt.Fprintf(b, `<li><span class="%s %s"></span>%s</li>`, key, slotClass(s.Slot), html.EscapeString(name))
	}
	for _, l := range sp.Limits {
		fmt.Fprintf(b, `<li><span class="key ref"></span>%s</li>`, html.EscapeString(l.Label))
	}
	b.WriteString(`</ul>`)
}

// timeChartData is what the page script reads to show a time chart's
// values on hover; n is the number of x points.
func timeChartData(sp timeSpec, plot [][]float64, top float64, n int) chartData {
	c := sp.Size
	cd := chartData{Unit: sp.Kind.code(), Stacked: sp.Stacked, Top: top, Pad: []float64{c.l, c.r, c.t, c.b}, W: c.w, H: c.h}
	for i, s := range sp.Series {
		vals := s.Values
		if len(vals) > n {
			vals = vals[:n]
		}
		if sp.Stacked {
			// The script draws dots at the stacked heights.
			vals = plot[i]
		}
		cd.Series = append(cd.Series, seriesJ{Name: s.Name, Slot: s.Slot, V: nums(vals)})
	}
	return cd
}

// gridAndAxes draws the horizontal grid, y ticks, x axis and time ticks.
func gridAndAxes(b *strings.Builder, c chartSize, top, step, span float64, kind yKind, sx, sy func(float64) float64, xLabels bool) {
	b.WriteString(`<g class="grid">`)
	for v := step; v <= top+step/2; v += step {
		y := sy(v)
		fmt.Fprintf(b, `<line x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`, c.l, c.w-c.r, y, y)
	}
	b.WriteString(`</g><g class="ytick">`)
	for v := 0.0; v <= top+step/2; v += step {
		fmt.Fprintf(b, `<text x="%.1f" y="%.1f">%s</text>`, c.l-6, sy(v)+3.5, html.EscapeString(kind.tick(v)))
	}
	b.WriteString(`</g>`)
	fmt.Fprintf(b, `<line class="axis" x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`, c.l, c.w-c.r, c.t+c.plotH(), c.t+c.plotH())
	if !xLabels {
		return
	}
	b.WriteString(`<g class="xtick">`)
	xstep := niceTimeStep(span, math.Max(2, math.Floor(c.plotW()/70)))
	for t := 0.0; t <= span+1e-9; t += xstep {
		fmt.Fprintf(b, `<text x="%.1f" y="%.1f">%s</text>`, sx(t), c.h-7, fmtClock(t))
	}
	b.WriteString(`</g>`)
}

// linePath is an SVG path through the non-NaN points, broken at gaps, and
// the isolated points (drawn as dots since a path can't show them).
func linePath(xs, ys []float64, sx, sy func(float64) float64) (string, []point) {
	var d strings.Builder
	var alone []point
	pen := false
	for i, y := range ys {
		if math.IsNaN(y) {
			pen = false
			continue
		}
		nextGap := i+1 >= len(ys) || math.IsNaN(ys[i+1])
		if !pen && nextGap {
			alone = append(alone, point{sx(xs[i]), sy(y)})
		}
		if pen {
			fmt.Fprintf(&d, "L%.1f %.1f", sx(xs[i]), sy(y))
		} else {
			fmt.Fprintf(&d, "M%.1f %.1f", sx(xs[i]), sy(y))
			pen = true
		}
	}
	return d.String(), alone
}

// bandPath is a closed area between lo and hi, over the points where both
// are known.
func bandPath(xs, lo, hi []float64, sx, sy func(float64) float64) string {
	var d strings.Builder
	start := -1
	flush := func(end int) {
		if start < 0 || end <= start {
			start = -1
			return
		}
		for i := start; i < end; i++ {
			cmd := "L"
			if i == start {
				cmd = "M"
			}
			fmt.Fprintf(&d, "%s%.1f %.1f", cmd, sx(xs[i]), sy(hi[i]))
		}
		for i := end - 1; i >= start; i-- {
			fmt.Fprintf(&d, "L%.1f %.1f", sx(xs[i]), sy(lo[i]))
		}
		d.WriteString("Z")
		start = -1
	}
	for i := range xs {
		if math.IsNaN(lo[i]) || math.IsNaN(hi[i]) {
			flush(i)
			continue
		}
		if start < 0 {
			start = i
		}
	}
	flush(len(xs))
	return d.String()
}

// sparkline is a tiny trend line with a soft wash, no axes.
func sparkline(vals []float64, label string) template.HTML {
	n := 0
	for _, v := range vals {
		if !math.IsNaN(v) {
			n++
		}
	}
	if n < 2 {
		return ""
	}
	const w, h = 120.0, 30.0
	ymax := peak(vals)
	if !(ymax > 0) {
		ymax = 1
	}
	sx := func(i float64) float64 { return 1 + (w-6)*i/float64(len(vals)-1) }
	sy := func(y float64) float64 { return h - 2 - (h-6)*y/ymax }
	idx := make([]float64, len(vals))
	for i := range idx {
		idx[i] = float64(i)
	}
	d, _ := linePath(idx, vals, sx, sy)
	zero := make([]float64, len(vals))
	area := bandPath(idx, zero, vals, sx, sy)
	var b strings.Builder
	fmt.Fprintf(&b, `<svg class="spark" viewBox="0 0 %g %g" width="%g" height="%g" preserveAspectRatio="none" role="img" aria-label="%s">`, w, h, w, h, html.EscapeString(label))
	fmt.Fprintf(&b, `<path class="spark-area" d="%s"/><path class="spark-line" d="%s"/>`, area, d)
	b.WriteString(`</svg>`)
	return template.HTML(b.String())
}

// spectrumSeries is one curve of the percentile spectrum.
type spectrumSeries struct {
	Name   string
	Slot   int
	Points []point // x on the spectrum axis, y in ms
	// Max is the largest sample in ms, marked at the curve's end.
	Max float64
}

// specMark is an objective on the spectrum: limit at a percentile.
type specMark struct {
	P, Ms float64
	Label string
}

var spectrumTicks = []struct {
	x     float64
	label string
}{{0, "0%"}, {1, "90%"}, {2, "99%"}, {3, "99.9%"}, {4, "99.99%"}, {5, "99.999%"}}

// spectrumChart plots latency by percentile on the log(1/(1-q)) axis.
func spectrumChart(id, label string, series []spectrumSeries, marks []specMark) template.HTML {
	c := sizeFull
	ymax := 0.0
	for _, s := range series {
		ymax = math.Max(ymax, s.Max)
		for _, p := range s.Points {
			ymax = math.Max(ymax, p.Y)
		}
	}
	if ymax == 0 {
		return emptyChart("No latency samples.")
	}
	for _, m := range marks {
		if m.Ms > ymax && m.Ms < ymax*4 {
			ymax = m.Ms * 1.08
		}
	}
	top, step := niceScale(ymax, 4)
	sx := func(x float64) float64 { return c.l + c.plotW()*x/spectrumMaxX }
	sy := func(y float64) float64 { return c.t + c.plotH()*(1-math.Min(y, top*1.02)/top) }
	var b strings.Builder
	svgOpen(&b, "chart spectrum", id, label, c, "")
	b.WriteString(`<g class="grid">`)
	for v := step; v <= top+step/2; v += step {
		fmt.Fprintf(&b, `<line x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`, c.l, c.w-c.r, sy(v), sy(v))
	}
	for _, t := range spectrumTicks[1:] {
		fmt.Fprintf(&b, `<line x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`, sx(t.x), sx(t.x), c.t, c.t+c.plotH())
	}
	b.WriteString(`</g><g class="ytick">`)
	for v := 0.0; v <= top+step/2; v += step {
		fmt.Fprintf(&b, `<text x="%.1f" y="%.1f">%s</text>`, c.l-6, sy(v)+3.5, html.EscapeString(yMs.tick(v)))
	}
	b.WriteString(`</g>`)
	fmt.Fprintf(&b, `<line class="axis" x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`, c.l, c.w-c.r, c.t+c.plotH(), c.t+c.plotH())
	b.WriteString(`<g class="xtick">`)
	for _, t := range spectrumTicks {
		anchor := ""
		if t.x == spectrumMaxX {
			anchor = ` style="text-anchor:end"`
		}
		fmt.Fprintf(&b, `<text x="%.1f" y="%.1f"%s>%s</text>`, sx(t.x), c.h-7, anchor, t.label)
	}
	b.WriteString(`</g>`)
	for _, m := range marks {
		x, y := sx(spectrumX(m.P)), sy(m.Ms)
		fmt.Fprintf(&b, `<line class="ref" x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`, c.l, x, y, y)
		fmt.Fprintf(&b, `<line class="ref" x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`, x, x, y, c.t+c.plotH())
		fmt.Fprintf(&b, `<text class="reflabel start" x="%.1f" y="%.1f">%s</text>`, c.l+4, y-4, html.EscapeString(m.Label))
	}
	for _, s := range series {
		xs := make([]float64, len(s.Points))
		ys := make([]float64, len(s.Points))
		for i, p := range s.Points {
			xs[i], ys[i] = p.X, p.Y
		}
		d, _ := linePath(xs, ys, sx, sy)
		fmt.Fprintf(&b, `<path class="line %s" d="%s"/>`, slotClass(s.Slot), d)
	}
	// The maximum sits above the curve's end, joined by a dotted riser.
	for _, s := range series {
		if len(s.Points) == 0 || s.Max <= 0 {
			continue
		}
		end := s.Points[len(s.Points)-1]
		x := sx(end.X)
		if s.Max > end.Y {
			fmt.Fprintf(&b, `<line class="riser %s" x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`, slotClass(s.Slot), x, x, sy(end.Y), sy(s.Max))
		}
		fmt.Fprintf(&b, `<circle class="dot ring %s" cx="%.1f" cy="%.1f" r="4" tabindex="0" data-tip="%s"/>`, slotClass(s.Slot), x, sy(s.Max), html.EscapeString(s.Name+"\nmax: "+fmtMs(s.Max*1e6)))
		if len(series) == 1 {
			fmt.Fprintf(&b, `<text class="reflabel start" x="%.1f" y="%.1f">max %s</text>`, x+7, sy(s.Max)+4, html.EscapeString(fmtMs(s.Max*1e6)))
		}
	}
	// Markers at the headline percentiles carry exact values on hover.
	for _, s := range series {
		for _, p := range []float64{50, 90, 99, 99.9, 99.99} {
			x := spectrumX(p)
			if len(s.Points) == 0 || x > s.Points[len(s.Points)-1].X+1e-9 {
				continue
			}
			y := interp(s.Points, x)
			fmt.Fprintf(&b, `<circle class="dot ring %s" cx="%.1f" cy="%.1f" r="4" tabindex="0" data-tip="%s"/>`,
				slotClass(s.Slot), sx(x), sy(y), html.EscapeString(s.Name+"\np"+trimZeros(strconv.FormatFloat(p, 'f', 2, 64))+": "+fmtMs(y*1e6)))
		}
	}
	b.WriteString(`</svg>`)
	if len(series) > 1 || len(marks) > 0 {
		b.WriteString(`<ul class="legend">`)
		for _, s := range series {
			fmt.Fprintf(&b, `<li><span class="key %s"></span>%s</li>`, slotClass(s.Slot), html.EscapeString(s.Name))
		}
		for _, m := range marks {
			fmt.Fprintf(&b, `<li><span class="key ref"></span>%s</li>`, html.EscapeString(m.Label))
		}
		b.WriteString(`</ul>`)
	}
	return template.HTML(b.String())
}

// interp is y at x along points sorted by x.
func interp(ps []point, x float64) float64 {
	for i := 1; i < len(ps); i++ {
		if ps[i].X >= x {
			a, b := ps[i-1], ps[i]
			if b.X == a.X {
				return b.Y
			}
			return a.Y + (b.Y-a.Y)*(x-a.X)/(b.X-a.X)
		}
	}
	return ps[len(ps)-1].Y
}

// histogramChart draws latency bins as columns on a log-spaced x axis,
// heights as the share of requests.
func histogramChart(id, label string, bins []bin, slot int) template.HTML {
	var total int64
	var most int64
	for _, bn := range bins {
		total += bn.Count
		most = max(most, bn.Count)
	}
	if total == 0 {
		return emptyChart("No latency samples.")
	}
	c := sizeFull
	top, step := niceScale(float64(most)/float64(total)*100, 4)
	lo, hi := bins[0].From, bins[len(bins)-1].To
	lx := func(ms float64) float64 { return c.l + c.plotW()*math.Log(ms/lo)/math.Log(hi/lo) }
	sy := func(pct float64) float64 { return c.t + c.plotH()*(1-pct/top) }
	var b strings.Builder
	svgOpen(&b, "chart hist", id, label, c, "")
	b.WriteString(`<g class="grid">`)
	for v := step; v <= top+step/2; v += step {
		fmt.Fprintf(&b, `<line x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`, c.l, c.w-c.r, sy(v), sy(v))
	}
	b.WriteString(`</g><g class="ytick">`)
	for v := 0.0; v <= top+step/2; v += step {
		fmt.Fprintf(&b, `<text x="%.1f" y="%.1f">%s%%</text>`, c.l-6, sy(v)+3.5, niceTick(v))
	}
	b.WriteString(`</g>`)
	fmt.Fprintf(&b, `<line class="axis" x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`, c.l, c.w-c.r, c.t+c.plotH(), c.t+c.plotH())
	b.WriteString(`<g class="xtick">`)
	for _, t := range logTicks(lo, hi) {
		fmt.Fprintf(&b, `<text x="%.1f" y="%.1f">%s</text>`, lx(t), c.h-7, html.EscapeString(niceTick(t)+" ms"))
	}
	b.WriteString(`</g>`)
	var cum int64
	for _, bn := range bins {
		cum += bn.Count
		if bn.Count == 0 {
			continue
		}
		x0, x1 := lx(bn.From)+1, lx(bn.To)-1
		if x1-x0 > 24 {
			mid := (x0 + x1) / 2
			x0, x1 = mid-12, mid+12
		}
		share := float64(bn.Count) / float64(total) * 100
		y := sy(share)
		hgt := c.t + c.plotH() - y
		tip := fmt.Sprintf("%s – %s\n%s requests (%s)\n%s at or below", fmtMs(bn.From*1e6), fmtMs(bn.To*1e6), fmtCount(uint64(bn.Count)), fmtPct(share/100), fmtPct(float64(cum)/float64(total)))
		fmt.Fprintf(&b, `<path class="bar %s" d="%s" tabindex="0" data-tip="%s"/>`, slotClass(slot), columnPath(x0, y, math.Max(x1-x0, 1), hgt), html.EscapeString(tip))
	}
	b.WriteString(`</svg>`)
	return template.HTML(b.String())
}

// columnPath is a column rounded (4px) at the top, square at the baseline.
func columnPath(x, y, w, h float64) string {
	r := math.Min(4, math.Min(w/2, h))
	if h <= 0 {
		return ""
	}
	return fmt.Sprintf("M%.1f %.1fV%.1fQ%.1f %.1f %.1f %.1fH%.1fQ%.1f %.1f %.1f %.1fV%.1fZ",
		x, y+h, y+r, x, y, x+r, y, x+w-r, x+w, y, x+w, y+r, y+h)
}

// logTicks are 1-2-5 values between lo and hi.
func logTicks(lo, hi float64) []float64 {
	var out []float64
	for mag := math.Pow(10, math.Floor(math.Log10(lo))); mag <= hi; mag *= 10 {
		for _, m := range []float64{1, 2, 5} {
			if v := m * mag; v >= lo && v <= hi {
				out = append(out, v)
			}
		}
	}
	if len(out) > 8 {
		var thin []float64
		for _, v := range out {
			if f := v / math.Pow(10, math.Floor(math.Log10(v))); math.Abs(f-1) < 1e-9 {
				thin = append(thin, v)
			}
		}
		out = thin
	}
	return out
}

// jsonData marshals the chart data for the page script. json.Marshal
// escapes <, > and & (and U+2028, U+2029) as \u escapes, so a series
// name such as "</script>" cannot end the script element.
func jsonData(v any) template.JS {
	raw, err := json.Marshal(v)
	if err != nil {
		return "{}"
	}
	return template.JS(raw)
}
