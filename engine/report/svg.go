package report

import (
	"fmt"
	"html"
	"html/template"
	"math"
	"strings"
)

// Charts are drawn here, in Go, as inline SVG: the report needs no script,
// no network and no external library, prints as vectors, and can be tested.
// Colors come from CSS custom properties (--s1..--s8) so the page's light
// and dark themes restyle every chart in one place.

// point is one sample of a series. NaN Y is a gap.
type point struct{ X, Y float64 }

type lineSeries struct {
	Name string
	// Slot is the categorical color slot, 1..8. A series keeps its slot
	// across charts so color follows the entity.
	Slot   int
	Points []point
}

// yKind picks the y-axis tick format.
type yKind int

const (
	yRate yKind = iota // per second
	yMs                // values already in milliseconds
	yCount
)

func (k yKind) tick(v float64) string {
	switch k {
	case yMs:
		return niceTick(v) + " ms"
	case yRate:
		return niceTick(v) + "/s"
	}
	return niceTick(v)
}

func (k yKind) value(v float64) string {
	switch k {
	case yMs:
		return fmtMs(v * 1e6)
	case yRate:
		return fmtRate(v)
	}
	return fmtNum(v)
}

func niceTick(v float64) string {
	switch a := math.Abs(v); {
	case a == 0:
		return "0"
	case a >= 1000:
		return group(int64(math.Round(v)))
	case a >= 10:
		return trimZeros(fmt.Sprintf("%.0f", v))
	case a >= 1:
		return trimZeros(fmt.Sprintf("%.1f", v))
	default:
		return trimZeros(fmt.Sprintf("%.3f", v))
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

const (
	padL    = 64.0
	padR    = 14.0
	padT    = 12.0
	padB    = 28.0
	minRows = 2
)

// chartSize is a chart's viewBox: full width, or compact for small
// multiples so their text stays the same size on screen.
type chartSize struct{ w, h float64 }

var (
	sizeFull    = chartSize{640, 220}
	sizeCompact = chartSize{440, 200}
)

// lineChart draws series over a shared x axis (seconds from the run start).
// xs are the sample positions; every series has one point per x. Each x
// gets a hover band whose tooltip lists every series' value there.
func lineChart(id, label string, kind yKind, xs []float64, span float64, series []lineSeries) template.HTML {
	return drawLines(sizeFull, id, label, kind, xs, span, series)
}

func drawLines(size chartSize, id, label string, kind yKind, xs []float64, span float64, series []lineSeries) template.HTML {
	chartW, chartH := size.w, size.h
	plotW, plotH := chartW-padL-padR, chartH-padT-padB
	if len(xs) < minRows || len(series) == 0 {
		return template.HTML(`<p class="empty">Not enough interval data for a time series (the run recorded ` +
			fmt.Sprint(len(xs)) + ` interval).</p>`)
	}
	ymax := 0.0
	for _, s := range series {
		for _, p := range s.Points {
			if !math.IsNaN(p.Y) && p.Y > ymax {
				ymax = p.Y
			}
		}
	}
	top, step := niceScale(ymax, 4)
	if span <= 0 {
		span = xs[len(xs)-1]
	}
	if span <= 0 {
		span = 1
	}
	sx := func(x float64) float64 { return padL + plotW*x/span }
	sy := func(y float64) float64 { return padT + plotH*(1-y/top) }

	var b strings.Builder
	fmt.Fprintf(&b, `<svg class="chart" id="%s" viewBox="0 0 %g %g" role="img" aria-label="%s" preserveAspectRatio="xMidYMid meet">`,
		html.EscapeString(id), chartW, chartH, html.EscapeString(label))
	fmt.Fprintf(&b, `<title>%s</title>`, html.EscapeString(label))
	// Grid and y ticks.
	b.WriteString(`<g class="grid">`)
	for v := 0.0; v <= top+step/2; v += step {
		y := sy(v)
		fmt.Fprintf(&b, `<line x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`, padL, chartW-padR, y, y)
	}
	b.WriteString(`</g><g class="ytick">`)
	for v := 0.0; v <= top+step/2; v += step {
		fmt.Fprintf(&b, `<text x="%.1f" y="%.1f">%s</text>`, padL-6, sy(v)+3.5, html.EscapeString(kind.tick(v)))
	}
	b.WriteString(`</g>`)
	// X axis.
	fmt.Fprintf(&b, `<line class="axis" x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/>`, padL, chartW-padR, padT+plotH, padT+plotH)
	b.WriteString(`<g class="xtick">`)
	xstep := niceTimeStep(span, math.Max(3, math.Floor(plotW/70)))
	for t := 0.0; t <= span+1e-9; t += xstep {
		fmt.Fprintf(&b, `<text x="%.1f" y="%.1f">%s</text>`, sx(t), chartH-8, fmtClock(t))
	}
	b.WriteString(`</g>`)
	// Lines: a path per series, broken at gaps.
	for _, s := range series {
		var d strings.Builder
		pen := false
		alone := []point{}
		for i, p := range s.Points {
			if math.IsNaN(p.Y) {
				pen = false
				continue
			}
			nextGap := i+1 >= len(s.Points) || math.IsNaN(s.Points[i+1].Y)
			if !pen && nextGap {
				alone = append(alone, p)
			}
			if pen {
				fmt.Fprintf(&d, "L%.1f %.1f", sx(p.X), sy(p.Y))
			} else {
				fmt.Fprintf(&d, "M%.1f %.1f", sx(p.X), sy(p.Y))
				pen = true
			}
		}
		slot := (s.Slot-1)%8 + 1
		if d.Len() > 0 {
			fmt.Fprintf(&b, `<path class="line s%d" d="%s"><title>%s</title></path>`, slot, d.String(), html.EscapeString(s.Name))
		}
		for _, p := range alone {
			fmt.Fprintf(&b, `<circle class="dot s%d" cx="%.1f" cy="%.1f" r="3"/>`, slot, sx(p.X), sy(p.Y))
		}
	}
	// Hover bands: one per sample, with a tooltip of every value there.
	b.WriteString(`<g class="hover">`)
	for i, x := range xs {
		left := 0.0
		if i > 0 {
			left = (xs[i-1] + x) / 2
		}
		right := span
		if i+1 < len(xs) {
			right = (x + xs[i+1]) / 2
		}
		var tip strings.Builder
		tip.WriteString("at " + fmtClock(x))
		for _, s := range series {
			if i >= len(s.Points) {
				continue
			}
			v := s.Points[i].Y
			txt := "no data"
			if !math.IsNaN(v) {
				txt = kind.value(v)
			}
			tip.WriteString("\n" + s.Name + ": " + txt)
		}
		fmt.Fprintf(&b, `<g><rect x="%.1f" y="%.1f" width="%.1f" height="%.1f"/><line x1="%.1f" x2="%.1f" y1="%.1f" y2="%.1f"/><title>%s</title></g>`,
			sx(left), padT, math.Max(sx(right)-sx(left), 0.5), plotH, sx(x), sx(x), padT, padT+plotH, html.EscapeString(tip.String()))
	}
	b.WriteString(`</g></svg>`)
	if len(series) > 1 {
		b.WriteString(`<ul class="legend">`)
		for _, s := range series {
			fmt.Fprintf(&b, `<li><span class="key s%d"></span>%s</li>`, (s.Slot-1)%8+1, html.EscapeString(s.Name))
		}
		b.WriteString(`</ul>`)
	}
	return template.HTML(b.String())
}
