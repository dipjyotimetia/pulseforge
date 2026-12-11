package report

import "github.com/dipjyotimetia/pulseforge/internal/engine/report/humanize"

// Short local names for the humanize formatters every view uses.
var (
	fmtMs           = humanize.Ms
	fmtDur          = humanize.Dur
	fmtClock        = humanize.Clock
	fmtCount        = humanize.Count
	fmtRate         = humanize.Rate
	fmtNum          = humanize.Num
	fmtPct          = humanize.Pct
	fmtBytes        = humanize.Bytes
	trimZeros       = humanize.TrimZeros
	group           = humanize.Group
	cmpSymbol       = humanize.CmpSymbol
	fmtUnit         = humanize.FormatUnit
	humanSeries     = humanize.Series
	signalLabel     = humanize.SignalLabel
	statLabel       = humanize.StatLabel
	statisticUnitOf = humanize.StatisticUnit
	signalUnitOf    = humanize.SignalUnit
)
