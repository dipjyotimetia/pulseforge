package summary

import (
	"encoding/xml"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type junitSuites struct {
	XMLName  xml.Name     `xml:"testsuites"`
	Name     string       `xml:"name,attr"`
	Tests    int          `xml:"tests,attr"`
	Failures int          `xml:"failures,attr"`
	Time     string       `xml:"time,attr"`
	Suites   []junitSuite `xml:"testsuite"`
}

type junitSuite struct {
	Name       string          `xml:"name,attr"`
	Tests      int             `xml:"tests,attr"`
	Failures   int             `xml:"failures,attr"`
	Time       string          `xml:"time,attr"`
	Timestamp  string          `xml:"timestamp,attr,omitempty"`
	Properties []junitProperty `xml:"properties>property,omitempty"`
	Cases      []junitCase     `xml:"testcase"`
}

type junitProperty struct {
	Name  string `xml:"name,attr"`
	Value string `xml:"value,attr"`
}

type junitCase struct {
	Name      string        `xml:"name,attr"`
	Classname string        `xml:"classname,attr"`
	Time      string        `xml:"time,attr"`
	Failure   *junitFailure `xml:"failure,omitempty"`
}

type junitFailure struct {
	Message string `xml:"message,attr"`
	Type    string `xml:"type,attr"`
	Text    string `xml:",chardata"`
}

func num(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

// JUnit renders s as JUnit XML: one testcase per threshold (classname
// pulseforge.thresholds), one per validity signal (pulseforge.validity),
// and a pulseforge.run "verdict" case that fails unless the run passed, so
// failed journeys and tool errors also fail the CI step.
func JUnit(s *Summary) ([]byte, error) {
	suite := junitSuite{
		Name:      "pulseforge " + s.Run,
		Time:      num(s.DurationS),
		Timestamp: s.StartedAt,
		Properties: []junitProperty{
			{Name: "run", Value: s.Run},
			{Name: "verdict", Value: s.Verdict},
			{Name: "exit_code", Value: strconv.Itoa(s.ExitCode)},
		},
	}
	add := func(c junitCase) {
		suite.Tests++
		if c.Failure != nil {
			suite.Failures++
		}
		suite.Cases = append(suite.Cases, c)
	}
	for _, t := range s.Thresholds {
		c := junitCase{
			Name:      fmt.Sprintf("%s %s %s %s", t.MetricKey, t.Statistic, t.Comparison, num(t.Limit)),
			Classname: "pulseforge.thresholds",
			Time:      "0",
		}
		if !t.Passed {
			c.Failure = &junitFailure{
				Type:    "threshold",
				Message: fmt.Sprintf("%s %s observed %s, limit %s %s", t.MetricKey, t.Statistic, num(t.Observed), t.Comparison, num(t.Limit)),
				Text:    fmt.Sprintf("threshold_id=%d metric=%s statistic=%s observed=%s limit=%s comparison=%s", t.ThresholdID, t.MetricKey, t.Statistic, num(t.Observed), num(t.Limit), t.Comparison),
			}
		}
		add(c)
	}
	for _, v := range s.Validity {
		c := junitCase{
			Name:      fmt.Sprintf("%s %s %s", v.Signal, v.Comparison, num(v.Limit)),
			Classname: "pulseforge.validity",
			Time:      "0",
		}
		if !v.Passed {
			c.Failure = &junitFailure{
				Type:    "invalid",
				Message: fmt.Sprintf("%s observed %s, limit %s %s: the run is INVALID", v.Signal, num(v.Observed), v.Comparison, num(v.Limit)),
			}
		}
		add(c)
	}
	verdictCase := junitCase{Name: "verdict", Classname: "pulseforge.run", Time: num(s.DurationS)}
	if s.ExitCode != 0 {
		verdictCase.Failure = &junitFailure{Type: s.Verdict, Message: fmt.Sprintf("run %s: %s (exit %d)", s.Run, s.Verdict, s.ExitCode)}
		// The reasons say why, failed journeys included, which no
		// threshold or validity case covers.
		var why []string
		for _, r := range s.Reasons {
			why = append(why, string(r.Severity)+": "+r.Message)
		}
		if len(why) > 0 {
			verdictCase.Failure.Message += ": " + s.Reasons[0].Message
			verdictCase.Failure.Text = strings.Join(why, "\n")
		}
	}
	add(verdictCase)
	doc := junitSuites{Name: "pulseforge", Tests: suite.Tests, Failures: suite.Failures, Time: suite.Time, Suites: []junitSuite{suite}}
	out, err := xml.MarshalIndent(doc, "", "  ")
	if err != nil {
		return nil, err
	}
	return append([]byte(xml.Header), append(out, '\n')...), nil
}

// WriteJUnit writes the JUnit rendering of s to path.
func WriteJUnit(path string, s *Summary) error {
	raw, err := JUnit(s)
	if err != nil {
		return err
	}
	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	return os.WriteFile(path, raw, 0o644)
}
