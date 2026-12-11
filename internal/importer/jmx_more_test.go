package importer

import (
	"strings"
	"testing"
)

const richJMX = `<?xml version="1.0"?><jmeterTestPlan><hashTree>
<TestPlan testname="rich" enabled="true">
  <elementProp name="TestPlan.user_defined_variables" elementType="Arguments"><collectionProp name="Arguments.arguments">
    <elementProp name="host" elementType="Argument"><stringProp name="Argument.name">host</stringProp><stringProp name="Argument.value">${__P(target,shop.test)}</stringProp></elementProp>
    <elementProp name="base" elementType="Argument"><stringProp name="Argument.name">base</stringProp><stringProp name="Argument.value">/api/</stringProp></elementProp>
  </collectionProp></elementProp>
</TestPlan><hashTree>
<Arguments testname="more vars" enabled="true"><collectionProp name="Arguments.arguments">
  <elementProp name="ver" elementType="Argument"><stringProp name="Argument.name">ver</stringProp><stringProp name="Argument.value">v2</stringProp></elementProp>
</collectionProp></Arguments><hashTree/>
<CSVDataSet testname="users csv" enabled="true">
  <stringProp name="filename">users.csv</stringProp><stringProp name="variableNames">user,pass</stringProp>
  <boolProp name="ignoreFirstLine">true</boolProp><boolProp name="recycle">true</boolProp>
</CSVDataSet><hashTree/>
<ThreadGroup testname="tg" enabled="true"><stringProp name="ThreadGroup.num_threads">3</stringProp></ThreadGroup><hashTree>
  <UniformRandomTimer testname="think" enabled="true"><stringProp name="ConstantTimer.delay">1000</stringProp><stringProp name="RandomTimer.range">2000</stringProp></UniformRandomTimer><hashTree/>
  <HTTPSamplerProxy testname="login" enabled="true">
    <stringProp name="HTTPSampler.domain">${host}</stringProp><stringProp name="HTTPSampler.path">${base}/${ver}/login</stringProp>
    <stringProp name="HTTPSampler.method">POST</stringProp><boolProp name="HTTPSampler.postBodyRaw">true</boolProp>
    <elementProp name="HTTPsampler.Arguments" elementType="Arguments"><collectionProp name="Arguments.arguments">
      <elementProp name="" elementType="HTTPArgument"><stringProp name="Argument.value">{"u":"${user}","p":"${pass}"}</stringProp></elementProp>
    </collectionProp></elementProp>
  </HTTPSamplerProxy><hashTree>
    <JSONPostProcessor testname="tok" enabled="true"><stringProp name="JSONPostProcessor.referenceNames">token</stringProp><stringProp name="JSONPostProcessor.jsonPathExprs">$.data.token</stringProp></JSONPostProcessor><hashTree/>
    <ResponseAssertion testname="has ok" enabled="true"><collectionProp name="Asserion.test_strings"><stringProp name="1">"ok":true</stringProp></collectionProp>
      <stringProp name="Assertion.test_field">Assertion.response_data</stringProp><intProp name="Assertion.test_type">16</intProp></ResponseAssertion><hashTree/>
    <DurationAssertion testname="fast" enabled="true"><stringProp name="DurationAssertion.duration">750</stringProp></DurationAssertion><hashTree/>
    <GaussianRandomTimer testname="g" enabled="true"><stringProp name="ConstantTimer.delay">300</stringProp><stringProp name="RandomTimer.range">100</stringProp></GaussianRandomTimer><hashTree/>
  </hashTree>
  <IfController testname="maybe" enabled="true"><stringProp name="IfController.condition">${__jexl3(1==1)}</stringProp></IfController><hashTree>
    <LoopController testname="pages" enabled="true"><stringProp name="LoopController.loops">4</stringProp></LoopController><hashTree>
      <HTTPSamplerProxy testname="page" enabled="true"><stringProp name="HTTPSampler.domain">${host}</stringProp><stringProp name="HTTPSampler.path">/items</stringProp><stringProp name="HTTPSampler.method">GET</stringProp></HTTPSamplerProxy><hashTree>
        <HeaderManager testname="auth" enabled="true"><collectionProp name="HeaderManager.headers"><elementProp name="" elementType="Header"><stringProp name="Header.name">Authorization</stringProp><stringProp name="Header.value">Bearer ${token}</stringProp></elementProp></collectionProp></HeaderManager><hashTree/>
        <RegexExtractor testname="nxt" enabled="true"><stringProp name="RegexExtractor.refname">cursor</stringProp><stringProp name="RegexExtractor.regex">next=(\w+)</stringProp><stringProp name="RegexExtractor.template">$1$</stringProp></RegexExtractor><hashTree/>
      </hashTree>
    </hashTree>
  </hashTree>
  <ThroughputController testname="tenth" enabled="true"><stringProp name="ThroughputController.percentThroughput">10</stringProp></ThroughputController><hashTree>
    <TransactionController testname="checkout" enabled="true"/><hashTree>
      <HTTPSamplerProxy testname="buy" enabled="true"><stringProp name="HTTPSampler.domain">${host}</stringProp><stringProp name="HTTPSampler.path">/buy?c=${cursor}&amp;x=${unknownVar}</stringProp><stringProp name="HTTPSampler.method">POST</stringProp></HTTPSamplerProxy><hashTree/>
    </hashTree>
  </hashTree>
</hashTree></hashTree></hashTree></jmeterTestPlan>`

func TestJMeterVariablesDataControllersTimersAssertions(t *testing.T) {
	y, err := JMeter(richJMX)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"allowHosts: [shop.test]",                   // ${__P(target,shop.test)} default
		"url: http://shop.test/api//v2/login\n",     // static variables resolved
		"double slash in its path (/api//v2/login)", // flagged
		"dataSources:\n  - {location: users.csv, format: csv, selection: cycle}",
		`body: "{\"u\":\"{{0}}\",\"p\":\"{{1}}\"}"`,             // CSV columns -> slots 0, 1
		"{type: json_pointer, rule: /data/token, slot: 2}",      // JSON extractor
		"{type: body, rule: \"\", slot: 3}",                     // response assertion body
		`assert: "slot3.contains(\"\\\"ok\\\":true\")"`,         // ... and its check
		"- pause: 200ms-400ms",                                  // Gaussian timer on the sampler
		`workload: "vus:3,think=1s-3s"`,                         // uniform timer as think range
		"loop:\n          count: 4\n",                           // loop controller -> loop step
		"Authorization: \"Bearer {{2}}\"",                       // extracted token reused
		"{type: regex, rule: \"next=(\\\\w+)\", slot: 4}",       // regex extractor
		"url: \"http://shop.test/buy?c={{4}}&x=${unknownVar}\"", // extracted var; unknown left as is
		"# if controller \"maybe\"",                             // noted, comment above the step
		"throughput controller",
		"transaction controller",
		"variable ${unknownVar}",
		"metrics:\n  - {scenario: tg, step: login, measure: latency_nano}\nthresholds:\n  - {metric: 0, statistic: max, comparison: lte, limit: \"750ms\"}",
	} {
		if !strings.Contains(y, want) {
			t.Errorf("missing %q in\n%s", want, y)
		}
	}
	if !strings.Contains(y, "slots: 5") {
		t.Errorf("slots must cover the captures:\n%s", y)
	}
	mustValidate(t, y)
}
