package compiler

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

// adapterOptionKeys maps the YAML keys of an adapters.<name> block to the
// adapter's Prepare config keys, per adapter. "tls" is handled apart.
var adapterOptionKeys = map[string]map[string]optionSpec{
	"http": {
		"http2":               {key: "http2", kind: optBool},
		"proxy":               {key: "proxy", kind: optString},
		"defaultTimeout":      {key: "default_timeout", kind: optDuration},
		"maxBody":             {key: "max_body", kind: optInt},
		"maxConnsPerHost":     {key: "max_conns_per_host", kind: optInt},
		"maxIdleConnsPerHost": {key: "max_idle_per_host", kind: optInt},
		"transportShards":     {key: "transport_shards", kind: optInt},
		"connectionMode":      {key: "connection_mode", kind: optString, values: map[string]string{"shared": "shared", "perUser": "per_user"}},
		"localAddrs":          {key: "local_addrs", kind: optList},
		"idempotencyKey":      {key: "idempotency_key", kind: optBool},
	},
	"grpc": {
		"connsPerTarget": {key: "conns_per_target", kind: optInt},
		"defaultTimeout": {key: "default_timeout", kind: optDuration},
		"protoset":       {key: "protoset", kind: optList},
		"reflection":     {key: "reflection", kind: optBool},
	},
	"grpcstream": {
		"connsPerTarget": {key: "conns_per_target", kind: optInt},
		"defaultTimeout": {key: "default_timeout", kind: optDuration},
	},
	"websocket": {
		"defaultTimeout": {key: "default_timeout", kind: optDuration},
		"maxMessage":     {key: "max_message", kind: optInt},
	},
	"kafka": {
		"brokers":  {key: "brokers", kind: optList},
		"clientId": {key: "client_id", kind: optString},
	},
}

type optKind int

const (
	optString optKind = iota
	optBool
	optInt
	optDuration
	optList
)

type optionSpec struct {
	key  string
	kind optKind
	// values, when set, are a string option's allowed YAML values and
	// the config value each stands for.
	values map[string]string
}

var tlsOptionKeys = map[string]optionSpec{
	"insecureSkipVerify": {key: "insecure_skip_verify", kind: optBool},
	"caFile":             {key: "ca_file", kind: optString},
	"certFile":           {key: "cert_file", kind: optString},
	"keyFile":            {key: "key_file", kind: optString},
	"serverName":         {key: "server_name", kind: optString},
	"minVersion":         {key: "min_version", kind: optString},
}

// adapterKinds are the kinds a built-in adapter runs. The run routes ops
// to adapters by kind, so a kind another adapter owns would go astray.
var adapterKinds = map[string][]string{
	"websocket": {"websocket", "ws_connect", "ws_send", "ws_receive", "ws_close"},
	"kafka":     {"produce", "consume"},
}

func (b *builder) checkAdapterKind(adapter, kind string, at *yNode, field string) {
	kinds, ok := adapterKinds[adapter]
	if !ok {
		return
	}
	if slices.Contains(kinds, kind) {
		return
	}
	b.diagf(at, "PF009", field+".kind", "adapter %s has no kind %q (want %s)", adapter, kind, strings.Join(kinds, ", "))
}

// buildAdapters lowers the top-level adapters block into capability
// options:
//
//	adapters:
//	  http: {http2: true, maxBody: 10485760, tls: {caFile: ca.pem}}
//	  kafka: {brokers: [b1:9092], sasl: {mechanism: SCRAM-SHA-256, username: u, password: secret://env/KAFKA_PASSWORD}}
//
// It runs after the steps are built, so adding a capability here never
// changes how an op step's adapter resolves.
func (b *builder) buildAdapters(doc *yNode) {
	n := doc.get("adapters")
	if n == nil || n.kind == yNull {
		return
	}
	if n.kind != yMap {
		b.diagf(n, "PF009", "adapters", "adapters must be a mapping of adapter name to options")
		return
	}
	names := append([]string(nil), n.keys...)
	slices.Sort(names)
	for _, name := range names {
		field := "adapters." + name
		node := n.vals[name]
		if _, declared := b.sidecars[name]; declared {
			continue // declareSidecars lowered it
		}
		specs, known := adapterOptionKeys[name]
		if !known {
			b.diagf(node, "PF009", field, "unknown adapter %q (options exist for http, grpc, grpcstream, websocket, kafka; declare your own with adapters.%s.sidecar)", name, name)
			continue
		}
		if node == nil || node.kind == yNull {
			continue
		}
		if node.kind != yMap {
			b.diagf(node, "PF009", field, "%s must be a mapping", field)
			continue
		}
		opts := map[string]string{}
		for _, k := range node.keys {
			v := node.vals[k]
			switch {
			case k == "tls":
				b.tlsOptions(v, field+".tls", name, opts)
			case k == "sasl" && name == "kafka":
				b.saslOptions(v, field+".sasl", opts)
			default:
				spec, ok := specs[k]
				if !ok {
					b.diagf(v, "PF009", field+"."+k, "unknown option %q for adapter %s", k, name)
					continue
				}
				s, ok := b.optionValue(v, spec.kind, field+"."+k)
				if !ok {
					continue
				}
				if spec.values != nil {
					mapped, known := spec.values[s]
					if !known {
						allowed := slices.Sorted(maps.Keys(spec.values))
						b.diagf(v, "PF009", field+"."+k, "%s must be one of %s", field+"."+k, strings.Join(allowed, ", "))
						continue
					}
					s = mapped
				}
				opts[spec.key] = s
			}
		}
		b.setAdapterOptions(name, opts)
	}
}

func (b *builder) setAdapterOptions(name string, opts map[string]string) {
	if len(opts) == 0 {
		return
	}
	var capb *planv0.Capability
	for _, c := range b.plan.Capabilities {
		if c.GetAdapter() == name {
			capb = c
			break
		}
	}
	if capb == nil {
		if len(b.plan.Capabilities) == 0 {
			// With no capabilities, op: http resolves to adapter 0; keep
			// that true once capabilities exist.
			b.plan.Capabilities = append(b.plan.Capabilities, &planv0.Capability{Adapter: "http"})
			if name == "http" {
				capb = b.plan.Capabilities[0]
			}
		}
		if capb == nil {
			capb = &planv0.Capability{Adapter: name}
			b.plan.Capabilities = append(b.plan.Capabilities, capb)
		}
	}
	if capb.Options == nil {
		capb.Options = map[string]string{}
	}
	maps.Copy(capb.Options, opts)
}

func (b *builder) tlsOptions(n *yNode, field, adapter string, opts map[string]string) {
	if n != nil && n.kind == yBool {
		if adapter == "http" {
			b.diagf(n, "PF009", field, "http uses TLS for https:// URLs; tls must be a mapping")
			return
		}
		opts["tls"] = strconv.FormatBool(n.boolV)
		return
	}
	if n == nil || n.kind != yMap {
		b.diagf(n, "PF009", field, "tls must be a mapping (or true/false)")
		return
	}
	b.tlsBlock(n, field, "tls.", opts)
	if hn := n.get("hosts"); hn != nil {
		if hn.kind != yMap {
			b.diagf(hn, "PF009", field+".hosts", "tls.hosts must be a mapping of host to tls settings")
			return
		}
		for _, host := range hn.keys {
			hv := hn.vals[host]
			if hv == nil || hv.kind != yMap {
				b.diagf(hv, "PF009", field+".hosts."+host, "tls settings must be a mapping")
				continue
			}
			if hv.get("hosts") != nil {
				b.diagf(hv, "PF009", field+".hosts."+host, "tls.hosts cannot nest")
				continue
			}
			b.tlsBlock(hv, field+".hosts."+host, "tls.hosts."+strings.ToLower(host)+".", opts)
		}
	}
}

func (b *builder) tlsBlock(n *yNode, field, prefix string, opts map[string]string) {
	for _, k := range n.keys {
		if k == "hosts" {
			continue
		}
		v := n.vals[k]
		spec, ok := tlsOptionKeys[k]
		if !ok {
			b.diagf(v, "PF009", field+"."+k, "unknown tls setting %q", k)
			continue
		}
		if k == "minVersion" {
			if s, ok := v.str(); ok {
				switch strings.TrimPrefix(strings.ToLower(s), "tls") {
				case "1.0", "1.1", "1.2", "1.3":
				default:
					b.diagf(v, "PF009", field+"."+k, "minVersion must be 1.0, 1.1, 1.2 or 1.3")
					continue
				}
			} else if f, ok := v.float64(); ok {
				// 1.2 written unquoted is a YAML number.
				opts[prefix+spec.key] = strconv.FormatFloat(f, 'f', 1, 64)
				continue
			}
		}
		if s, ok := b.optionValue(v, spec.kind, field+"."+k); ok {
			opts[prefix+spec.key] = s
		}
	}
}

func (b *builder) saslOptions(n *yNode, field string, opts map[string]string) {
	if n == nil || n.kind != yMap {
		b.diagf(n, "PF009", field, "sasl must be a mapping")
		return
	}
	if k := firstUnknown(n, "mechanism", "username", "password"); k != "" {
		b.diagf(n.vals[k], "PF009", field+"."+k, "unknown sasl setting %q", k)
		return
	}
	mech, _ := n.get("mechanism").str()
	switch strings.ToUpper(mech) {
	case "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512":
	default:
		b.diagf(n, "PF009", field+".mechanism", "sasl.mechanism must be PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512")
		return
	}
	user, ok := n.get("username").str()
	if !ok || user == "" {
		b.diagf(n, "PF009", field+".username", "sasl.username is required")
		return
	}
	pass, _ := n.get("password").str()
	if !strings.HasPrefix(pass, "secret://") {
		// A password in the plan would end up in its digest input and the
		// evidence bundle.
		b.diagf(n, "PF009", field+".password", "sasl.password must be a secret:// reference")
		return
	}
	opts["sasl.mechanism"] = strings.ToUpper(mech)
	opts["sasl.username"] = user
	opts["sasl.password"] = pass
}

func (b *builder) optionValue(n *yNode, kind optKind, field string) (string, bool) {
	switch kind {
	case optBool:
		if n == nil || n.kind != yBool {
			b.diagf(n, "PF009", field, "%s must be true or false", field)
			return "", false
		}
		return strconv.FormatBool(n.boolV), true
	case optInt:
		v, ok := n.uint64()
		if !ok {
			b.diagf(n, "PF009", field, "%s must be a non-negative integer", field)
			return "", false
		}
		return strconv.FormatUint(v, 10), true
	case optDuration:
		d, ok := durationNanos(n)
		if !ok || d <= 0 {
			b.diagf(n, "PF009", field, "%s must be a positive duration", field)
			return "", false
		}
		return time.Duration(d).String(), true
	case optList:
		if s, ok := n.str(); ok {
			return s, true
		}
		if n == nil || n.kind != ySeq {
			b.diagf(n, "PF009", field, "%s must be a string or a list of strings", field)
			return "", false
		}
		parts := make([]string, 0, len(n.items))
		for i, it := range n.items {
			s, ok := it.str()
			if !ok || strings.Contains(s, ",") {
				b.diagf(it, "PF009", fmt.Sprintf("%s[%d]", field, i), "entries must be strings without commas")
				return "", false
			}
			parts = append(parts, s)
		}
		return strings.Join(parts, ","), true
	default:
		s, ok := n.str()
		if !ok {
			b.diagf(n, "PF009", field, "%s must be a string", field)
			return "", false
		}
		return s, true
	}
}

// reservedPayloadKeys are the request fields an op step sets itself.
var reservedPayloadKeys = map[string]bool{"url": true, "method": true, "headers": true, "body": true, "expect_status": true}

// payloadSegments renders an op step's payload mapping as extra fields of
// its JSON request, for adapters that take more than url, headers and
// body (kafka topic and value, websocket subprotocols, count and match).
// String values are templates; numbers and booleans are kept as they are.
func (b *builder) payloadSegments(n *yNode, slots uint32, field string) []*planv0.TemplateSegment {
	if n == nil || n.kind == yNull {
		return nil
	}
	if n.kind != yMap {
		b.diagf(n, "PF009", field, "payload must be a mapping")
		return nil
	}
	var segs []*planv0.TemplateSegment
	keys := append([]string(nil), n.keys...)
	slices.Sort(keys)
	for _, k := range keys {
		if reservedPayloadKeys[k] {
			b.diagf(n.vals[k], "PF009", field+"."+k, "payload.%s is set by the step's own %s field", k, k)
			continue
		}
		segs = append(segs, literalSegment(`,"`+jsonInner(k)+`":`))
		segs = append(segs, b.payloadValue(n.vals[k], slots, field+"."+k, 0)...)
	}
	return segs
}

func (b *builder) payloadValue(n *yNode, slots uint32, field string, depth int) []*planv0.TemplateSegment {
	if depth > 8 {
		b.diagf(n, "PF009", field, "payload nests too deep")
		return []*planv0.TemplateSegment{literalSegment("null")}
	}
	if n == nil {
		return []*planv0.TemplateSegment{literalSegment("null")}
	}
	switch n.kind {
	case yNull:
		return []*planv0.TemplateSegment{literalSegment("null")}
	case yBool:
		return []*planv0.TemplateSegment{literalSegment(strconv.FormatBool(n.boolV))}
	case yInt:
		if n.huge {
			b.diagf(n, "PF009", field, "integer out of range")
			return []*planv0.TemplateSegment{literalSegment("0")}
		}
		if n.neg {
			return []*planv0.TemplateSegment{literalSegment(strconv.FormatInt(n.intV, 10))}
		}
		return []*planv0.TemplateSegment{literalSegment(strconv.FormatUint(n.uintV, 10))}
	case yFloat:
		return []*planv0.TemplateSegment{literalSegment(strconv.FormatFloat(n.float, 'g', -1, 64))}
	case yString:
		segs := []*planv0.TemplateSegment{literalSegment(`"`)}
		segs = append(segs, b.templateSegments(n.strV, slots, n, field, true)...)
		return append(segs, literalSegment(`"`))
	case ySeq:
		segs := []*planv0.TemplateSegment{literalSegment("[")}
		for i, it := range n.items {
			if i > 0 {
				segs = append(segs, literalSegment(","))
			}
			segs = append(segs, b.payloadValue(it, slots, fmt.Sprintf("%s[%d]", field, i), depth+1)...)
		}
		return append(segs, literalSegment("]"))
	case yMap:
		segs := []*planv0.TemplateSegment{literalSegment("{")}
		keys := append([]string(nil), n.keys...)
		slices.Sort(keys)
		for i, k := range keys {
			if i > 0 {
				segs = append(segs, literalSegment(","))
			}
			segs = append(segs, literalSegment(`"`+jsonInner(k)+`":`))
			segs = append(segs, b.payloadValue(n.vals[k], slots, field+"."+k, depth+1)...)
		}
		return append(segs, literalSegment("}"))
	}
	b.diagf(n, "PF009", field, "unsupported payload value")
	return []*planv0.TemplateSegment{literalSegment("null")}
}
