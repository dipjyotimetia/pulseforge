package compiler

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/extadapter"
)

// sidecarKeys are the keys of an adapters.<name> block that declares a
// sidecar adapter.
var sidecarKeys = map[string]bool{"sidecar": true, "options": true, "kinds": true, "defaultTimeout": true}

// declareSidecars lowers the adapters the plan declares itself:
//
//	adapters:
//	  orders-db:
//	    sidecar: {command: [./bin/pulseforge-sql]}   # or {socket: /run/pf/db.sock}
//	    kinds: [query, exec]
//	    defaultTimeout: 2s
//	    options: {driver: spanner, dsn: secret://env/SPANNER_DSN}
//
// Each becomes a capability (after "http", which keeps adapter id 0 when the
// plan lists no capabilities) whose options carry the launch spec under
// reserved pf. keys and the free-form options as given; op steps name it with
// `op: orders-db`. It runs before the steps are built so they resolve the
// name. A plan that declares none is lowered exactly as before.
func (b *builder) declareSidecars(doc *yNode) {
	n := doc.get("adapters")
	if n == nil || n.kind != yMap {
		return
	}
	names := append([]string(nil), n.keys...)
	slices.Sort(names)
	for _, name := range names {
		node := n.vals[name]
		if node == nil || node.kind != yMap || node.get("sidecar") == nil {
			continue
		}
		field := "adapters." + name
		if b.sidecars == nil {
			b.sidecars = map[string][]string{}
		}
		// Recorded even when invalid, so buildAdapters does not report the
		// block a second time as an unknown built-in.
		b.sidecars[name] = nil
		if extadapter.IsBuiltin(name) {
			b.diagf(node, "PF009", field, "%s is a built-in adapter and cannot be a sidecar; pick another name", name)
			continue
		}
		if !extadapter.ValidName(name) {
			b.diagf(node, "PF009", field, "adapter name %q must be lowercase letters, digits, '_' or '-', start with a letter, at most 32 bytes", name)
			continue
		}
		b.unknownKeys(node, field, sidecarKeys)
		opts := map[string]string{}
		if !b.sidecarLaunch(node.get("sidecar"), field+".sidecar", opts) {
			continue
		}
		if on := node.get("options"); on != nil && on.kind != yNull {
			b.sidecarOptions(on, field+".options", opts)
		}
		if tn := node.get("defaultTimeout"); tn != nil {
			if s, ok := b.optionValue(tn, optDuration, field+".defaultTimeout"); ok {
				opts["default_timeout"] = s
			}
		}
		kinds := b.sidecarKinds(node.get("kinds"), field+".kinds")
		b.sidecars[name] = kinds
		c, idx := b.sidecarCapability(name)
		if idx == 0 {
			// Stream steps, which name no adapter, carry adapter id 0.
			b.diagf(node, "PF009", field, "adapter %s is the first entry of capabilities; list a built-in adapter (such as http) before it", name)
			continue
		}
		if len(kinds) > 0 {
			if len(c.OperationKinds) > 0 && !slices.Equal(c.OperationKinds, kinds) {
				b.diagf(node.get("kinds"), "PF009", field+".kinds", "kinds disagree with capabilities[].operationKinds for %s", name)
			}
			c.OperationKinds = kinds
		}
		if c.Options == nil {
			c.Options = map[string]string{}
		}
		maps.Copy(c.Options, opts)
	}
}

// sidecarCapability returns name's capability, adding it when the plan's
// capabilities do not list it.
func (b *builder) sidecarCapability(name string) (*planv0.Capability, int) {
	for i, c := range b.plan.Capabilities {
		if c.GetAdapter() == name {
			return c, i
		}
	}
	if len(b.plan.Capabilities) == 0 {
		// op: http resolves to adapter 0 in a plan without capabilities;
		// keep that true now that there are some.
		b.plan.Capabilities = append(b.plan.Capabilities, &planv0.Capability{Adapter: "http"})
	}
	c := &planv0.Capability{Adapter: name}
	b.plan.Capabilities = append(b.plan.Capabilities, c)
	return c, len(b.plan.Capabilities) - 1
}

// sidecarLaunch reads sidecar: {command: ...} or sidecar: {socket: ...}.
func (b *builder) sidecarLaunch(n *yNode, field string, opts map[string]string) bool {
	if n == nil || n.kind != yMap {
		b.diagf(n, "PF009", field, "sidecar must be a mapping with command or socket")
		return false
	}
	b.unknownKeys(n, field, map[string]bool{"command": true, "socket": true})
	cn, sn := n.get("command"), n.get("socket")
	if (cn == nil) == (sn == nil) {
		b.diagf(n, "PF009", field, "sidecar needs exactly one of command (the run starts it) or socket (it is already running)")
		return false
	}
	if sn != nil {
		s, ok := sn.str()
		if !ok || strings.TrimSpace(s) == "" {
			b.diagf(sn, "PF009", field+".socket", "socket must be a non-empty path")
			return false
		}
		opts[extadapter.KeySocket] = s
		return true
	}
	var cmd []string
	if s, ok := cn.str(); ok {
		cmd = []string{s}
	} else if cn.kind == ySeq {
		for i, it := range cn.items {
			s, ok := it.str()
			if !ok {
				b.diagf(it, "PF009", fmt.Sprintf("%s.command[%d]", field, i), "command entries must be strings")
				return false
			}
			cmd = append(cmd, s)
		}
	}
	if len(cmd) == 0 || strings.TrimSpace(cmd[0]) == "" {
		b.diagf(cn, "PF009", field+".command", "command must be a program path, or a list of the program and its arguments")
		return false
	}
	opts[extadapter.KeyCommand] = extadapter.EncodeCommand(cmd)
	return true
}

// sidecarOptions copies a declared adapter's options. Values are scalars,
// passed to the adapter's Prepare as text; secret:// values are resolved at
// run time and passed as secrets, never as config.
func (b *builder) sidecarOptions(n *yNode, field string, opts map[string]string) {
	if n.kind != yMap {
		b.diagf(n, "PF009", field, "options must be a mapping of name to value")
		return
	}
	for _, k := range n.keys {
		v := n.vals[k]
		if k == "default_timeout" {
			b.diagf(v, "PF009", field+"."+k, "set defaultTimeout beside options, not inside them")
			continue
		}
		if slices.Contains(extadapter.EngineOptions, k) {
			b.diagf(v, "PF009", field+"."+k, "option %s is set by the run itself (%s are reserved)", k, strings.Join(extadapter.EngineOptions, ", "))
			continue
		}
		if !extadapter.ValidOptionKey(k) {
			b.diagf(v, "PF009", field+"."+k, "option names are letters, digits, '_', '.' or '-' (at most 64) and cannot start with %q", extadapter.ReservedPrefix)
			continue
		}
		text, ok := literalText(v)
		if !ok {
			b.diagf(v, "PF009", field+"."+k, "option values must be scalars (string, number or boolean)")
			continue
		}
		opts[k] = text
	}
}

func (b *builder) sidecarKinds(n *yNode, field string) []string {
	if n == nil || n.kind == yNull {
		return nil
	}
	if n.kind != ySeq {
		b.diagf(n, "PF009", field, "kinds must be a list of op kinds")
		return nil
	}
	var out []string
	for i, it := range n.items {
		s, ok := it.str()
		if !ok || s == "" {
			b.diagf(it, "PF009", fmt.Sprintf("%s[%d]", field, i), "kinds entries must be non-empty strings")
			continue
		}
		if !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}

// checkSidecarOp reports an op on a declared adapter with no kind, or with
// a kind the adapter did not declare. It reports whether opName is one.
func (b *builder) checkSidecarOp(opName string, kindNode *yNode, at *yNode, field string) bool {
	kinds, ok := b.sidecars[opName]
	if !ok {
		return false
	}
	if kindNode == nil {
		b.diagf(at, "PF009", field+".kind", "an op on adapter %s needs a kind", opName)
		return true
	}
	k, _ := kindNode.str()
	if len(kinds) > 0 && !slices.Contains(kinds, k) {
		b.diagf(kindNode, "PF009", field+".kind", "adapter %s has no kind %q (it declares %s)", opName, k, strings.Join(kinds, ", "))
	}
	return true
}
