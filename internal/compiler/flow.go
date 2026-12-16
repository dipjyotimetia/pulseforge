package compiler

import planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"

func (b *builder) checkFlow() {
	for _, sc := range b.ranges {
		if sc.end <= sc.begin || sc.entry < sc.begin || sc.entry >= sc.end {
			continue
		}
		succs := make([][]int, sc.end)
		for i := sc.begin; i < sc.end; i++ {
			succs[i] = b.successors(i, sc.begin, sc.end)
		}
		seen := reach(sc.entry, succs, sc.end)
		for i := sc.begin; i < sc.end; i++ {
			if seen[i] || b.emitted[i].implicit {
				continue
			}
			e := b.emitted[i]
			b.diagf(e.posNode(), "PF002", e.field, "unreachable step")
		}
		// Steps of all scenarios share one array: a reachable step whose
		// next step is past the scenario's last would run the next
		// scenario's steps (or fail with pc out of range).
		for i := sc.begin; i < sc.end; i++ {
			if seen[i] && b.fallsPastEnd(i, sc.end) {
				e := b.emitted[i]
				b.diagf(e.posNode(), "PF002", e.field, "step can run past the scenario's last step; end the scenario with end: true")
				break
			}
		}
		for i := sc.begin; i < sc.end; i++ {
			st := b.emitted[i].step
			if st == nil || st.Opcode != planv0.Opcode_AWAIT {
				continue
			}
			if st.HandleSlot >= sc.slots {
				continue
			}
			if avoids(sc.entry, i, succs, func(j int) bool {
				s := b.emitted[j].step
				return s != nil && s.Opcode == planv0.Opcode_AWAIT_REG && s.HandleSlot == st.HandleSlot
			}) {
				e := b.emitted[i]
				b.diagf(e.posNode(), "PF005", e.field, "await on slot %d is not dominated by awaitReg", st.HandleSlot)
			}
		}
	}
}

func (e emitted) posNode() *yNode {
	line, col := e.line, e.col
	if line <= 0 {
		line = 1
	}
	if col <= 0 {
		col = 1
	}
	return &yNode{file: e.file, line: line, col: col}
}

func (b *builder) successors(i, begin, end int) []int {
	e := b.emitted[i]
	st := e.step
	if st == nil {
		return nil
	}
	var out []int
	add := func(dst int) {
		if dst >= begin && dst < end {
			out = append(out, dst)
		}
	}
	switch st.Opcode {
	case planv0.Opcode_JUMP:
		if !e.unresolved {
			add(int(st.TargetStep))
		}
	case planv0.Opcode_JUMP_IF:
		if !e.unresolved {
			add(int(st.TargetStep))
		}
		add(i + 1)
	case planv0.Opcode_LOOP:
		add(int(st.BodyStart))
		add(int(st.BodyEnd) + 1)
	case planv0.Opcode_FORK:
		if !e.unresolved {
			add(int(st.TargetStep))
		}
		add(i + 1)
	case planv0.Opcode_END:
	default:
		add(i + 1)
	}
	return out
}

// fallsPastEnd reports whether step i can continue at a step >= end.
func (b *builder) fallsPastEnd(i, end int) bool {
	st := b.emitted[i].step
	if st == nil {
		return false
	}
	switch st.Opcode {
	case planv0.Opcode_END, planv0.Opcode_JUMP:
		return false
	case planv0.Opcode_LOOP:
		return int(st.BodyEnd)+1 >= end
	default:
		return i+1 >= end
	}
}

func reach(entry int, succs [][]int, limit int) []bool {
	seen := make([]bool, limit)
	if entry < 0 || entry >= limit {
		return seen
	}
	q := []int{entry}
	seen[entry] = true
	for len(q) > 0 {
		n := q[0]
		q = q[1:]
		for _, s := range succs[n] {
			if s >= 0 && s < limit && !seen[s] {
				seen[s] = true
				q = append(q, s)
			}
		}
	}
	return seen
}

// avoids reports whether target is reachable from entry without traversing a blocked node.
// A blocked entry dominates every later step, so the answer is false.
func avoids(entry, target int, succs [][]int, block func(int) bool) bool {
	if entry == target {
		return !block(entry)
	}
	if block(entry) {
		return false
	}
	seen := map[int]bool{entry: true}
	q := []int{entry}
	for len(q) > 0 {
		n := q[0]
		q = q[1:]
		if block(n) {
			continue
		}
		for _, s := range succs[n] {
			if s == target {
				return true
			}
			if !seen[s] {
				seen[s] = true
				q = append(q, s)
			}
		}
	}
	return false
}
