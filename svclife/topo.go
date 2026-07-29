package svclife

import (
	"fmt"
	"reflect"
	"sort"

	"go.uber.org/multierr"
)

// analyzeRegistrations 做「节点级」校验 + 签名分析（multierr 口径，一次性收集所有问题）：
//   - kindComponent：name 空/重复 + 形态校验（首参 Lifecycle、依赖入参、出参/末位 error），抽取 inputs/outputs；
//   - kindProvider：不做 name 校验，按 func()(out..., error?) 形态校验并抽取 outputs。
//
// 返回 components（kindComponent，按 regIndex 升序）、providers（kindProvider，按 regIndex 升序）与节点级错误。
// 图级校验（产出者唯一性 / 可满足性 / 未知依赖 / 环）留给 buildGraph，仅在节点级全部通过后执行。
func analyzeRegistrations(regs []*registration) (components []*node, providers []*provider, errs []error) {
	seen := make(map[string]bool, len(regs))
	for _, r := range regs {
		switch r.kind {
		case kindProvider:
			outputs, err := validateProviderSignature(r.id, r.init)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			providers = append(providers, &provider{registration: r, outputs: outputs})
		default: // kindComponent
			switch {
			case r.name == "":
				errs = append(errs, fmt.Errorf("%w (registration #%d)", ErrEmptyComponentName, r.regIndex))
			case seen[r.name]:
				errs = append(errs, fmt.Errorf("%w: %q", ErrDuplicateComponent, r.name))
			default:
				seen[r.name] = true
			}
			inputs, outputs, err := validateComponentSignature(r.name, r.init)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			components = append(components, &node{registration: r, inputs: inputs, outputs: outputs})
		}
	}
	return components, providers, errs
}

// producerRef 指向一个类型的产出者：component 有对应 node（需建 producer→consumer 顺序边）；
// provider 是构造前预置的值（node==nil，无顺序约束、不建边）。
type producerRef struct {
	id   string
	node *node
}

// describe 给出产出者在诊断报文里的可读标识，区分 component 与 provider，
// 避免「用户组件恰好命名为 provider#0」时与内置 provider id 混淆（john 评审）。
func (r producerRef) describe() string {
	if r.node != nil {
		return fmt.Sprintf("component %q", r.id)
	}
	return r.id // provider#<regIndex>
}

// edgeKey 标识一条有向边（producer→consumer），用于去重（同一对既有 DependsOn 又有 DI 边只算一次）。
type edgeKey struct{ from, to string }

// buildGraph 做「图级」校验并产出 component 拓扑序：
//  1. 建全局产出者注册表（按 regIndex 升序混合登记 provider 各返回类型 + component 各出参；
//     重复 ⇒ ErrDuplicateProvider，并标记该类型不建边）；
//  2. 为每个 component 的 DI 入参解析产出者（无 ⇒ ErrUnsatisfiedDependency；
//     component 产出者建顺序边 producer→consumer，provider 预置值不建边）；
//  3. DependsOn 边（含未知依赖 ⇒ ErrUnknownDependency）；DI 边与 DependsOn 边合并进去重边集合；
//  4. 若已收集到「重复产出 / 缺产出者 / 未知依赖」⇒ 在环检测前返回（图不完整时环结论不可信）；
//  5. Kahn 入度法排序（合并边），同层按 regIndex 升序 tie-break；无法排完 ⇒ findCycle 报环（含 DI 边/自环）。
func buildGraph(components []*node, providers []*provider) ([]*node, error) {
	byName := make(map[string]*node, len(components))
	for _, n := range components {
		byName[n.name] = n
	}

	var errs []error

	// ---- 1) 全局产出者注册表（regIndex 升序混合扫描，使 ErrDuplicateProvider 的「首个产出者」稳定）。 ----
	type producerEntry struct {
		regIndex int
		ref      producerRef
		outputs  []reflect.Type
	}
	entries := make([]producerEntry, 0, len(components)+len(providers))
	for _, p := range providers {
		entries = append(entries, producerEntry{p.regIndex, producerRef{id: p.id}, p.outputs})
	}
	for _, n := range components {
		entries = append(entries, producerEntry{n.regIndex, producerRef{id: n.name, node: n}, n.outputs})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].regIndex < entries[j].regIndex })

	producerByType := make(map[reflect.Type]producerRef)
	duplicate := make(map[reflect.Type]bool)
	for _, e := range entries {
		for _, t := range e.outputs {
			if prev, ok := producerByType[t]; ok {
				duplicate[t] = true // 保留首个产出者仅为报文；不据此建边
				errs = append(errs, fmt.Errorf("%w: type %v produced by both %s and %s",
					ErrDuplicateProvider, t, prev.describe(), e.ref.describe()))
				continue
			}
			producerByType[t] = e.ref
		}
	}

	// ---- 合并边集合：adj（前向，喂 Kahn）+ preds（前驱，喂 findCycle）+ indeg；去重与入度自增绑定。 ----
	edges := make(map[edgeKey]bool)
	adj := make(map[string][]*node, len(components))
	preds := make(map[string][]*node, len(components))
	indeg := make(map[string]int, len(components))
	for _, n := range components {
		indeg[n.name] = 0
	}
	addEdge := func(from, to *node) {
		k := edgeKey{from: from.name, to: to.name}
		if edges[k] {
			return // 同一对 (from,to) 只算一次入度，避免 Kahn 误判/卡死
		}
		edges[k] = true
		adj[from.name] = append(adj[from.name], to)
		preds[to.name] = append(preds[to.name], from)
		indeg[to.name]++
	}

	// ---- 2) DI 边：为每个 component 的依赖入参解析产出者并建边。 ----
	for _, n := range components {
		for _, inT := range n.inputs {
			if duplicate[inT] {
				continue // 产出者不唯一 ⇒ 不建边（避免连到任意首个产出者污染图/环诊断）
			}
			ref, ok := producerByType[inT]
			if !ok {
				errs = append(errs, fmt.Errorf("%w: component %q needs %v, no provider",
					ErrUnsatisfiedDependency, n.name, inT))
				continue
			}
			if ref.node != nil {
				addEdge(ref.node, n) // component 产出者：顺序边（producer 先于 consumer）；自产自消 ⇒ 自环
			}
			// provider 预置值（ref.node==nil）：构造开始前已就绪，无顺序约束 ⇒ 不建边
		}
	}

	// ---- 3) DependsOn 边（含未知依赖）。 ----
	for _, n := range components {
		for _, dep := range n.dependsOn {
			from, ok := byName[dep]
			if !ok {
				errs = append(errs, fmt.Errorf("%w: component %q depends on %q", ErrUnknownDependency, n.name, dep))
				continue
			}
			addEdge(from, n) // dep 是 n 的前驱；DependsOn 自指 ⇒ 自环
		}
	}

	// ---- 4) 「边不可信」错误优先于环检测：图不完整时环结论无意义，直接返回。 ----
	if len(errs) > 0 {
		return nil, multierr.Combine(errs...)
	}

	// findCycle 的前驱列表按 regIndex 排序，使环路径稳定可测（与边来源无关）。
	for name := range preds {
		ps := preds[name]
		sort.Slice(ps, func(i, j int) bool { return ps[i].regIndex < ps[j].regIndex })
	}

	// ---- 5) Kahn + regIndex tie-break（components 已按 regIndex 升序，迭代顺序确定）。 ----
	visited := make(map[string]bool, len(components))
	result := make([]*node, 0, len(components))
	for len(result) < len(components) {
		var pick *node
		for _, n := range components {
			if visited[n.name] || indeg[n.name] != 0 {
				continue
			}
			if pick == nil || n.regIndex < pick.regIndex {
				pick = n
			}
		}
		if pick == nil {
			cyc := findCycle(components, preds, visited)
			return nil, fmt.Errorf("%w: %v", ErrCyclicDependency, cyc)
		}
		visited[pick.name] = true
		result = append(result, pick)
		for _, m := range adj[pick.name] {
			indeg[m.name]--
		}
	}
	return result, nil
}

// findCycle 在「未拓扑落定」的剩余子图中用三色 DFS 沿合并前驱集合（含 DI 边、DependsOn 边、自环）
// 提取一条具体环路（形如 [a b c a]，即 a 依赖 b 依赖 c 依赖 a）。placed 为已落定（不在环上）的节点集。
// 只报环本身，不标注每条边来自 DependsOn 还是 DI。
func findCycle(components []*node, preds map[string][]*node, placed map[string]bool) []string {
	const (
		white = 0
		gray  = 1
		black = 2
	)
	color := make(map[string]int, len(components))
	var stack []string
	var cycle []string

	var dfs func(name string) bool
	dfs = func(name string) bool {
		color[name] = gray
		stack = append(stack, name)
		for _, p := range preds[name] {
			if placed[p.name] {
				continue // 已拓扑落定的前驱不可能在环里
			}
			switch color[p.name] {
			case white:
				if dfs(p.name) {
					return true
				}
			case gray:
				// 回边：从 stack 中 p 首次出现处截取，闭合成环（自环时 p==name，得 [name name]）。
				idx := 0
				for i, s := range stack {
					if s == p.name {
						idx = i
						break
					}
				}
				cycle = append(cycle, stack[idx:]...)
				cycle = append(cycle, p.name)
				return true
			}
		}
		stack = stack[:len(stack)-1]
		color[name] = black
		return false
	}

	for _, n := range components {
		if placed[n.name] || color[n.name] != white {
			continue
		}
		if dfs(n.name) {
			return cycle
		}
	}
	return cycle
}
