package svclife

import (
	"fmt"
	"reflect"
	"runtime/debug"
)

var (
	errorType     = reflect.TypeOf((*error)(nil)).Elem()
	lifecycleType = reflect.TypeOf((*Lifecycle)(nil)).Elem()
)

// validateComponentSignature 校验并分析 WithComponent 的 init 构造函数签名（仅反射类型，不调用）。
// 约定签名 func(Lifecycle, dep...) (out..., error?)：
//  1. init 是非 nil 函数、非 variadic；
//  2. 槽 0 必须是 svclife.Lifecycle；槽 1+ 为 DI 依赖（任意类型，不得再是 Lifecycle、不得重复同类型）；
//  3. 出参 0..n 产出 + 末位可选 error（非末位出参不得实现 error 或为 Lifecycle、产出类型不得重复）。
//
// 返回 inputs（依赖入参类型，不含 Lifecycle）与 outputs（产出类型，不含末位 error）。
func validateComponentSignature(name string, init any) (inputs, outputs []reflect.Type, err error) {
	wrap := func(format string, args ...any) error {
		return fmt.Errorf("%w: component %q init "+format,
			append([]any{ErrUnsupportedInitSignature, any(name)}, args...)...)
	}
	if init == nil {
		return nil, nil, wrap("is nil")
	}
	t := reflect.TypeOf(init)
	if t.Kind() != reflect.Func {
		return nil, nil, wrap("is not a function (got %s)", t.Kind())
	}
	// typed-nil 函数值（如 var f func(Lifecycle); WithComponent(name, f)）：接口非 nil 但底层函数为 nil。
	// 若放行，safeCallInit 反射调用会 panic 成 InitError/PanicError，错误分类误导。
	if reflect.ValueOf(init).IsNil() {
		return nil, nil, wrap("is a nil function value")
	}
	if t.IsVariadic() {
		return nil, nil, wrap("must not be variadic")
	}
	// 入参：槽 0 必须是 Lifecycle；槽 1+ 是 DI 依赖。
	if t.NumIn() < 1 || t.In(0) != lifecycleType {
		return nil, nil, wrap("must take svclife.Lifecycle as its first parameter")
	}
	inSeen := make(map[reflect.Type]bool, t.NumIn()-1)
	for i := 1; i < t.NumIn(); i++ {
		in := t.In(i)
		if in == lifecycleType {
			return nil, nil, wrap("svclife.Lifecycle may only appear as the first parameter")
		}
		if inSeen[in] {
			return nil, nil, wrap("has duplicate dependency parameter type %v", in)
		}
		inSeen[in] = true
		inputs = append(inputs, in)
	}
	outputs, err = extractOutputs(t, wrap)
	if err != nil {
		return nil, nil, err
	}
	return inputs, outputs, nil
}

// validateProviderSignature 校验并分析 WithProvider 的取值函数 func() (out..., error?)（仅反射类型，不调用）。
// 须为非 nil 函数、非 variadic、0 入参、至少 1 个非 error 产出；产出约定与 component 出参共用 extractOutputs。
func validateProviderSignature(id string, ctor any) (outputs []reflect.Type, err error) {
	wrap := func(format string, args ...any) error {
		return fmt.Errorf("%w: %s "+format, append([]any{ErrInvalidProvider, any(id)}, args...)...)
	}
	if ctor == nil {
		return nil, wrap("constructor is nil")
	}
	t := reflect.TypeOf(ctor)
	if t.Kind() != reflect.Func {
		return nil, wrap("is not a function (got %s)", t.Kind())
	}
	if reflect.ValueOf(ctor).IsNil() {
		return nil, wrap("is a nil function value")
	}
	if t.IsVariadic() {
		return nil, wrap("must not be variadic")
	}
	if t.NumIn() != 0 {
		return nil, wrap("must take no parameters (got %d); use WithComponent for dependency injection", t.NumIn())
	}
	outputs, err = extractOutputs(t, wrap)
	if err != nil {
		return nil, err
	}
	if len(outputs) == 0 {
		return nil, wrap("must produce at least one non-error value")
	}
	return outputs, nil
}

// extractOutputs 把构造函数的返回类型拆分为「产出（非 error）」与「末位可选 error」，并校验：
//   - 末位若实现 error，视为失败信号（不作产出）；
//   - 非末位产出不得实现 error（除末位 error 外，error-like 不可作 DI 产物，否则污染类型注册表）；
//   - 产出不得为 svclife.Lifecycle（控制句柄由框架注入，不可由用户产出）；
//   - 产出类型不得重复（注入歧义）。
//
// 校验问题用 caller 提供的 wrap（携带各自的哨兵：component→ErrUnsupportedInitSignature；
// provider→ErrInvalidProvider）格式化为 error。
func extractOutputs(t reflect.Type, wrap func(string, ...any) error) ([]reflect.Type, error) {
	end := t.NumOut()
	if end > 0 && t.Out(end-1).Implements(errorType) {
		end-- // 末位 error 是失败信号，不作产出
	}
	outputs := make([]reflect.Type, 0, end)
	seen := make(map[reflect.Type]bool, end)
	for i := 0; i < end; i++ {
		ot := t.Out(i)
		if ot == lifecycleType {
			return nil, wrap("must not produce svclife.Lifecycle")
		}
		if ot.Implements(errorType) {
			return nil, wrap("output #%d type %v implements error (only the trailing return may be error)", i, ot)
		}
		if seen[ot] {
			return nil, wrap("has duplicate output type %v", ot)
		}
		seen[ot] = true
		outputs = append(outputs, ot)
	}
	return outputs, nil
}

// safeCallInit 反射调用 component 的 init：槽 0 注入 Lifecycle，槽 1+ 按入参类型从 store 取已就绪的值
// （拓扑序保证此前已登记，必命中）。panic 一律 recover 成带 Component 的 *PanicError。
// 返回按产出类型索引的值集（不含末位 error）。
func safeCallInit(n *node, lc Lifecycle, store map[reflect.Type]reflect.Value,
) (vals map[reflect.Type]reflect.Value, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &PanicError{Component: n.name, Phase: PhaseInit, Value: r, Stack: debug.Stack()}
		}
	}()
	fn := reflect.ValueOf(n.init)
	args := make([]reflect.Value, 0, len(n.inputs)+1)
	args = append(args, reflect.ValueOf(lc))
	for _, inT := range n.inputs {
		v, ok := store[inT] // 拓扑序保证已就绪；typed-nil 产物持有合法的 nil reflect.Value
		if !ok {
			// 不变量：buildGraph 已校验可满足性、拓扑序保证产出者先行，此处必命中。
			// 兜底转成清晰诊断，避免未来重构破坏不变量时退化成晦涩的 reflect panic。
			return nil, fmt.Errorf("svclife: internal: component %q dependency %v missing from value store",
				n.name, inT)
		}
		args = append(args, v)
	}
	return parseProductValues(fn.Call(args))
}

// safeCallProvider 反射调用 WithProvider 的取值函数（0 入参），解析产出值。
// panic 一律 recover 成带 id（provider#<regIndex>）的 *PanicError，由 caller 包进 InitError。
func safeCallProvider(id string, ctor any) (vals map[reflect.Type]reflect.Value, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &PanicError{Component: id, Phase: PhaseInit, Value: r, Stack: debug.Stack()}
		}
	}()
	return parseProductValues(reflect.ValueOf(ctor).Call(nil))
}

// isNil 处理 typed-nil：对可为 nil 的 kind 用 IsNil 判定，避免 (*MyErr)(nil) 装箱成
// 非 nil interface 导致误判失败。
func isNil(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

// errFromValue 把「末位是 error」的返回值安全转 error：仅当其本身为 nil（nil-able kind 经 isNil 判定）
// 才归 nil；声明为 error 接口却装箱了 typed-nil 指针 ((*T)(nil)) 的返回值 IsNil()==false，按非 nil 处理。
func errFromValue(v reflect.Value) error {
	if isNil(v) {
		return nil
	}
	e, _ := v.Interface().(error)
	return e
}

// parseProductValues 解析构造函数的反射返回值：末位若实现 error 则作失败信号（非 nil 即返回 err），
// 其余按各自的「声明返回类型」（reflect.Value.Type，保留接口静态类型、不被 any 擦除）索引为产出值集。
// component 与 provider 共用此解析（返回值约定一致）。
func parseProductValues(rets []reflect.Value) (map[reflect.Type]reflect.Value, error) {
	end := len(rets)
	if end > 0 && rets[end-1].Type().Implements(errorType) {
		end--
		if err := errFromValue(rets[end]); err != nil {
			return nil, err
		}
	}
	vals := make(map[reflect.Type]reflect.Value, end)
	for i := 0; i < end; i++ {
		// typed-nil 产物（如 (*T)(nil)）仍登记：消费者拿到 nil，由消费者负责（注入命中用 map 的 ok 判定）。
		vals[rets[i].Type()] = rets[i]
	}
	return vals, nil
}
