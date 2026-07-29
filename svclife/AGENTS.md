# svclifev2 工程规范

svclife 是服务启停生命周期管理框架，是 hive 仓库（`github.com/legamerdc/hive`）的 `svclife` 包。**单一事实来源**：`svclife/README.md`（设计：为什么这么设计 + 它应该是什么样）与**实际代码**（实现行为的唯一事实来源）。本文件只约定「工程协作规范」，不重复设计内容。

> 沟通与提交信息统一使用中文。

---

## 1. 包与文件划分（借鉴 uber fx）

**默认扁平单包**：实现代码放在 `svclife/` 目录下的 `package svclife`，按「概念/职责」拆文件，**禁止**按类型堆 `types.go` / `interfaces.go` / `utils.go` 这类大杂烩文件。文件名即概念名。

- **现有文件划分**（新增代码先归入这些已有文件，不要随手新造杂项文件）：`app.go` / `component.go` / `option.go` / `state.go` / `topo.go` / `init_runner.go` / `phase_runner.go` / `shutdown.go` / `errors.go` / `log.go` / `doc.go`。
- **errors.go** 集中放哨兵错误与错误类型（被多文件引用的小集合）。
- **包级文档**（若写）放 `doc.go`。

**何时拆分新文件**：按「概念边界」拆，不按行数硬切。出现以下情况才拆：

- 一个文件承担了**多个不相关职责**；或
- 显著超过经验阈值（~600 行）且内部已能清晰按概念分组。
- ❌ 不要为单个小函数新建文件——归入最贴近的概念文件。

**何时拆 `internal/` 子包**：放「不对外暴露、但需跨文件复用」的实现细节（参考 fx 的 `internal/`）。不要为「将来可能用到」提前拆。

**何时拆公开子包**：仅当出现**独立、稳定、可被外部单独引用**的 API 面（参考 fx 的 `fxevent` / `fxtest`，如未来的测试辅助包）。默认不拆。

**平台差异**：用构建标签后缀文件（如 `signal_unix.go` / `signal_windows.go`），参考 fx 的 `app_unixes.go` / `app_windows.go`。

## 2. 测试约定

- **就近放置**：`xxx_test.go` 与被测文件同目录、同概念命名。
- **默认黑盒**：外部测试包 `svclife_test`，验证公开 API 行为。
- **白盒单列**：确需访问私有符号时，单列 `xxx_internal_test.go`（`package svclife`），参考 fx 的 `app_internal_test.go`。
- 覆盖关键路径：状态转换、回滚、超时（Wait / Leak）、panic、反射签名、New 内 init 失败、DI（注入 / 边推导 / 可满足性 / 环）。

## 3. 文档与事实来源

遵循仓库根 `CLAUDE.md` 的文档归属规则：**设计**进 README，**用法**进代码注释。

- **`svclife/README.md`** 是唯一的设计文档：记录「为什么这么设计」与「它应该是什么样」。设计有变更时同步更新它。
- **API 语义、参数、调用约束**写在 Go 注释里（包注释放 `doc.go`），README 不重复。
- **实际代码** 是实现行为的唯一事实来源。README 与代码若有出入，以代码为准，并回写 README 使其重新对齐。
- 不再维护 plan / progress / decisions / spec 等过程文档。

## 4. 其它

- **包路径**：`github.com/legamerdc/hive/svclife`（hive 仓库的子包，非独立 module）。
- **日志**：统一走包级 `github.com/legamerdc/hive/logger`，不自建 logger。
- **Commit message**：中文，遵循约定式提交（`feat:` / `fix:` / `refactor:` / `test:` / `docs:` / `chore:` …），主题行 + 编号列表详述。

