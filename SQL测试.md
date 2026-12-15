# slfdb SQL 层严苛测试方案

本文档定义 `slfdb` SQL 入口（`crates/slfdb-sql`，通过 `crates/slfdb` 的可选 `sql` feature 暴露）的单元测试、事务状态机测试、边界用例（Edge Cases）、多节点分布式 SQL 一致性测试、故障注入测试与 SQLite 对拍验证方案。测试目标是对标 SQLite 的可靠性标准，确保在完整 DataFusion 执行引擎与 `slfdb` 五类 KV 语义之上实现零静默数据损坏、零跨类型事务串台、零半写状态与确定性可复现。

## 1. 测试范围与架构基线

`slfdb-sql` 建立在既有五层架构之上，保持核心存储与同步层的零污染边界：

| 层级 / 模块 | 职责 | 测试边界 |
| --- | --- | --- |
| `slfdb-sql::codec` | TiDB -> TiKV 风格表/列 ID 分配、主键保序文本编码（`pk_ord`）、行/列值编码、JSON <-> `y-octo` 递归 Diff 编解码 | 纯单元测试 + 属性测试（Proptest），零网络与磁盘依赖 |
| `slfdb-sql::catalog` | DDL 拦截（`CREATE/DROP/ALTER/TRUNCATE`）、`WITH (type = ...)` 解析、同步/本地 Catalog 持久化 | Schema 合法性、重启恢复、跨节点 DDL 同步与冲突检测 |
| `slfdb-sql::txn` | `SlfdbSession` 显式事务状态机、跨表类型互斥检查、读写路由（`PessimisticTxn` / `OptimisticTxn` / `ReadTxn`） | 全组合 5×5 跨类型报错矩阵、RYOW、隔离级别、超时/崩溃回滚 |
| `slfdb-sql::provider` | DataFusion `TableProvider`（`scan` / `insert_into` / `update` / `delete_from` / `truncate`）、下推与本地二级索引 | 谓词/投影/Limit 下推等价性、Halloween 问题、索引一致性 |
| 底层四核心 crate | `slfdb-core` / `slfdb-store` / `slfdb-watch` / `slfdb-sync` | 编译期校验零 `datafusion`、零 `arrow`、零 `iroh` 依赖泄露；补齐 `docs:` 底层 HLC 墓碑语义 |

### 1.1 五类 SQL 表与底层 KV 映射基线

| SQL 表类型 | 建表语法 | 底层前缀 | 存储粒度 | 事务与同步语义 |
| --- | --- | --- | --- | --- |
| `SYNC`（默认） | 省略 `WITH` 或 `WITH (type = 'SYNC')` | `sync:` | 行级（`sync:t/<tid>/r/<pk_ord>`） | 悲观在线多数派前缀锁 + `PessimisticTxn`；离线/无多数派写报错 |
| `CRDT` | `WITH (type = 'CRDT'[, policy = 'LWW'|'MV'])` | `crdt:` | 列级（`crdt:t/<tid>/r/<pk_ord>/c/<cid>` + `c/0000`） | 乐观本地写 + `OptimisticTxn`；离线并发改不同列自动合并 |
| `DOCS` | `WITH (type = 'DOCS')`（强制主键 + 恰好 1 个 `JSON` 列） | `docs:` | 行级（`docs:t/<tid>/r/<pk_ord>`，Yjs V1 `y_octo::Doc`） | 乐观本地写 + `OptimisticTxn`；写入自动 JSON 递归 Diff 映射至 `y-octo`（Object->Map / String->Text / Array->Array），支持 HLC 墓碑 `DELETE` |
| `LOCL` | `WITH (type = 'LOCL')` | `locl:` | 行级（`locl:t/<tid>/r/<pk_ord>`） | 本地持久化（`redb`），永不进入网络同步 |
| `MEMO` | `WITH (type = 'MEMO')` | `memo:` | 行级（`memo:t/<tid>/r/<pk_ord>`） | 纯内存易失存储，受 `max_memo_entries` LRU 约束，永不落盘与同步 |

说明：二级索引统一作为本地派生数据存放在 `locl:t/<tid>/i/<idx_id>/<val_ord>/<pk_ord>`，由本地写路径与 `WatchBus` 维护，绝不同步到网络。

## 2. 编译期边界与 Key/编码单元测试（`T-SQL-ARCH` / `T-SQL-KEY`）

### 2.1 编译期与依赖隔离检查

1. **核心层零泄露**：CI 校验 `cargo tree -p slfdb-core -p slfdb-store -p slfdb-sync -p slfdb-watch` 输出不包含 `datafusion`、`arrow`、`sqlparser`、`iroh`。
2. **Feature 矩阵编译**：`cargo check -p slfdb --no-default-features`、`cargo check -p slfdb --no-default-features --features sql`、`cargo check --workspace --all-targets` 全部通过且无新警告。
3. **DataFusion 精简依赖**：校验 `cargo tree -p slfdb-sql` 不引入 `parquet`、`object_store` 等文件湖重型依赖。
4. **泛型 `PeerId` 透传**：`SlfdbSqlEngine<P>` 与 `SlfdbSession<P>` 必须同时在 `TestPeerU64`、`TestPeerBytes([u8; 32])`、`TestPeerVar(String)` 三种 `PeerId` 上编译并运行通过。

### 2.2 TiDB 风格 Key 映射与保序编码测试

| 用例编号 | 测试目标 | 核心断言 |
| --- | --- | --- |
| `T-SQL-KEY-01` | 定宽 ID 防前缀碰撞 | `tid`（8 位 hex `u32`）与 `cid`（4 位 hex `u16`）严格定宽；表 ID `1`（`00000001`）与 `16`（`00000010`）前缀互不包含。 |
| `T-SQL-KEY-02` | 全标量类型保序编码 | 覆盖 `INT8/16/32/64`（含 `MIN`、`-1`、`0`、`1`、`MAX`）、`UINT`、`FLOAT32/64`（含 `-inf`、`-0.0`、`+0.0`、`+inf`、`NaN` 确定序）、`BOOL`、`DATE`、`TIMESTAMP`、`UUID`、`TEXT`、`BINARY`；属性测试断言 `a < b ⇔ pk_ord(a) < pk_ord(b)`（UTF-8 字典序）且 `decode(encode(x)) == Ok(x)`。 |
| `T-SQL-KEY-03` | 特殊字符与 UTF-8 边界 | 主键含空串 `""`、`/`、`:`、`\0`、换行、中文、4 字节 Emoji、组合音标；编码结果均为合法 UTF-8 且不含路径分隔符 `/`，不破坏前缀切分。 |
| `T-SQL-KEY-04` | 复合主键无歧义切分 | `("a", "bc")` 与 `("ab", "c")`、`("a", "")` 与 `("", "a")` 的复合 `pk_ord` 绝不碰撞，且按首列、次列字典序严格保序。 |
| `T-SQL-KEY-05` | Key 长度上限防护 | 构造超长主键使最终 Key 字节数超过 `DEFAULT_MAX_KEY_BYTES (1024)`；断言入口直接返回 `LimitExceeded`，不截断、不 panic。 |
| `T-SQL-KEY-06` | `CRDT` 行存在标记 `c/0000` | 插入全非主键列均为 `NULL` 的行，断言写入 `c/0000` 标记；能准确区分“行存在但列全为 NULL”与“行不存在”。 |
| `T-SQL-KEY-07` | `DOCS` JSON <-> `y-octo` 编解码往返 | 覆盖 JSON 对象、深层嵌套数组、带稳定 `id` 的富文本块（ProseMirror/TipTap 风格）、Unicode/Emoji 字符串、整数/浮点/布尔/`null`；断言挂载于统一根键（如 `"root"`）的 `y_octo::Doc` 无损往返，且连续 `UPDATE` 仅产生最小增量 update 而非重建空文档。 |

## 3. DDL、Catalog 与 `WITH` 语法测试（`T-SQL-DDL`）

- **`T-SQL-DDL-01` `WITH` 语法与默认值**：
  - 省略 `WITH` 的 `CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)` 必须默认创建为 `SYNC` 表。
  - `WITH (type = 'SYNC')`、`WITH (type = 'CRDT')`、`WITH (type = 'DOCS')`、`WITH (type = 'LOCL')`、`WITH (type = 'MEMO')` 及大小写混合（如 `'crdt'`、`TYPE = 'Docs'`、`TYPE = 'Locl'`）均正确解析。
  - `WITH (type = 'CRDT', policy = 'LWW')` 与 `policy = 'MV'` 正确绑定底层 `CrdtPolicy`；在非 `CRDT` 表（含 `DOCS` / `SYNC` / `LOCL` / `MEMO`）上指定 `policy` 报错。
- **`T-SQL-DDL-02` 非法建表选项与 `DOCS` 列约束拒绝**：
  - `WITH (type = 'INVALID')`、未知选项 `WITH (foo = 'bar')`、重复选项 `WITH (type = 'SYNC', type = 'CRDT')`、空类型 `WITH (type = '')` 全部返回明确错误，且 Catalog 不留下脏元数据。
  - `WITH (type = 'DOCS')` 专属列约束：缺少 `PRIMARY KEY`、无非主键列、非主键列数量 `> 1`（混入多余标量列）、或唯一非主键列类型不是 `JSON`（如 `TEXT` / `BIGINT` / `BYTEA`）时，全部在建表阶段明确拒绝。
- **`T-SQL-DDL-03` 主键与列约束校验**：
  - 同步表（`SYNC` / `CRDT` / `DOCS`）支持单列与复合 `PRIMARY KEY`；测试 `NOT NULL`、`DEFAULT` 表达式、重复列名、重复 `PRIMARY KEY` 声明报错。
  - 校验未声明 `PRIMARY KEY` 时的既定策略（显式拒绝同步表无主键，或对非 `DOCS` 表生成不碰撞的 UUID/ULID 隐藏主键），确保多节点离线绝不因自增 ID 冲突。
- **`T-SQL-DDL-04` 表生命周期与 Schema 演进**：
  - `CREATE TABLE IF NOT EXISTS` 幂等；重名建表报错。
  - `DROP TABLE` / `DROP TABLE IF EXISTS` 清理 Catalog 与底层行数据及本地二级索引；删除不存在表按是否带 `IF EXISTS` 正确行为。
  - `TRUNCATE TABLE` 清空表内所有行（`SYNC` 表走表级前缀锁原子清空，`CRDT` / `DOCS` 表写入对应墓碑），保留表结构。
  - `ALTER TABLE ADD COLUMN`（带/不带 `DEFAULT`）、`DROP COLUMN`、`RENAME COLUMN`、`RENAME TABLE`：验证基于 `tid`/`cid` 重命名不搬迁 KV 数据；旧行读取新增列返回默认值或 `NULL`；删除列后再新增同名列获得新 `cid`，绝不读出已删列的旧数据；对 `DOCS` 表执行 `ADD COLUMN` / `DROP COLUMN`（破坏“主键 + 1 个 JSON 列”不变量）必须明确拒绝，`RENAME TABLE` / `RENAME COLUMN` 正常允许。
- **`T-SQL-DDL-05` Catalog 持久化与跨节点同步**：
  - 重启后 `SYNC` / `CRDT` / `DOCS` / `LOCL` 表结构与数据完整恢复；`MEMO` 表数据清空，表结构按重启策略正确处理。
  - 节点 A 创建 `CRDT` / `SYNC` / `DOCS` 表并写入数据，节点 B 重连同步后自动加载 Catalog，可直接 `SELECT` 新表。
  - 节点 A 创建 `LOCL` / `MEMO` 表后，节点 B 绝不收到其 Catalog 或行数据。
  - 两节点离线并发创建同名表：若 Schema 完全一致则确定性收敛；若类型或列定义冲突则返回明确冲突诊断，不静默错解码。

## 4. 事务状态机与跨表类型隔离测试（`T-SQL-TXN`）

本节是 `slfdb-sql` 稳定性的核心防线，覆盖自动提交、显式事务、隔离性、锁竞争与**跨表类型严格报错**。

### 4.1 跨表类型同事务严格报错矩阵（5×5）

规则：**一个活跃的写事务在首次触达某张表时即绑定该表的 `TableType`（`SYNC` / `CRDT` / `DOCS` / `LOCL` / `MEMO`）；同一事务内后续对任何不同 `TableType` 的表执行写操作（以及读写事务中混用不同类型表）必须立即返回 `SqlError::TxnTableTypeMismatch` / `TxnModeMismatch`**。

以下全部 20 组有序跨类型对必须逐一单测覆盖（含 `INSERT`、`UPDATE`、`DELETE` 任意组合）：

| 事务内先操作的表类型 | 随后操作的表类型 | 预期结果 | 附加不变量断言 |
| --- | --- | --- | --- |
| `SYNC` | `CRDT` / `DOCS` / `LOCL` / `MEMO`（4 组） | **必报错** | 报错后事务不提交任何部分写入；已申请的 `SYNC` 锁在 `ROLLBACK` 或会话结束时干净释放 |
| `CRDT` | `SYNC` / `DOCS` / `LOCL` / `MEMO`（4 组） | **必报错** | 报错前暂存的 `CRDT` 写入不落盘、不广播、不触发 Watch |
| `DOCS` | `SYNC` / `CRDT` / `LOCL` / `MEMO`（4 组） | **必报错** | 报错前暂存的 `DOCS` Yjs update 或墓碑不落盘、不广播、不触发 Watch |
| `LOCL` | `SYNC` / `CRDT` / `DOCS` / `MEMO`（4 组） | **必报错** | 本地 `redb` 保持事务开始前快照不变 |
| `MEMO` | `SYNC` / `CRDT` / `DOCS` / `LOCL`（4 组） | **必报错** | 内存表未提交修改彻底回滚，不留脏键 |
| 同类型多表（如两张 `SYNC` 表、两张 `CRDT` 表或两张 `DOCS` 表） | 同类型另一张表 | **允许并原子提交** | 两张同类型表的写入在同一底层事务中全有或全无提交 |

补充测试：
- **反向顺序对称性**：同一对表 `(A, B)` 按“先写 A 再写 B”与“先写 B 再写 A”均必须报错。
- **报错后的事务态保护**：跨类型报错后，若用户忽略错误继续执行 `COMMIT`，必须拒绝提交（或要求显式 `ROLLBACK`），绝不允许把报错前的半截写集静默提交落盘。
- **纯只读事务跨表查询**：验证 `BEGIN READ ONLY` 下执行跨类型只读 `SELECT ... JOIN`（例如 `SYNC` 表 `JOIN` `CRDT` 表 `JOIN` `DOCS` 表 `JOIN` `LOCL` 表）可读到一致本地快照；而在 `BEGIN READ ONLY` 内尝试任意写操作必须立即报错。

### 4.2 事务全生命周期与异常用例

| 用例编号 | 场景 | 测试步骤与断言 |
| --- | --- | --- |
| `T-SQL-TXN-01` | 自动提交原子性 | 无 `BEGIN` 时执行批量 `INSERT`（100 行，第 50 行主键冲突、非法 JSON 或违反 `NOT NULL`）；断言整条语句 0 行写入，前 49 行全部回滚。 |
| `T-SQL-TXN-02` | Read-Your-Own-Writes (RYOW) | 事务内依次执行 `INSERT (1, 'a')` -> `SELECT`（可见 `'a'`）-> `UPDATE SET v='b'` -> `SELECT`（可见 `'b'`）-> `DELETE` -> `SELECT`（0 行）-> 再 `INSERT (1, 'c')` -> `COMMIT`；对 `DOCS` 表同样验证事务内多次 JSON `UPDATE` 与 `DELETE` 后重建的 RYOW 可见性，未提交前另一并发会话完全不可见。 |
| `T-SQL-TXN-03` | `ROLLBACK` 彻底性 | 事务内对 `SYNC` / `CRDT` / `DOCS` / `LOCL` / `MEMO`（分别独立事务）执行 `INSERT + UPDATE + DELETE` 后 `ROLLBACK`；断言主表、二级索引、`WatchBus`（0 事件）、网络层（0 发包）均无任何残留。 |
| `T-SQL-TXN-04` | 非法事务控制语句 | 未 `BEGIN` 时执行 `COMMIT` / `ROLLBACK` 报错；活跃事务内重复 `BEGIN` 报错且不丢失原事务上下文；`COMMIT` / `ROLLBACK` 完成后可立即开启新事务。 |
| `T-SQL-TXN-05` | 空事务与纯读后写 | `BEGIN; COMMIT;` 与 `BEGIN; ROLLBACK;` 正常无副作用；`BEGIN; SELECT ... FROM sync_t; UPDATE sync_t ...; COMMIT;` 正常绑定类型并提交；`BEGIN; SELECT ... FROM crdt_t; UPDATE sync_t ...;` 在严格模式下明确报错或按既定读写绑定规则校验。 |
| `T-SQL-TXN-06` | 会话 Drop / 断连自动回滚 | 开启 `SYNC` 事务写入并持有前缀锁，不调用 `COMMIT` 直接 drop `SlfdbSession`；断言悲观锁立刻释放、未提交数据丢弃、其他会话立即可写同一行。 |
| `T-SQL-TXN-07` | 事务内 DDL 拦截 | 活跃事务内执行 `CREATE TABLE` / `DROP TABLE` / `ALTER TABLE`；断言返回明确错误（禁止隐式提交破坏事务边界），且原事务保持可回滚。 |
| `T-SQL-TXN-08` | `SYNC` 行级锁并发与表级锁退化 | 会话 1 与会话 2 并发更新同一 `SYNC` 表的**不同主键行** -> 锁前缀 `sync:t/<tid>/r/<pk1>` 与 `<pk2>` 不重叠，双双成功；更新**同一主键行** -> 一个成功、另一个 `LockContention`；无主键条件的范围 `UPDATE` -> 申请表级锁 `sync:t/<tid>/r/`，与该表内任何单行写互斥。 |
| `T-SQL-TXN-09` | `SYNC` 锁 TTL 过期与旧 Token 拒绝 | 事务内获取 `SYNC` 锁后，用 `SimClock` 推进超过锁 TTL；另一节点随后获得更高 `fencing_token` 并提交；原会话调用 `COMMIT` 必须返回 `LockExpired` / `StaleFencingToken`，绝不覆盖新提交。 |
| `T-SQL-TXN-10` | `SYNC` 离线 / 多数派不足与错误提示 | 2 节点集群断连 1 节点（或 3 节点断连 2 节点）时执行 `SYNC` 表写事务；断言返回 `NoQuorum`，且错误消息包含提示“当前表为默认 SYNC 表，离线写入需在建表时指定 `WITH (type = 'CRDT')`”。 |
| `T-SQL-TXN-11` | `CatchingUp` 闸门拦截 | 离线回归节点处于 `CatchingUp` 状态时执行 `SYNC` 表写事务，断言立即返回 `CatchingUp` 错误；追平切换 `Online` 后同一语句成功。 |
| `T-SQL-TXN-12` | 快照读隔离（Snapshot Isolation） | 会话 1 开启 `BEGIN READ ONLY` 并读取行 `id=1`；会话 2 修改并提交 `id=1`；会话 1 在同一只读事务内再次读取 `id=1`，断言仍看到快照开启时的旧值（无不可重复读、无幻读）。 |
| `T-SQL-TXN-13` | 事务规模上限边界 | 单事务内写入超过 `DEFAULT_MAX_TXN_OPS (10,000)` 条 KV 或总字节数超过 `DEFAULT_MAX_TXN_BYTES (64 MiB)`；断言返回 `LimitExceeded` 且完整回滚。 |
| `T-SQL-TXN-14` | `SAVEPOINT` 行为（支持或显式拒绝） | 若实现 `SAVEPOINT`：测试多层嵌套、同名覆盖、`ROLLBACK TO` 部分撤销后主事务成功 `COMMIT`；若首期未实现：断言返回明确 `Unsupported` 且不污染活跃事务状态。 |

## 5. SQL 语义与 SQLite 级 Edge Cases（`T-SQL-EDGE`）

### 5.1 三值逻辑（3VL）与 `NULL` 语义

- `NULL = NULL`、`NULL != NULL`、`NULL < 1` 在 `WHERE` 中均不匹配；`IS NULL`、`IS NOT NULL`、`IS DISTINCT FROM`、`IS NOT DISTINCT FROM` 行为准确。
- `x NOT IN (1, NULL)` 恒返回空集；`x IN (1, NULL)` 当 `x = 1` 时返回真。
- `ORDER BY col ASC/DESC NULLS FIRST/LAST` 排序稳定准确。
- 聚合边界：空表上 `COUNT(*) = 0`、`SUM/AVG/MIN/MAX = NULL`；全 `NULL` 列上 `COUNT(*) = N`、`COUNT(col) = 0`。
- 空字符串 `''` 与 `NULL` 严格区分（不发生 Oracle 式的空串转 NULL 退化）。

### 5.2 数值、类型转换与值大小边界

- 整数溢出（`i64::MAX + 1`、`i64::MIN - 1`、`i64::MIN / -1`）与整数除零（`1 / 0`）返回明确算术错误，不 panic。
- 浮点边界：`-0.0 = +0.0`、`NaN` 比较与 `GROUP BY` / `ORDER BY` 确定性。
- `CAST('abc' AS BIGINT)` 等非法转换返回错误；`TRY_CAST` 返回 `NULL`。
- 单列值（含 `DOCS` JSON 文档序列化后的 Yjs V1 负载）逼近 `DEFAULT_MAX_VALUE_BYTES (16 MiB)` 正常读写；超过 16 MiB 时返回 `LimitExceeded` 且事务回滚。

### 5.3 主键、约束与自引用写（Halloween Problem）

- 重复主键 `INSERT` 返回唯一约束冲突错误（不静默覆盖）。
- `UPDATE` 修改主键值（如 `UPDATE t SET id = id + 1`）：
  - 不会因为边扫边改导致同一行被重复递增（Halloween Problem 防护）。
  - 目标主键已存在且不在本次迁移集合中时，整条语句原子回滚。
  - 关联的本地二级索引同步更新，不留旧主键悬挂项。
- `UPDATE t SET v = v + 1 WHERE v >= 0` 与 `DELETE FROM t WHERE id IN (SELECT id FROM t WHERE ...)` 无死循环、无并发修改迭代器失效。

### 5.4 DataFusion 优化器下推与复杂查询等价性

每项查询必须与“禁用所有下推（全表扫描 + DataFusion 内存过滤）”的基准结果逐行逐列比对完全一致：

- **点查与范围下推**：`WHERE pk = 5`、`WHERE pk > 10 AND pk <= 20`、`WHERE pk BETWEEN 1 AND 10`、`WHERE pk IN (1, 3, 5)`、`WHERE pk = 1 OR pk = 2`、`WHERE NOT (pk = 5)`、复合主键前缀条件 `WHERE pk1 = 'a' AND pk2 > 3` 与非前缀条件 `WHERE pk2 = 3`。
- **投影剪枝与 `c/0000`**：`SELECT count(*) FROM crdt_t`（零列投影）、`SELECT col_b FROM crdt_t`（仅扫描必要列）在全 NULL 行存在时行数仍完全准确；`SELECT id FROM docs_t` 跳过不必要的 JSON 反序列化且行数与墓碑过滤准确。
- **复杂 SQL**：`INNER / LEFT / RIGHT / FULL / CROSS JOIN`、自连接、关联子查询、`EXISTS / NOT EXISTS`、`WITH` CTE、`GROUP BY / HAVING`、窗口函数（`ROW_NUMBER` / `RANK` / `SUM OVER`）、`UNION / UNION ALL / INTERSECT / EXCEPT`、`LIMIT 0`、`OFFSET` 越界。
- **标识符与语法边界**：双引号保留字（`"select"`、`"type"`、`"a/b:c"`）、SQL 注释（`--` / `/* */`）、参数绑定防注入、超深嵌套表达式拒绝而不栈溢出。

## 6. 五类表专属语义与多节点同步测试（`T-SQL-DIST` / `T-SQL-DOCS`）

### 6.1 `CRDT` 表列级并发合并与防“半复活行”

- **`T-SQL-DIST-01` 同行不同列离线并发合并**：节点 A 离线 `UPDATE users SET name = 'Alice' WHERE id = 1`，节点 B 离线 `UPDATE users SET age = 30 WHERE id = 1`；重连同步后两端 `SELECT *` 均返回 `(1, 'Alice', 30)`。
- **`T-SQL-DIST-02` 同行同列并发冲突**：两端离线并发修改同一列 `name`，验证按 `(hlc, author_id.as_canonical_bytes())` 确定性收敛到唯一值（`LWW`）；`MV` 策略下按约定的读出规则呈现并发版本并在后续写入后收敛。
- **`T-SQL-DIST-03` 列置 `NULL` 并发合并**：节点 A 将 `bio` 改为 `NULL`，节点 B 修改 `age = 25`；合并后 `bio IS NULL` 且 `age = 25`。
- **`T-SQL-DIST-04` 删除与乱序更新（防半复活行）**：
  - 节点 A `DELETE FROM users WHERE id = 1`，随后 `N4` 乱序送达节点 B 更早 HLC 的列更新；断言该行保持已删除（`SELECT` 返回 0 行），绝不出现“只有被更新那一列复活、其他列全 NULL”的半复活行。
  - 节点 A 删除 `id = 1` 后，以更新的 HLC 执行 `INSERT INTO users (id, name) VALUES (1, 'New')`（未提供 `bio`）；断言 `bio` 为 `NULL` 或默认值，绝不泄漏删除前的旧 `bio` 值。
- **`T-SQL-DIST-05` 未来时钟防护**：拨快异常节点时钟 `+11 分钟` / `+24 小时` 执行 SQL `UPDATE`，正常节点拒绝被其霸占覆盖。

### 6.2 `SYNC` 表强一致与对称脑裂收敛

- **`T-SQL-DIST-06` 在线多数派 SQL 写入**：验证 1 台（单节点孤岛直接成功）、2 台（任意 1 台失败即失败）、3/5 台（严格 `floor(N/2) + 1`）下的 SQL `INSERT/UPDATE/DELETE` 与多语句显式事务。
- **`T-SQL-DIST-07` 对称脑裂自愈**：分区 `{A, B}` 与 `{C, D}` 各自成功提交对同一 `SYNC` 行的 `UPDATE`；网络恢复对账后，所有节点按更高 `fencing_token`（平局按 HLC + `author_id`）收敛到完全一致的行值，无分叉、无告警阻塞。

### 6.3 `DOCS` 表 JSON 递归 Diff 协同与 HLC 墓碑（`T-SQL-DOCS`）

- **`T-SQL-DOCS-01` JSON 对象字段级离线并发合并**：节点 A 离线 `UPDATE notes SET doc = '{"title":"V2","meta":{"author":"A","views":1}}' WHERE id = 'n1'`，节点 B 离线 `UPDATE notes SET doc = '{"title":"V1","meta":{"author":"Init","views":2,"pinned":true}}' WHERE id = 'n1'`（仅改动 `views` 与新增 `pinned`）；重连同步后两端 `SELECT doc` 均包含 `title="V2"`、`author="A"`、`pinned=true` 且字节/语义完全收敛。
- **`T-SQL-DOCS-02` 富文本字符串与块数组并发合并**：
  - **文本 Diff（`y_octo::Text`）**：两节点在相同初始段落基础上离线分别修改段首与段尾字符；重连同步后两处编辑均保留，不出现整段覆盖。
  - **块数组 Diff（`y_octo::Array`）**：两节点在富文本 JSON 的 `blocks` 数组中（元素带稳定 `id`）离线并发修改不同 block 并在不同位置插入新 block；重连后所有 block 均正确合并无丢失；普通无 `id` 标量数组按 LCS Diff 合并收敛。
- **`T-SQL-DOCS-03` `DELETE` 底层墓碑与乱序防复活（HLC 裁决）**：
  - 节点 A 执行 `DELETE FROM notes WHERE id = 'n1'` 写入底层 `docs:` HLC 墓碑并同步。
  - `N4` 乱序送达节点 B 更早 HLC 的 `docs:` update；断言该旧 update 被静默丢弃，`SELECT * FROM notes WHERE id = 'n1'` 仍返回 0 行。
  - 离线节点 C 向节点 A 发起 `DocStateVectorReq` 拉取 delta 时，节点 A 正确返回墓碑记录而非报错或复活旧文档。
- **`T-SQL-DOCS-04` 删除后同主键重建不残留旧 Yjs 历史**：
  - 节点 A `DELETE FROM notes WHERE id = 'n1'` 后，以更新的 HLC 执行 `INSERT INTO notes (id, doc) VALUES ('n1', '{"fresh":true}')`。
  - 多节点同步后，断言所有节点读出完全等于 `{"fresh":true}`，绝不泄漏删除前的旧字段或旧文本片段。
- **`T-SQL-DOCS-05` 非法 JSON、`NULL` 文档与损坏 Yjs 防护**：
  - `INSERT` / `UPDATE` 传入语法非法 JSON 字符串返回明确解析错误并回滚；若文档列允许 `NULL` 则按约定正确读写或拒绝。
  - 底层网络注入截断/损坏的 Yjs V1 字节时，解码拒绝且不 panic、不污染已存有效 `DOCS` 行。

### 6.4 `LOCL`、`MEMO` 与本地二级索引

- **`T-SQL-DIST-08` `LOCL` 严格隔离**：向 `LOCL` 表写入 1,000 行后运行全网对账，断言网络抓包 0 字节相关报文，其他节点不可见，本节点重启后 1,000 行完整可读。
- **`T-SQL-DIST-09` `MEMO` 行级 LRU 与抗满盘**：向 `MEMO` 表写入 15,000 行（超过 `DEFAULT_MAX_MEMO_ENTRIES = 10,000`），断言按整行原子淘汰（不产生半行残缺）；节点重启后表内 0 行；在 `D3`（10KB 写满）状态下 `MEMO` 表读写 100% 成功。
- **`T-SQL-DIST-10` 本地二级索引全路径一致**：在局部写入、事务回滚、主键变更、远端 `CRDT` 列合并、远端 `DOCS` 合并/墓碑删除、远端 `SYNC` 脑裂收敛后，通过二级索引查询与强制全表扫描查询结果 100% 一致，且索引 Key 永不出现在网络报文中。

## 7. 严苛环境（4×4×3）、磁盘写满与崩溃恢复（`T-SQL-FAULT`）

完全复用 `测试.md` 中的 `SimClock`、`SimNetwork<P>`、`QuotaStorageBackend` 与 `SLFDB_TEST_SEED` 确定性重放机制：

- **`T-SQL-FAULT-01` `D2 (10MB)` / `D3 (10KB)` 写满原子回滚**：在磁盘配额耗尽瞬间执行大批量 `INSERT`、大体积 `DOCS` JSON 文档写入、多语句事务与 `CREATE TABLE`；断言返回 `StorageFull`、已提交数据无损、无半行/半文档/半索引/脏 Catalog，且无锁 `SELECT` 与 `MEMO` 表持续可用；调用 `expand_quota` 扩容后可立即恢复写入并与其他节点对账收敛。
- **`T-SQL-FAULT-02` 严苛网络矩阵 SQL 压测**：在 `M03`（电梯闪断）、`M04`（`N4` 除头丢包 + `B4` 长断）、`M07`（弱网 + 10KB）、`M09`（异构五节点）下，多节点并发执行混合 `SYNC` / `CRDT` / `DOCS` / `LOCL` / `MEMO` SQL 负载，恢复后全网所有同步表 `SELECT * ORDER BY pk` 逐行逐列字节级一致。
- **`T-SQL-FAULT-03` 进程崩溃恢复（`SIGKILL`）**：独立子进程高频执行 SQL 事务并在随机时刻 `SIGKILL`，重启重新打开 `redb` 数据库文件；验证所有已确认 `COMMIT` 的事务完整可见，未确认的 0 痕迹，所有本地二级索引与主表一致（或启动自动校验重建通过）。

## 8. SQLite 级自动化对拍与模糊测试（`T-SQL-ORACLE`）

为达到 SQLite 级别的语义与稳定性保障，测试套件额外引入三类自动化测试（仅限 `dev-dependencies`，不进入生产二进制）：

1. **SQLite 差分对拍测试（Differential Testing）**：
   - 使用内存 `rusqlite` 作为参考 Oracle，基于 `SLFDB_TEST_SEED` 随机生成合法 DDL、单表/多表 DML、显式事务（含 `COMMIT` / `ROLLBACK` / 预期报错语句）与复杂 `SELECT` 查询。
   - 在单节点 `slfdb-sql`（分别覆盖 `SYNC` / `CRDT` / `DOCS` / `LOCL` / `MEMO` 表）与 `SQLite` 上同步执行，逐行逐列校验结果集与错误/成功分类（明确排除已记录的方言差异，如类型亲和性差异与 `WITH` 选项）。
2. **Sqllogictest 回归套件**：
   - 引入 `sqllogictest` runner，沉淀可读、可版本控制的 `.slt` 用例集，覆盖三值逻辑、聚合、Join、子查询、事务、`DOCS` JSON 读写与跨类型报错，每次发现新 Bug 必须先补一条 `.slt` 回归用例再修复。
3. **随机事务交错与 Parser Fuzzing**：
   - 随机生成多会话并发 `BEGIN / DML / COMMIT / ROLLBACK` 交错序列，穿插随机断网与 `ENOSPC`，每步校验不变量。
   - 对 SQL 解析与 DDL/DML 转换入口做畸形/随机 SQL 输入模糊测试（Fuzzing），断言零 panic、零 OOM、零无限递归。

## 9. 全局验收不变量（Invariants）

任何单测、矩阵仿真或对拍测试结束时，以下 8 项不变量任一违背即判失败：

1. **严格单类型事务不变量**：同一活跃 SQL 写事务内绝不允许混合不同 `TableType`（`SYNC` / `CRDT` / `DOCS` / `LOCL` / `MEMO`）的写操作；触发跨类型报错后绝不发生部分提交。
2. **事务全有或全无不变量**：任何语句级错误、`ROLLBACK`、会话丢弃、断线、锁超时或 `ENOSPC` 均不产生部分可见行、部分可见列、损坏 Yjs 文档或脏二级索引。
3. **下推等价不变量**：启用 DataFusion 谓词/投影/Limit 下推与本地二级索引的查询结果，必须与全表扫描基准结果 100% 一致。
4. **无半复活行与墓碑防复活不变量**：`CRDT` 与 `DOCS` 表删除后再遭遇更早 HLC 的乱序旧写绝不复活；以更新 HLC 同主键重建后绝不残留旧列值或旧 Yjs 文档历史。
5. **同步与本地边界不变量**：`LOCL`、`MEMO` 表数据、其 Catalog 以及所有二级索引 Key 永不出现在网络报文中；`MEMO` 数据永不落盘。
6. **多节点 SQL 强最终一致不变量**：停止新写入并解除网络/磁盘故障后，所有在线节点对所有 `SYNC`、`CRDT` 与 `DOCS` 表执行 `SELECT * ORDER BY pk` 结果完全一致。
7. **保序编码单调性不变量**：所有支持的主键类型（含复合主键）均满足 `a < b ⇔ pk_ord(a) < pk_ord(b)` 与无损往返解码。
8. **确定性可复现不变量**：给定相同 `SLFDB_TEST_SEED`，随机事务交错、SQLite 差分测试与弱网仿真 100% 复现相同结果。

## 10. 分级执行策略与门禁

| 层级 | 触发时机 | 执行范围 | 目标耗时 |
| --- | --- | --- | --- |
| **Tier 0（PR 必过门禁）** | 每次提交 / PR | 依赖边界与 Feature 矩阵编译、Key 保序与 JSON/Yjs 编解码单元测试、DDL 全量单测、5×5 跨类型事务矩阵与 `T-SQL-TXN-01..14`、`T-SQL-DOCS` 核心单测、核心 `.slt` 套件、固定种子 SQLite 对拍（500 轮） | `< 2 min` |
| **Tier 1（合入主干 / 每日）** | 合入主干或每日 | 全量属性测试（Proptest）、`T-SQL-EDGE` / `T-SQL-DIST` / `T-SQL-DOCS` 全量、`M03/M04/M07/M09` 弱网/满盘仿真、SQLite 对拍（5,000 轮） | `5–15 min` |
| **Tier 2（发布前长时压测）** | 里程碑 / 发版前 | `SIGKILL` 崩溃恢复循环、长时 SQLite 差分模糊测试（50,000+ 轮）、Parser Fuzzing、`slfdb-net-iroh` 实网多节点 SQL 联调 | `30–60 min` |
