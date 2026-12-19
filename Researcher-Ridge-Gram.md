# Researcher 1：Ridge 的增广 Gram 矩阵与窗口归并

LongTable 的 Ridge（[`quant_engine/models/ridge/kernel.py`](https://github.com/phantex94/longtable/blob/main/quant_engine/models/ridge/kernel.py)）通过**按日存储增广充分统计量 $J_t$** 将滚动与扩展窗口的加权最小二乘转化为固定维度的矩阵加减，避免每次重训重扫历史特征、标签与权重。

## 1. 变量、维度与时间时钟

对任意样本日 $t$（`sample_data_day`），设该日截面共有 $n_t$ 个标的，特征数为 $K$：

| 符号 | 维度 | 来源 | 说明 |
|---|---|---|---|
| $X_t$ | $[n_t, K]$ | 已提交的 `l1_pv`、`l1_alt`（`use_day = next_td(t, 1)`） | 严格按 `RidgeConfig.features` 固定列序拼接 |
| $y_t$ | $[n_t]$ | `ridge/label`（`sample_data_day = t`） | 仅训练通道可见；推理通道绝不读取 |
| $w_t$ | $[n_t]$ | `ridge/weight`（`sample_data_day = t`） | 必须满足 $w_i > 0$ 且有限；任意负权重直接拒收 |

**公共有效行掩码**（`daily_gram` 第 38 行）：

$$M_t = \{i \mid \text{all\_finite}(X_{t,i}) \land \text{finite}(y_{t,i}) \land \text{finite}(w_{t,i}) \land w_{t,i} > 0\}$$

令 $n_t^{\text{used}} = |M_t|$。任一特征、$y$ 或 $w$ 出现 `±inf` 或 `w < 0` 时，直接抛 `Refusal(Reason.INVALID_INPUT)`，不会隐式填零。

**重训时钟**（锚点 $a$ 为模型目标使用日）：

- 决策前一日：$c = \text{prev\_td}(a, 1)$
- 窗口右端点：$e = \text{prev\_td}(c, \text{gap})$
- 扩展窗口（`expanding`）：$[T_0, e]$
- 滚动窗口（`rolling`）：$[\text{prev\_td}(e, L - 1), e]$（不足 $L$ 个交易日不缩短窗口、不拟合）
- `tiny` 配置：每 `refit_every = 4` 个交易日触发一次（`warmup = 4`、`gap = 2`、`rolling_L = 4`）
- `dev` / `realistic` 配置：`warmup = 512`、`gap = 6`、标签周期 5 日、季度末重训（`rolling_L` 分别为 252 / 512）

## 2. 日充分统计量 $J_t$

在有效行 $M_t$ 上构造增广矩阵 $Z_t \in \mathbb{R}^{n_t^{\text{used}} \times (K + 2)}$ 并乘以行权重平方根：

$$Z_t = \text{diag}(\sqrt{w_{t,M_t}})\,[X_{t,M_t},\ \mathbf{1},\ y_{t,M_t}]$$

$$J_t = Z_t^{\top} Z_t = \begin{bmatrix} G_t & p_t & h_t \\ p_t^{\top} & s_t & q_t \\ h_t^{\top} & q_t & r_t \end{bmatrix} \in \mathbb{R}^{(K+2)\times(K+2)}$$

代码通过 `j = np.triu(j) + np.triu(j, 1).T` 强制精确对称。各分块定义（`split(j)`）：

| 分块 | 维度 | 数学含义 |
|---|---|---|
| $G = J[:K, :K]$ | $[K, K]$ | 加权协方差项 $\sum w_i x_i x_i^{\top}$ |
| $h = J[:K, K+1]$ | $[K]$ | 加权特征-标签内积 $\sum w_i x_i y_i$ |
| $p = J[:K, K]$ | $[K]$ | 加权特征和 $\sum w_i x_i$ |
| $s = J[K, K]$ | 标量 | 总权重 $\sum w_i$（判断空窗：$s \le 0$ 拒绝求解） |
| $q = J[K, K+1]$ | 标量 | 加权标签和 $\sum w_i y_i$ |
| $r = J[K+1, K+1]$ | 标量 | 加权标签平方和 $\sum w_i y_i^2$ |

**无截距约束与常数列 `1` 的关系**：$Z_t$ 保留常数列 `1`，因此 $J_t$ 携带 $(p, s, q)$ 统计量以便检查权重总和 $s$ 与后续诊断；但 `solve_ridge` 只取 $G$ 和 $h$，求解目标为 **sum-loss、无截距**：

$$\min_{\beta \in \mathbb{R}^K} \sum_{t \in \mathcal{W}} \sum_{i \in M_t} w_{t,i}\,(y_{t,i} - x_{t,i}^{\top}\beta)^2 + \lambda \|\beta\|_2^2$$

$$\implies (G + \lambda I_K)\,\beta = h$$

正则项 $\lambda I_K$ **只在求解时加一次**，绝不写入 $J_t$。因此同一份 $J_t$ 缓存可被多个不同 $\lambda$ 的 series 共享。

## 3. 窗口合并、修订处理与规范归并

**增量窗口状态（`WindowState.update`）**：按贡献键 `key` 集合做差，而非按日期相减：

$$S_{\text{new}} = S_{\text{old}} + \sum_{k \in \text{enter}} J_k - \sum_{k \in \text{leave}} J_k$$

- 某日标签发生修订时，新版本生成新的 `contribution_key`，旧键进入 `leave` 精确减去、新键进入 `enter` 精确加上。
- `WindowState` 会检查全部成员的 `spec` 一致性，混入不同特征顺序或样本政策直接拒收。

**规范归并（`canonical_reduce`）**：为控制浮点加法顺序漂移，求解使用固定归并序：**月内按 `(day, key)` 升序左折叠，月间按月份升序左折叠**。只有月包（`ridge_month_pack`）记录的键序列与当前窗口完全一致时才直接复用。增量 $S$ 与规范归并之差必须满足 `atol = 1e-8`、`rtol = 1e-10`（`gram_close`）。

## 4. 缺失、成熟度、数值检查与复用规则

- **缺失与填充政策**：默认 `inputs.sample_policy: observed`、`feature_fill: null`，任意特征缺失整行被 $M_t$ 剔除。配置 `include_filled` 与数值 `feature_fill` 时，允许缺失或空 L1 特征按该值进入 $J_t$；同时 `spec_id` 会带上策略标签，缓存绝不混淆。
- **样本成熟度与状态**：
  - 对应 `next_td(t, 1)` 的 L1 特征日非 `FRESH` → `EXCLUDED`（保留日历槽位，不阻塞本次拟合）。
  - 标签/权重缺失、未到截止时间或损坏 → `BLOCK`（整次拟合记为 `BLOCKED`，不发模型与 pin，后续交易日重试且不回填发布时间）。
- **求解检查（`solve_ridge`）**：
  1. $\lambda > 0$ 且有限；$s > 0$ 且有限（空窗拒收）。
  2. 对称性：$\max|A - A^{\top}| \le 10^{-12} \max(1, \|A\|_{\max})$，其中 $A = G + \lambda I_K$。
  3. 正定性：SciPy `cho_factor(lower=True, check_finite=True)` + `cho_solve`。
  4. 相对残差：$\|A\beta - h\|_2 / \max(\|h\|_2, 1) \le 10^{-10}$。
  5. 条件数前向误差界：$\kappa(A) \cdot \max(\text{residual}, \varepsilon_{\text{float64}}) \le 10^{-9}$。
  任一失败均拒绝发布 pin 并隔离预测。
- **缓存复用键**：全部行在 `cutoff` 前已可见时使用 `<t>:label=<rev>:weight=<rev>`；部分可见时附加 `@known<=<fit_cutoff>`。复用必须同时核对 `spec_detail`、L1 回执键、算子版本、cutoff 及 label/weight 快照 ID。
- **推理缺失处理（`predict`）**：仅对 `np.isfinite(x).all(axis=1)` 的行计算 $x_i^{\top}\beta$，其余行保持 `NaN`，从不零填充。

## 5. 可复核数值算例

以下算例直接调用 `quant_engine.models.ridge.kernel` 的真实函数得到（$K = 2$，滚动窗口 $L = 2$，$\lambda = 1.0$）：

- **第 1 日（`2020-01-02`）**：$X_1 = \begin{bmatrix}1 & 2\\ 3 & -1\\ \text{NaN} & 0.5\end{bmatrix}$，$y_1 = [2, 1, 4]$，$w_1 = [1, 4, 1]$。第 3 行因特征含 `NaN` 被剔除（$n_1^{\text{used}} = 2$）。
- **第 2 日（`2020-01-03`）**：$X_2 = \begin{bmatrix}0 & 1\\ 2 & 2\\ -1 & 1\end{bmatrix}$，$y_2 = [1.5, 3, -0.5]$，$w_2 = [2, 0, 1]$。第 2 行因 $w = 0$ 被剔除（$n_2^{\text{used}} = 2$）。
- **第 3 日（`2020-01-06`）**：$X_3 = \begin{bmatrix}2 & 0\\ 1 & 3\end{bmatrix}$，$y_3 = [3, 2]$，$w_3 = [1, 1]$（$n_3^{\text{used}} = 2$）。

三日增广统计量：

$$J_1 = \begin{bmatrix}37 & -10 & 13 & 14\\ -10 & 8 & -2 & 0\\ 13 & -2 & 5 & 6\\ 14 & 0 & 6 & 8\end{bmatrix},\quad
J_2 = \begin{bmatrix}1 & -1 & -1 & 0.5\\ -1 & 3 & 3 & 2.5\\ -1 & 3 & 3 & 2.5\\ 0.5 & 2.5 & 2.5 & 4.75\end{bmatrix},\quad
J_3 = \begin{bmatrix}5 & 3 & 3 & 8\\ 3 & 9 & 3 & 6\\ 3 & 3 & 2 & 5\\ 8 & 6 & 5 & 13\end{bmatrix}$$

窗口从 `{d1, d2}` 滑动至 `{d2, d3}`：`enter = ['2020-01-06:l=1:w=1']`，`leave = ['2020-01-02:l=1:w=1']`：

$$S_{23} = S_{12} + J_3 - J_1 = \begin{bmatrix}6 & 2 & 2 & 8.5\\ 2 & 12 & 6 & 8.5\\ 2 & 6 & 5 & 7.5\\ 8.5 & 8.5 & 7.5 & 17.75\end{bmatrix}$$

验证：`max|S23 - canonical_reduce([c2, c3])| = 0.0`。提取 $G = \begin{bmatrix}6 & 2\\ 2 & 12\end{bmatrix}$、$h = \begin{bmatrix}8.5\\ 8.5\end{bmatrix}$、$s = 5.0$。加 $\lambda = 1.0$ 求解：

$$\begin{bmatrix}7 & 2\\ 2 & 13\end{bmatrix}\beta = \begin{bmatrix}8.5\\ 8.5\end{bmatrix} \implies \beta = [1.074713,\ 0.488506]$$

实测诊断：相对残差 `2.09e-16`、条件数 `2.128`、与直接拼接两日原始矩阵求解的差值 `2.22e-16`。预测 `[[1.0, 2.0], [1.0, NaN]]` 输出 `[2.051724, NaN]`。
