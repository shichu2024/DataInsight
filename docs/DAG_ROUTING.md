# DAG 路由与执行器注册：使用说明

| 项目 | 内容 |
|---|---|
| 文档版本 | v1.2 |
| 日期 | 2026-12-10 |
| 状态 | 已实现；标了【待评审】的做法还需要确认 |
| 相关文档 | 设计说明 [dag_engine/docs/06_ROUTING.md](../dag_engine/docs/06_ROUTING.md)；应用接入 [DAG_ENGINE.md](DAG_ENGINE.md) |

本文说明怎样给逻辑 DAG 引擎增加或替换执行器，以及怎样配置路由规则。文中的代码片段省略了与本主题无关的部分，
完整的例子在 `server/dag_routing.py` 和 `server/dag_service.py`。

---

## 1. 能做什么

一个 DAG 运行之前，引擎先为它选一个执行器，这一步叫路由。以前有哪些执行器、它们的先后顺序都写在引擎代码里，
现在分成了两部分，都可以从引擎外部给出：

| 想做的事 | 怎么做 | 在哪里做 |
|---|---|---|
| 增加一个执行器 | 写一个执行器类，注册到引擎 | 代码 |
| 替换引擎自带的 QE、Local 或 Spark | 注册一个名称相同的执行器 | 代码 |
| 关闭引擎自带的执行器 | `builtin_executors=False` 一次关闭三个，`builtin_executors=["qe", "spark"]` 按名称关闭其中一部分 | 代码 |
| 让某个执行器暂时不参与路由 | 路由规则的 `disabled` | 代码或配置文件 |
| 调整执行器的先后顺序 | 路由规则的 `priority`，或执行器的 `priority` 属性 | 代码或配置文件 |
| 改变执行器适合的数据规模 | 路由规则的 `scale`，或执行器的 `scale` 属性 | 代码或配置文件 |
| 换一种判断数据规模的做法 | 路由规则的 `judge` | 代码（是一个函数） |

引擎自带 QE、Local 和 Spark 三个执行器，代码在 `dag_engine/executors/` 中；当前项目直接使用这三个。
不配置任何内容时，三个执行器的先后顺序和路由结果与以前相同。

## 2. 执行器的声明

执行器是 `BaseExecutor` 的子类。它用类属性声明自己能处理什么，路由只看这些声明，不会为此创建执行器对象。

| 属性 | 必须写 | 含义 | 取值 |
|---|---|---|---|
| `name` | 是 | 名称。路由结论、运行记录和结果存储都用它指代这个执行器 | 小写字母开头，只能含小写字母、数字、下划线，不超过 32 个字符 |
| `supports` | 是 | 支持的节点类型 | `sql`、`file`、`api`、`python`、`sink` 中的若干个，至少一个 |
| `supports_pipeline` | 否 | 是否支持 pipeline 子任务 | 布尔值，默认 `False` |
| `supports_multi_table_sql` | 否 | 是否支持关联多张逻辑表的 sql 节点 | 布尔值，默认 `True` |
| `priority` | 否 | 先后顺序，数值小的排在前面 | 正整数，默认 100 |
| `scale` | 否 | 适合的数据规模 | `any`（不限）、`small`（只适合小规模）、`large`（适合大规模），默认 `any` |
| `description` | 否 | 一句说明，出现在清单接口里 | 文本 |

声明写得不对时注册会失败，错误码是 `INVALID_EXECUTOR`，说明里写明了是哪个执行器、哪一项不对。

当前项目中的三个执行器：

| 名称 | 来源 | `priority` | `scale` | `supports` | 其它 |
|---|---|---|---|---|---|
| `qe` | 引擎自带 | 10 | `any` | `sql`、`sink` | 不支持多表关联 |
| `local` | 引擎自带 | 20 | `small` | 全部 | 不支持多表关联和 pipeline |
| `spark` | 引擎自带 | 30 | `large` | 全部 | 支持 pipeline 和多表关联 |

## 3. 增加一个执行器

### 3.1 写执行器类

继承 `BaseExecutor`，写出声明，再实现自己的节点。`BaseExecutor` 已经提供了 sql、file、api、sink 四种节点的做法
和整套的执行流程（逐个节点执行、产生事件、出错时停止），自己特有的节点写成 `_run_<节点类型>` 方法。
下面是引擎自带的 Local 执行器（`dag_engine/executors/local.py`）的写法，它自己实现了 python 节点：

```python
from dag_engine.executors.base import BaseExecutor
from dag_engine.model import NODE_TYPES
from dag_engine.runtime.runner import run_python


class LocalExecutor(BaseExecutor):
    name = "local"
    supports = NODE_TYPES                 # sql、file、api、python、sink
    supports_multi_table_sql = False
    priority = 20                         # 排在 QE（10）之后、Spark（30）之前
    scale = "small"                       # 只适合小规模数据
    description = "在引擎进程内执行算子，适合小规模数据"

    def _run_python(self, node, ctx, events):
        inputs = [ctx.get(ref) for ref in node.inputs]
        return run_python(node.operator, inputs, node.merge, node.params, lookup=ctx.get,
                          registry=self.config.registry, max_table_rows=self.config.max_table_rows)
```

写法上的要求：

- `supports` 里写到的节点类型，必须有对应的 `_run_<节点类型>` 方法。自己没有实现的，可以用 `BaseExecutor` 的做法。
- 引擎按 `_run_<节点类型>` 找不到方法时，这个节点在执行时会报不支持。

### 3.2 注册

把执行器交给 `EngineConfig.create(executors=...)`：

```python
from dag_engine.config import EngineConfig
from dag_engine.engine import DagEngine

config = EngineConfig.create(output_dir="data/dag_outputs", executors=[FlinkExecutor], ...)
engine = DagEngine(config)
```

`executors` 参数有三种写法：

| 写法 | 结果 |
|---|---|
| 不写 | 只有自带的 QE、Local 和 Spark |
| 一个列表，如 `[FlinkExecutor]` | 注册到自带的 QE、Local 和 Spark 之上 |
| 一个 `ExecutorRegistry` | 直接使用，不再叠加自带的执行器 |

**在当前项目中**，应用直接使用自带的三个执行器，没有另外注册。要增加或替换执行器，在 `server/dag_service.py` 的 `build_engine()` 中
把执行器交给 `EngineConfig.create(executors=...)`，引擎的代码不用改。

### 3.3 替换自带的执行器

注册一个名称相同的执行器即可，新的替换旧的，其它的不变。例如用一个连接真实集群的 Spark 替换自带的实现，
名称仍然写 `spark`，结果存储、运行记录都按名称找到它，不用另外配置：

```python
class RealSparkExecutor(SparkExecutor):
    name = "spark"                       # 名称不变，替换自带的 Spark

    def __init__(self, config, client=None):
        super().__init__(config)
        self.client = client or connect_to_cluster()      # 换成连接真实集群的做法

config = EngineConfig.create(output_dir="data/dag_outputs", executors=[RealSparkExecutor], ...)
```

QE 和 Local 的替换方式相同，名称分别写 `qe`、`local`。

### 3.4 用函数注册

执行器需要引擎配置之外的对象时（例如一个已经建好的客户端），可以注册一个函数：它接收引擎配置，返回一个执行器对象。
这时各项声明无法从函数上读出来，要用 `ExecutorSpec.of` 逐项给出：

```python
from dag_engine.model import NODE_TYPES
from dag_engine.executors.registry import ExecutorSpec

def make_spark(config):
    """参数是引擎配置，返回一个执行器对象。"""
    return RealSparkExecutor(config, client=spark_client)

ExecutorRegistry.builtin().register(
    ExecutorSpec.of(make_spark, name="spark", supports=NODE_TYPES, supports_pipeline=True, priority=30, scale="large",
                    description="提交到真实的 Spark 集群"))
```

函数在每次运行开始时调用一次，每次得到一个新的执行器对象。

### 3.5 移除执行器

```python
ExecutorRegistry.builtin().remove("spark")            # 只剩 QE 和 Local
ExecutorRegistry.builtin().remove("qe", "spark")   # 只剩 Local
```

注册表不会被修改：`register` 和 `remove` 都返回一个新的注册表，原来的保持不变。所以上面的写法要接住返回值。

### 3.6 结果存储

每个执行器把 sink 的输出写入一个结果存储，按执行器的名称查找。`EngineConfig.create` 为 `qe` 指定了 HDFS 对应的存储，
为 `spark` 指定了 HOFS 对应的存储，其余名称的执行器使用默认的存储（HOFS 对应的存储）。
名称是 `qe` 或 `spark` 的执行器（包括替换它们的）使用原来为这个名称指定的存储。
要为新执行器指定别的存储，在生成引擎配置之后替换 `result_stores`：

```python
import dataclasses
from dag_engine.clients.result_store import LocalResultStore

config = dataclasses.replace(config, result_stores={**config.result_stores, "flink": LocalResultStore("data/dag_outputs/flink")})
```

下载输出时（`/api/dag/runs/{run_id}/outputs/{name}`）按这次运行所用执行器的名称找到存储，所以运行记录和存储的配置要对应。

### 3.7 关闭自带的执行器

自带的 QE、Local 和 Spark 可以不参与路由，有两种做法：

| 想要的效果 | 写法 | 在哪里写 |
|---|---|---|
| 三个都不用，只保留外部注册的 | `EngineConfig.create(..., builtin_executors=False, executors=[...])` | 代码 |
| 按名称关闭其中一个或两个 | `EngineConfig.create(..., builtin_executors=["qe", "spark"])`，写出要保留的，没有写到的关闭 | 代码 |
| 让某个执行器暂时不参与路由，但保留在注册表中 | 路由规则的 `disabled`，如 `{"disabled": ["local"]}` | 代码或配置文件 |

`builtin_executors` 的取值：

| 取值 | 结果 |
|---|---|
| `True`（默认） | QE、Local、Spark 全部保留 |
| `False` | 全部关闭。注册表里只剩外部注册的执行器，一个都没有注册时任何 DAG 都无法路由（`NO_EXECUTOR`） |
| 名称的列表 | 只保留写到的自带执行器，没有写到的关闭。例如 `["qe", "spark"]` 关闭的是 Local |

```python
config = EngineConfig.create(output_dir="data/dag_outputs", builtin_executors=["qe", "spark"], ...)   # 关闭 Local
```

写出的名称必须是自带的执行器（`qe`、`local`、`spark`），否则报错 `INVALID_EXECUTOR`。被关闭的执行器不在注册表中，清单接口的 `executors` 里也没有它。

`disabled` 与关闭不同：被停用的执行器仍在注册表中，清单接口的 `executors` 里还能看到它，`engines` 和路由结论的 `priority` 里没有它。

## 4. 配置路由规则

路由规则有三项可以配置，另有一项函数：

| 项 | 含义 | 写法 | 默认 |
|---|---|---|---|
| `priority` | 排在前面的执行器，按书写的顺序。没有写到的执行器排在它们后面，先后仍按注册表 | 执行器名称的数组 | 空，即按注册表的顺序 |
| `scale` | 覆盖某些执行器适合的数据规模 | `{"执行器名称": "any" | "small" | "large"}` | 空，即按执行器的声明 |
| `disabled` | 不参与路由的执行器 | 执行器名称的数组 | 空 |
| `judge` | 判断数据规模的函数 | `RoutingRules(judge=函数)`，见第 6 节 | 空，即引擎的默认做法 |

三项规则里出现的执行器名称必须是已经注册的，否则报错（`INVALID_ROUTING`）。被停用的执行器可以写在 `priority` 里，但不参与路由。

### 4.1 在当前项目中用配置文件

把环境变量 `DATAINSIGHT_DAG_ROUTING` 指向一个 JSON 文件，应用启动时读取它，改完之后要重启应用：

```powershell
$env:DATAINSIGHT_DAG_ROUTING = "D:\config\dag_routing.json"
python app.py --port 8765
```

文件的写法，三项都可以省略：

```json
{
  "priority": ["local", "qe"],
  "scale": {"spark": "any"},
  "disabled": ["qe"]
}
```

上面这份配置的意思是：Local 排到最前面；Spark 不限数据规模；QE 不参与路由。
之后 Local 和 Spark 都能处理的 DAG（含有文件、接口或算子）交给 Local，只有 Spark 能处理的 DAG（pipeline 子任务、多表关联）交给 Spark。
不设置这个环境变量时，使用默认的规则。

文件有问题时应用启动失败，日志里写明文件路径和原因。常见的情况：

| 文件的内容 | 日志中的说明 |
|---|---|
| 文件不存在 | `读不到路由配置文件 <路径>：……` |
| 不是合法的 JSON | `路由配置文件 <路径> 不是合法的 JSON：……（第 N 行）` |
| 有不认识的项 | `路由配置文件 <路径>：路由规则不合法：有不认识的项 xxx，只能写 priority、scale、disabled` |
| 写了没有注册的执行器 | `路由配置文件 <路径>：路由规则里有未注册的执行器：xxx` |

### 4.2 在代码中给出规则

```python
from dag_engine.router.rules import RoutingRules

rules = RoutingRules(priority=("local",), disabled=("spark",))
rules = RoutingRules.from_dict({"priority": ["local"], "disabled": ["spark"]})     # 与配置文件相同的写法
rules.to_dict()                                                                  # {'priority': ['local'], 'scale': {}, 'disabled': ['spark']}
config = EngineConfig.create(..., routing=rules)                                 # 也可以直接写字典
```

当前项目的代码在 `server/dag_routing.py` 的 `load_rules()`：读取配置文件，没有配置时返回默认规则。

## 5. 路由是怎样选的

路由以整个 DAG 为单位，分三步：

1. **能力过滤。** 按先后顺序检查每个参与路由的执行器。DAG 中有它不能处理的内容时排除，并记下第一处这样的内容在哪个节点或子任务。
2. **规模比较。** 剩下的执行器适合的数据规模不同时，判断这次的数据是否属于大规模，然后排除不适合的那一类：
   数据规模大时排除只适合小规模的，数据规模不大时排除只适合大规模的。
   如果排除之后一个都不剩，就不排除。
3. **选择。** 取排在第一位的执行器。

几点说明：

- 规模的比较只在有必要时进行。排在第一位的执行器不限数据规模，或者剩下的执行器适合的规模相同时，不去判断数据规模。
- 判断数据规模默认的做法：file 节点看文件的大小，sql 节点看查询预估的行数，任一项超过阈值即为大规模。
  阈值是引擎配置中的 `large_file_bytes`（默认 50 MB）和 `large_sql_rows`（默认 100 万行）。【待评审】这两个阈值目前只能在代码中设置，配置文件里不能写。
- 一个执行器都不剩时，路由失败，错误码 `NO_EXECUTOR`，说明里列出每个执行器被排除的原因。

默认配置下的路由结果：

| DAG 中含有 | 选中的执行器 |
|---|---|
| 只有单表 sql 节点和 sink 节点 | QE |
| file、api 或 python 节点，数据规模不大 | Local |
| file、api 或 python 节点，数据规模大 | Spark |
| pipeline 子任务，或多表关联的 sql 节点 | Spark |

校验接口（`POST /api/dag/validate`）返回的 `route` 是路由的结论，可以用它查看某个 DAG 会被交给谁、其它执行器为什么被排除：

```json
{
  "engine": "local",
  "candidates": ["local"],
  "rejected": [
    {"engine": "qe", "reason": "节点 src 含有 file 节点，qe 执行器不支持"},
    {"engine": "spark", "reason": "数据规模不大，按优先级选用前面的执行器"}
  ],
  "large_scale": false,
  "evidence": [],
  "priority": ["qe", "local", "spark"]
}
```

| 字段 | 含义 |
|---|---|
| `engine` | 选中的执行器 |
| `candidates` | 能力过滤和规模比较之后剩下的执行器，按先后排列 |
| `rejected` | 被排除的执行器和原因。被停用的执行器不在这里 |
| `large_scale` | 是否判断为大规模数据。没有判断时为 `false` |
| `evidence` | 判断为大规模的依据 |
| `priority` | 本次参与路由的执行器及其先后顺序 |

常见的配置和效果（默认注册的 QE、Local、Spark）：

| 想要的效果 | 写法 | 结果 |
|---|---|---|
| 不用 Spark | `"disabled": ["spark"]` | 算子和文件类的 DAG 不再判断数据规模，一律交给 Local；pipeline 子任务和多表关联的 DAG 没有执行器可用 |
| 单表查询也交给 Local | `"priority": ["local"]` | Local 排到 QE 前面。数据规模不大时只含单表 sql 和 sink 的 DAG 交给 Local，数据规模大时仍交给 QE |
| Spark 优先 | `"priority": ["spark"]` | Spark 排到最前面。数据规模大时交给 Spark，数据规模不大时仍交给 Local |
| 不判断数据规模，全部交给 Spark | `"priority": ["spark"]`，`"scale": {"spark": "any"}` | Spark 排到最前面，并且不限数据规模。只含 sql 和 sink 的 DAG 也交给 Spark |
| Local 不参与路由 | `"disabled": ["local"]` | 含算子或文件的 DAG：数据规模大时交给 Spark，数据规模不大时也交给 Spark（没有别的执行器可选） |
| 停用 QE 和 Spark | `"disabled": ["qe", "spark"]` | 只有 Local 参与路由，它不支持的 DAG（pipeline 子任务、多表关联）路由失败 |

## 6. 换一种判断数据规模的做法

`judge` 是一个函数：参数是解析后的 DAG，返回两个值——是否大规模，以及依据的列表。依据会出现在被排除的执行器的原因里。
函数拿不到引擎配置，需要用到的对象（下面的 `files`）要在函数外面先取出来：

```python
from dag_engine.router.rules import RoutingRules

def judge_by_file_size(dag):
    """只看 file 节点：有一个文件超过 10 MB 就算大规模。"""
    big = [f"节点 {node.id} 的文件超过 10 MB" for node in dag
           if node.type == "file" and files.size(node.params["path"]) > 10 * 1024 * 1024]
    return bool(big), big

base = EngineConfig.create(output_dir="data/dag_outputs", file_root="data", ...)
files = base.files
config = dataclasses.replace(base, routing=RoutingRules(judge=judge_by_file_size))
```

【待评审】`judge` 只能在代码中给出，配置文件里不能写。是否需要在配置文件里切换几种预设的判断方式，还没有确定。

## 7. 查看当前的执行器和规则

`GET /api/dag/catalog` 返回引擎的清单，其中与路由有关的是三项：

```json
{
  "engines": ["qe", "local", "spark"],
  "executors": [
    {"name": "qe", "priority": 10, "scale": "any", "supports": ["sql", "sink"],
     "supports_pipeline": false, "supports_multi_table_sql": false, "description": "只做查询，不做算子计算"}
  ],
  "routing": {"priority": [], "scale": {}, "disabled": []}
}
```

| 字段 | 含义 |
|---|---|
| `engines` | 参与路由的执行器及其先后顺序。与路由结论中的 `priority` 相同 |
| `executors` | 每个执行器的声明，包括被停用的 |
| `routing` | 当前的路由规则 |

## 8. 接口速查

| 接口 | 作用 |
|---|---|
| `ExecutorRegistry.builtin()` | 引擎自带的执行器（QE、Local、Spark）组成的注册表 |
| `registry.register(*执行器)` | 加入或替换，返回新的注册表 |
| `registry.remove(*名称)` | 移除，返回新的注册表 |
| `registry.names` | 全部执行器的名称，按先后排列 |
| `registry.describe()` | 每个执行器的声明 |
| `ExecutorSpec.of(执行器或函数, name=…, supports=…, …)` | 生成一项声明，用于注册函数 |
| `RoutingRules(priority=…, scale=…, disabled=…, judge=…)` | 路由规则 |
| `RoutingRules.from_dict(字典)` / `.to_dict()` | 规则与字典互转，配置文件用的是同一种写法 |
| `EngineConfig.create(executors=…, builtin_executors=…, routing=…)` | 在引擎配置中注册执行器、关闭自带的执行器（全部或按名称）、给出规则 |
| `server/dag_routing.py` 的 `load_rules()` | 当前项目读取路由配置文件的地方 |

## 9. 错误码

| 错误码 | 出现的时机 |
|---|---|
| `INVALID_EXECUTOR` | 执行器的声明不合规：名称、`supports`、`scale`、`priority` 的写法不对，或者要注册的不是执行器类或函数 |
| `INVALID_ROUTING` | 路由规则不合规：有不认识的项、取值的写法不对、写了没有注册的执行器；配置文件读不到或不是合法的 JSON |
| `NO_EXECUTOR` | 一个 DAG 没有任何执行器可以处理，说明里列出每个执行器被排除的原因 |
