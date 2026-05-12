 ## Parallel Transaction Execution Engine (EVM Simulator)
 
 这是一个**简化的 EVM 并行执行原型/模拟器**，用于课程项目：
 - 交易带有简化的**读写集**（account/slot）
 - 支持 **顺序执行**、**静态无冲突并行**、**乐观并行（确定性提交+回滚重试）**
 - 提供几类 workload 生成器并对比吞吐/耗时
 
 ### 环境
 - Python 3.10+
 - 无第三方依赖（仅标准库）
 
 ### 快速开始
 
 运行基准（会输出摘要并写入 `out/`）：
 
 ```bash
 python -m sim.bench --workload transfers --n 2000 --accounts 500 --threads 8
 python -m sim.bench --workload independent_calls --n 4000 --contracts 800 --threads 8
 python -m sim.bench --workload hotspot --n 2000 --hot-keys 5 --threads 8
 ```
 
 也可以输出 CSV 方便画图：
 
 ```bash
 python -m sim.bench --workload transfers --n 5000 --accounts 1000 --threads 2,4,8,16 --csv out/transfers.csv
 ```
 
 ### 代码结构
 - `sim/state.py`: 状态/版本（简化账户+storage）
 - `sim/tx.py`: 交易定义、读写集、执行逻辑接口
 - `sim/scheduler.py`: 冲突检测、静态调度、乐观并行执行器
 - `sim/workloads.py`: workload 生成器（转账/独立调用/热点冲突）
 - `sim/bench.py`: 顺序 vs 并行对比与输出
 - `REPORT.md`: 实验报告（何时有效/何时无效/回滚发生原因）
 
