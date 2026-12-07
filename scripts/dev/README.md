# 开发期验证工具

这些脚本用于本地浏览器验证，不属于应用运行依赖。

## 前置

1. 安装可选依赖：

```powershell
pip install websocket-client
```

2. 以远程调试模式启动 Chrome（或 Edge）：

```powershell
& "C:\Program Files (x86)\Google\Chrome\Application\chrome.exe" `
  --headless=new --disable-gpu --force-prefers-reduced-motion `
  --remote-debugging-port=9222 --remote-allow-origins=* `
  --user-data-dir="$env:TEMP\di-cdp" about:blank
```

3. 启动应用：

```powershell
python app.py --port 8765
```

## 脚本

| 脚本 | 用途 |
|---|---|
| `cdp.py` | 导航、等待、点击、执行 JS、截图 |
| `cdp_errors.py` | 收集页面 JS 异常与控制台错误 |
| `dom_audit.py` | 断言任务流/校验/执行/代码/写出卡片的 DOM 结构与交互 |
| `geometry_audit.py` | 断言关键元素尺寸、滚动容器与页面无横向溢出 |

示例：

```powershell
python scripts/dev/dom_audit.py "http://127.0.0.1:8765/#c=conv_xxx"
python scripts/dev/cdp.py "http://127.0.0.1:8765/" "wait:2;shot:data/shot.png" data/shot.png
```

`dom_audit.py` 会输出 JSON 报告与交互断言结果，全部通过时无 `ERR`。
