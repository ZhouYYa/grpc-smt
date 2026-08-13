# gRPC + 线程池高性能通信项目 — VS Code 环境配置指南

## 一、需要安装的软件

### 1. Visual Studio 2026 (提供 MSVC 编译器)

VS Code 本身不含 C++ 编译器，需要安装 Visual Studio 提供 MSVC 工具链。

- 下载：https://visualstudio.microsoft.com/zh-hans/downloads/
- 选择 "Community"（免费版）
- 安装时勾选 **"使用 C++ 的桌面开发"** 工作负载
- 确认包含以下组件：
  - MSVC v143 - VS 2026 C++ x64/x86 生成工具
  - Windows 11 SDK（或 Windows 10 SDK）
  - 适用于 Windows 的 C++ CMake 工具

### 2. CMake

- 方式一（推荐）：安装 Visual Studio 时勾选 "C++ CMake 工具"，CMake 会在 VS 内部安装
  - 路径通常在：`C:\Program Files\Microsoft Visual Studio\18\Community\Common7\IDE\CommonExtensions\Microsoft\CMake\CMake\bin\`
- 方式二：从官网下载独立安装包 https://cmake.org/download/
  - 安装时勾选 "Add CMake to the system PATH for all users"

> 如果 CMake 不在系统 PATH 中，可在 `.vscode/settings.json` 中添加：
> `"cmake.cmakePath": "C:/Program Files/Microsoft Visual Studio/18/Community/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin/cmake.exe"`

### 3. vcpkg（gRPC 依赖管理）

vcpkg 负责编译和安装 gRPC、protobuf 等第三方库。本项目使用 `D:\vcpkg`。

```powershell
# 克隆 vcpkg（如果 GitHub 访问慢，用 Gitee 镜像）
git clone https://github.com/microsoft/vcpkg.git D:\vcpkg
# 或使用 Gitee 镜像：
# git clone https://gitee.com/mirrors/vcpkg.git D:\vcpkg

cd D:\vcpkg
.\bootstrap-vcpkg.bat

# 安装 gRPC 和 protobuf（约 30-60 分钟，会编译大量依赖）
.\vcpkg install grpc protobuf --triplet x64-windows
```

> 如果网络不通，配置 git 代理：
> ```powershell
> git config --global http.proxy http://127.0.0.1:7892
> ```
> vcpkg 下载依赖时也需要代理：
> ```powershell
> $env:HTTP_PROXY = "http://127.0.0.1:7892"
> $env:HTTPS_PROXY = "http://127.0.0.1:7892"
> ```

### 4. VS Code 扩展

在 VS Code 扩展商店搜索安装以下 3 个扩展：

| 扩展名称 | 扩展 ID | 用途 |
|---------|---------|------|
| C/C++ | `ms-vscode.cpptools` | IntelliSense 代码补全、调试器 |
| CMake Tools | `ms-vscode.cmake-tools` | CMake 项目管理、构建、调试 |
| Proto3 | `zxh404.vscode-proto3` | .proto 文件语法高亮 |

---

## 二、VS Code 配置说明

项目已在 `.vscode/` 目录下创建了 3 个配置文件，已针对 `D:\vcpkg` 和 VS 2026 配置好：

### `.vscode/settings.json`

核心配置项：

- **`cmake.configureSettings.CMAKE_TOOLCHAIN_FILE`**：`D:/vcpkg/scripts/buildsystems/vcpkg.cmake`
- **`cmake.generator`**：`Visual Studio 18 2026`
- **`C_Cpp.default.includePath`**：包含 `D:/vcpkg/installed/x64-windows/include/**`

### `.vscode/launch.json`

提供 5 个调试配置：
- **Async Server**：启动异步服务器（端口 50051，8 线程）
- **Async Client (Unary)**：Unary 模式基准测试（50000 请求，100 并发）
- **Async Client (Batch)**：批量模式基准测试
- **Sync Server / Sync Client**：同步版本，用于对比

### `.vscode/tasks.json`

提供 4 个快捷任务（Ctrl+Shift+P → "Tasks: Run Task"）：
- **Build All (Release)**：编译全部目标
- **CMake Configure**：重新配置 CMake
- **Clean Build**：清理后重新编译
- **Run Benchmark**：一键运行完整基准测试

---

## 三、使用流程

### 首次打开项目

1. 用 VS Code 打开 `grpc-high-perf` 文件夹
2. 如果弹出 "选择套件"（Select a Kit），选择带有 "MSVC" 字样的编译器
3. CMake Tools 扩展会自动读取 `settings.json` 并配置项目（状态栏显示 "Configuring..."）
4. 配置完成后，状态栏显示构建配置（如 "Release"）

### 编译

| 方式 | 操作 |
|------|------|
| 方式一 | 按 `F7` 或状态栏点击 "Build" |
| 方式二 | `Ctrl+Shift+P` → "Tasks: Run Task" → "Build All (Release)" |
| 方式三 | 终端执行 `cmake --build build --config Release` |

### 运行与调试

**调试服务器：**
1. 在 `async_server.cc` 中设置断点
2. 调试配置选择 "Async Server"
3. 按 `F5` 启动调试

**调试客户端：**
1. 先在终端启动服务器：`.\build\Release\async_server.exe`
2. 在 `async_client.cc` 中设置断点
3. 调试配置选择 "Async Client (Unary)"
4. 按 `F5` 启动调试

**一键基准测试：**
- `Ctrl+Shift+P` → "Tasks: Run Task" → "Run Benchmark"

### 选择编译目标

状态栏底部会显示当前目标（如 `async_server`），点击可切换：
- `async_server` — 异步服务端
- `async_client` — 异步客户端
- `sync_server` — 同步服务端
- `sync_client` — 同步客户端

---

## 四、常见问题

### Q1: "Could not find CMake"

CMake 不在系统 PATH 中。两种解决方式：
- 将 CMake 的 bin 目录加入系统环境变量 PATH
- 或在 `settings.json` 中指定：`"cmake.cmakePath": "C:/Program Files/Microsoft Visual Studio/18/Community/Common7/IDE/CommonExtensions/Microsoft/CMake/CMake/bin/cmake.exe"`

### Q2: "Could not find gRPC"

vcpkg 未安装 gRPC，或路径不匹配。确认：
1. vcpkg 已执行 `vcpkg install grpc protobuf --triplet x64-windows`
2. `settings.json` 中 `CMAKE_TOOLCHAIN_FILE` 指向 `D:/vcpkg/scripts/buildsystems/vcpkg.cmake`

### Q3: 中文注释编译报错

`CMakeLists.txt` 中已有 `/utf-8` 选项。如果仍报错，确认源文件以 UTF-8 编码保存（VS Code 右下角可查看编码）。

### Q4: IntelliSense 报红但能编译

这是 C/C++ 扩展未找到头文件。确认：
1. 已通过 CMake Tools 配置项目（`cmake.configureOnOpen: true`）
2. `settings.json` 中 `configurationProvider` 设置为 `ms-vscode.cmake-tools`
3. 点击状态栏 "C/C++" 图标 → "Reset IntelliSense Database"

### Q5: vcpkg 安装 gRPC 失败

常见于网络问题。确保代理配置正确：
```powershell
$env:HTTP_PROXY = "http://127.0.0.1:7892"
$env:HTTPS_PROXY = "http://127.0.0.1:7892"
```
注意：代理地址用 `http://` 前缀，不要用 `https://`。

### Q6: 编译出现 C4996 警告

gRPC 1.81.x 中 `IdentityKeyCertPair` 被标记为弃用，这是 gRPC 库内部的弃用警告，不影响编译和运行，可忽略。
