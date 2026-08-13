// =============================================================================
// console_util.hpp - Windows 终端 UTF-8 输出工具
// =============================================================================
// 问题：Windows 终端默认使用 GBK(代码页 936)，程序输出的 UTF-8 中文会显示乱码
// 解决：在 main() 开头调用 SetConsoleUtf8()，将终端切换到 UTF-8 代码页
//
// 原理：
//   SetConsoleOutputCP(CP_UTF8) 将控制台输出代码页设为 65001 (UTF-8)
//   这样程序输出的 UTF-8 字节流就能被终端正确解码显示
// =============================================================================

#pragma once

#ifdef _WIN32
#include <windows.h>
#endif

// 在 main() 第一行调用此函数，确保中文正确显示
inline void SetConsoleUtf8() {
#ifdef _WIN32
    // 设置控制台输出代码页为 UTF-8 (65001)
    SetConsoleOutputCP(CP_UTF8);
    // 设置控制台输入代码页为 UTF-8
    SetConsoleCP(CP_UTF8);
#endif
}
